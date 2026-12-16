/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lance.namespace.polaris;

import org.lance.namespace.LanceNamespace;
import org.lance.namespace.errors.InternalException;
import org.lance.namespace.errors.InvalidInputException;
import org.lance.namespace.errors.NamespaceAlreadyExistsException;
import org.lance.namespace.errors.NamespaceNotFoundException;
import org.lance.namespace.errors.TableAlreadyExistsException;
import org.lance.namespace.errors.TableNotFoundException;
import org.lance.namespace.model.CreateNamespaceRequest;
import org.lance.namespace.model.CreateNamespaceResponse;
import org.lance.namespace.model.DeclareTableRequest;
import org.lance.namespace.model.DeclareTableResponse;
import org.lance.namespace.model.DeregisterTableRequest;
import org.lance.namespace.model.DeregisterTableResponse;
import org.lance.namespace.model.DescribeNamespaceRequest;
import org.lance.namespace.model.DescribeNamespaceResponse;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.DropNamespaceRequest;
import org.lance.namespace.model.DropNamespaceResponse;
import org.lance.namespace.model.ListNamespacesRequest;
import org.lance.namespace.model.ListNamespacesResponse;
import org.lance.namespace.model.ListTablesRequest;
import org.lance.namespace.model.ListTablesResponse;
import org.lance.namespace.model.NamespaceExistsRequest;
import org.lance.namespace.model.NamespaceExistsResponse;
import org.lance.namespace.model.RegisterTableRequest;
import org.lance.namespace.model.RegisterTableResponse;
import org.lance.namespace.model.TableExistsRequest;
import org.lance.namespace.model.TableExistsResponse;
import org.lance.namespace.rest.RestClient;
import org.lance.namespace.rest.RestClientException;
import org.lance.namespace.util.LanceTableUtil;
import org.lance.namespace.util.ObjectIdentifier;
import org.lance.namespace.util.ValidationUtil;

import org.apache.arrow.memory.BufferAllocator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Polaris Catalog namespace implementation for Lance. */
public class PolarisNamespace implements LanceNamespace, Closeable {
  private static final Logger LOG = LoggerFactory.getLogger(PolarisNamespace.class);
  private static final String TABLE_FORMAT_LANCE = "lance";
  private static final String TABLE_TYPE_KEY = "table_type";

  private PolarisNamespaceConfig config;
  private RestClient restClient;
  private BufferAllocator allocator;

  public PolarisNamespace() {}

  @Override
  public void initialize(Map<String, String> configProperties, BufferAllocator allocator) {
    this.allocator = allocator;
    this.config = new PolarisNamespaceConfig(configProperties);

    RestClient.Builder clientBuilder =
        RestClient.builder()
            .baseUrl(config.getFullApiUrl())
            .connectTimeout(config.getConnectTimeout(), TimeUnit.MILLISECONDS)
            .readTimeout(config.getReadTimeout(), TimeUnit.MILLISECONDS)
            .maxRetries(config.getMaxRetries());

    if (config.getAuthToken() != null) {
      clientBuilder.authToken(config.getAuthToken());
    }

    this.restClient = clientBuilder.build();
    LOG.info("Initialized Polaris namespace with endpoint: {}", config.getEndpoint());
  }

  @Override
  public String namespaceId() {
    String endpoint = this.config.getEndpoint();
    return String.format("PolarisNamespace { endpoint: \"%s\" }", endpoint);
  }

  @Override
  public CreateNamespaceResponse createNamespace(CreateNamespaceRequest request) {
    ObjectIdentifier namespaceId = ObjectIdentifier.of(request.getId());
    ValidationUtil.checkArgument(
        namespaceId.levels() >= 2, "Namespace must have at least catalog and namespace levels");

    try {
      List<String> parts = namespaceId.listStyleId();
      String catalog = parts.get(0);
      List<String> namespace = parts.subList(1, parts.size());

      PolarisModels.CreateNamespaceRequest polarisRequest =
          new PolarisModels.CreateNamespaceRequest(namespace, request.getProperties());

      PolarisModels.NamespaceResponse response =
          restClient.post(
              "/v1/" + catalog + "/namespaces",
              polarisRequest,
              PolarisModels.NamespaceResponse.class);

      LOG.info("Created namespace: {}.{}", catalog, String.join(".", namespace));

      CreateNamespaceResponse result = new CreateNamespaceResponse();
      result.setProperties(response.getProperties());
      return result;
    } catch (RestClientException e) {
      if (e.isConflict()) {
        throw new NamespaceAlreadyExistsException(
            "Namespace already exists: " + namespaceId.stringStyleId());
      }
      throw new InternalException("Failed to create namespace: " + e.getMessage());
    }
  }

  @Override
  public DescribeNamespaceResponse describeNamespace(DescribeNamespaceRequest request) {
    ObjectIdentifier namespaceId = ObjectIdentifier.of(request.getId());
    ValidationUtil.checkArgument(
        namespaceId.levels() >= 2, "Namespace must have at least catalog and namespace levels");

    try {
      List<String> parts = namespaceId.listStyleId();
      String catalog = parts.get(0);
      List<String> namespaceParts = parts.subList(1, parts.size());
      String namespacePath = encodeNamespace(namespaceParts);

      PolarisModels.NamespaceResponse response =
          restClient.get(
              "/v1/" + catalog + "/namespaces/" + namespacePath,
              PolarisModels.NamespaceResponse.class);

      DescribeNamespaceResponse result = new DescribeNamespaceResponse();
      result.setProperties(response.getProperties());
      return result;
    } catch (RestClientException e) {
      if (e.isNotFound()) {
        throw new NamespaceNotFoundException("Namespace not found: " + namespaceId.stringStyleId());
      }
      throw new InternalException("Failed to describe namespace: " + e.getMessage());
    }
  }

  @Override
  public ListNamespacesResponse listNamespaces(ListNamespacesRequest request) {
    ObjectIdentifier parentId =
        request.getId() != null
            ? ObjectIdentifier.of(request.getId())
            : ObjectIdentifier.of(Collections.emptyList());

    ValidationUtil.checkArgument(parentId.levels() >= 1, "Must specify at least the catalog");

    try {
      List<String> parts = parentId.listStyleId();
      String catalog = parts.get(0);
      // Iceberg REST lists child namespaces with ?parent=<levels joined by 0x1F>, not a sub-path.
      String path = "/v1/" + catalog + "/namespaces";
      String query = "";
      if (parts.size() > 1) {
        query = "parent=" + encodeNamespace(parts.subList(1, parts.size()));
      }

      // Lance namespace semantics: return the names of the immediate children, relative to the
      // parent (the last Polaris level), not catalog-qualified dotted paths.
      Set<String> namespaceSet = new LinkedHashSet<>();
      String pageToken = null;
      do {
        PolarisModels.ListNamespacesResponse response =
            restClient.get(
                withQuery(path, query, pageToken), PolarisModels.ListNamespacesResponse.class);
        if (response == null) {
          break;
        }
        if (response.getNamespaces() != null) {
          for (List<String> ns : response.getNamespaces()) {
            if (!ns.isEmpty()) {
              namespaceSet.add(ns.get(ns.size() - 1));
            }
          }
        }
        pageToken = response.getNextPageToken();
      } while (pageToken != null && !pageToken.isEmpty());

      ListNamespacesResponse result = new ListNamespacesResponse();
      result.setNamespaces(namespaceSet);
      return result;
    } catch (RestClientException e) {
      if (e.isNotFound()) {
        throw new NamespaceNotFoundException("Namespace not found: " + parentId.stringStyleId());
      }
      throw new InternalException("Failed to list namespaces: " + e.getMessage());
    }
  }

  @Override
  public DropNamespaceResponse dropNamespace(DropNamespaceRequest request) {
    if ("Cascade".equalsIgnoreCase(request.getBehavior())) {
      throw new InvalidInputException("Cascade behavior is not supported for this implementation");
    }

    ObjectIdentifier namespaceId = ObjectIdentifier.of(request.getId());
    ValidationUtil.checkArgument(
        namespaceId.levels() >= 2, "Namespace must have at least catalog and namespace levels");

    try {
      List<String> parts = namespaceId.listStyleId();
      String catalog = parts.get(0);
      List<String> namespaceParts = parts.subList(1, parts.size());
      String namespacePath = encodeNamespace(namespaceParts);

      restClient.delete("/v1/" + catalog + "/namespaces/" + namespacePath);
      LOG.info("Dropped namespace: {}.{}", catalog, namespacePath);
      return new DropNamespaceResponse();
    } catch (RestClientException e) {
      if (e.isNotFound()) {
        return new DropNamespaceResponse();
      }
      throw new InternalException("Failed to drop namespace: " + e.getMessage());
    }
  }

  @Override
  public NamespaceExistsResponse namespaceExists(NamespaceExistsRequest request) {
    ObjectIdentifier namespaceId = ObjectIdentifier.of(request.getId());
    ValidationUtil.checkArgument(
        namespaceId.levels() >= 2, "Namespace must have at least catalog and namespace levels");

    try {
      List<String> parts = namespaceId.listStyleId();
      String catalog = parts.get(0);
      List<String> namespaceParts = parts.subList(1, parts.size());
      String namespacePath = encodeNamespace(namespaceParts);

      restClient.get(
          "/v1/" + catalog + "/namespaces/" + namespacePath, PolarisModels.NamespaceResponse.class);
      return new NamespaceExistsResponse();
    } catch (RestClientException e) {
      if (e.isNotFound()) {
        throw new NamespaceNotFoundException("Namespace not found: " + namespaceId.stringStyleId());
      }
      throw new InternalException("Failed to check namespace existence: " + e.getMessage());
    }
  }

  @Override
  public TableExistsResponse tableExists(TableExistsRequest request) {
    ObjectIdentifier tableId = ObjectIdentifier.of(request.getId());
    ValidationUtil.checkArgument(
        tableId.levels() >= 3, "Table identifier must have catalog, namespace, and table name");

    try {
      List<String> parts = tableId.listStyleId();
      String catalog = parts.get(0);
      String tableName = parts.get(parts.size() - 1);
      List<String> namespaceParts = parts.subList(1, parts.size() - 1);
      String namespacePath = encodeNamespace(namespaceParts);

      restClient.get(
          "/polaris/v1/"
              + catalog
              + "/namespaces/"
              + namespacePath
              + "/generic-tables/"
              + tableName,
          PolarisModels.LoadGenericTableResponse.class);
      return new TableExistsResponse();
    } catch (RestClientException e) {
      if (e.isNotFound()) {
        throw new TableNotFoundException("Table not found: " + tableId.stringStyleId());
      }
      throw new InternalException("Failed to check table existence: " + e.getMessage());
    }
  }

  /**
   * Creates the Polaris generic table (format lance). Without a location the table goes to {@code
   * <namespace location>/<table>.lance}: Polaris gives every namespace a {@code location} but does
   * not default a generic table's base-location, and an entry without one cannot be read or
   * dropped.
   */
  @Override
  public DeclareTableResponse declareTable(DeclareTableRequest request) {
    ObjectIdentifier tableId = ObjectIdentifier.of(request.getId());
    ValidationUtil.checkArgument(
        tableId.levels() >= 3, "Table identifier must have catalog, namespace, and table name");
    String location = request.getLocation();
    if (location == null || location.isEmpty()) {
      location = defaultTableLocation(tableId);
    }
    PolarisModels.GenericTable table =
        createGenericTable(tableId, location, request.getProperties());

    DeclareTableResponse result = new DeclareTableResponse();
    result.setLocation(
        table != null && table.getBaseLocation() != null ? table.getBaseLocation() : location);
    result.setProperties(table != null ? table.getProperties() : null);
    result.setManagedVersioning(false);
    return result;
  }

  /** Adds an existing Lance dataset at {@code location} as a Polaris generic table. */
  @Override
  public RegisterTableResponse registerTable(RegisterTableRequest request) {
    ObjectIdentifier tableId = ObjectIdentifier.of(request.getId());
    ValidationUtil.checkArgument(
        tableId.levels() >= 3, "Table identifier must have catalog, namespace, and table name");
    ValidationUtil.checkArgument(
        request.getLocation() != null && !request.getLocation().isEmpty(),
        "registerTable needs a location");
    PolarisModels.GenericTable table =
        createGenericTable(tableId, request.getLocation(), request.getProperties());

    RegisterTableResponse result = new RegisterTableResponse();
    result.setLocation(
        table != null && table.getBaseLocation() != null
            ? table.getBaseLocation()
            : request.getLocation());
    result.setProperties(table != null ? table.getProperties() : null);
    return result;
  }

  private PolarisModels.GenericTable createGenericTable(
      ObjectIdentifier tableId, String location, Map<String, String> requestProperties) {
    List<String> parts = tableId.listStyleId();
    String catalog = parts.get(0);
    String tableName = parts.get(parts.size() - 1);
    String namespacePath = encodeNamespace(parts.subList(1, parts.size() - 1));
    Map<String, String> properties =
        LanceTableUtil.mergeTableProperties(
            requestProperties, Collections.singletonMap(TABLE_TYPE_KEY, TABLE_FORMAT_LANCE));
    PolarisModels.CreateGenericTableRequest tableRequest =
        new PolarisModels.CreateGenericTableRequest(
            tableName, TABLE_FORMAT_LANCE, location, null, properties);
    try {
      PolarisModels.LoadGenericTableResponse response =
          restClient.post(
              "/polaris/v1/" + catalog + "/namespaces/" + namespacePath + "/generic-tables",
              tableRequest,
              PolarisModels.LoadGenericTableResponse.class);
      LOG.info("Created Lance table {} at {}", tableId.stringStyleId(), location);
      return response != null ? response.getTable() : null;
    } catch (RestClientException e) {
      if (e.isConflict()) {
        throw new TableAlreadyExistsException("Table already exists: " + tableId.stringStyleId());
      }
      if (e.isNotFound()) {
        throw new NamespaceNotFoundException(
            "Namespace not found for table: " + tableId.stringStyleId());
      }
      throw new InternalException("Failed to create table: " + e.getMessage());
    }
  }

  /** {@code <namespace location>/<table>.lance}; fails if the namespace has no location. */
  private String defaultTableLocation(ObjectIdentifier tableId) {
    List<String> parts = tableId.listStyleId();
    DescribeNamespaceRequest nsRequest = new DescribeNamespaceRequest();
    nsRequest.setId(parts.subList(0, parts.size() - 1));
    Map<String, String> nsProperties = describeNamespace(nsRequest).getProperties();
    String nsLocation = nsProperties != null ? nsProperties.get("location") : null;
    if (nsLocation == null || nsLocation.isEmpty()) {
      throw new InvalidInputException(
          "No location for "
              + tableId.stringStyleId()
              + ": the request has none and its namespace has no 'location' property");
    }
    while (nsLocation.endsWith("/")) {
      nsLocation = nsLocation.substring(0, nsLocation.length() - 1);
    }
    return nsLocation + "/" + parts.get(parts.size() - 1) + ".lance";
  }

  @Override
  public DescribeTableResponse describeTable(DescribeTableRequest request) {
    if (Boolean.TRUE.equals(request.getLoadDetailedMetadata())) {
      throw new InvalidInputException(
          "load_detailed_metadata=true is not supported for this implementation");
    }

    ObjectIdentifier tableId = ObjectIdentifier.of(request.getId());
    ValidationUtil.checkArgument(
        tableId.levels() >= 3, "Table identifier must have catalog, namespace, and table name");

    try {
      List<String> parts = tableId.listStyleId();
      String catalog = parts.get(0);
      String tableName = parts.get(parts.size() - 1);
      List<String> namespaceParts = parts.subList(1, parts.size() - 1);
      String namespacePath = encodeNamespace(namespaceParts);

      PolarisModels.LoadGenericTableResponse response =
          restClient.get(
              "/polaris/v1/"
                  + catalog
                  + "/namespaces/"
                  + namespacePath
                  + "/generic-tables/"
                  + tableName,
              PolarisModels.LoadGenericTableResponse.class);

      PolarisModels.GenericTable table = response.getTable();

      if (!TABLE_FORMAT_LANCE.equals(table.getFormat())) {
        throw new InvalidInputException(
            String.format(
                "Table %s is not a Lance table (format: %s)",
                tableId.stringStyleId(), table.getFormat()));
      }

      DescribeTableResponse result = new DescribeTableResponse();
      result.setLocation(table.getBaseLocation());
      result.setProperties(table.getProperties());
      result.setManagedVersioning(false);
      if (Boolean.TRUE.equals(request.getCheckDeclared())) {
        result.setIsOnlyDeclared(
            LanceTableUtil.isOnlyDeclared(table.getBaseLocation(), Collections.emptyMap()));
      }
      return result;
    } catch (RestClientException e) {
      if (e.isNotFound()) {
        throw new TableNotFoundException("Table not found: " + tableId.stringStyleId());
      }
      throw new InternalException("Failed to describe table: " + e.getMessage());
    }
  }

  @Override
  public ListTablesResponse listTables(ListTablesRequest request) {
    ObjectIdentifier namespaceId = ObjectIdentifier.of(request.getId());
    ValidationUtil.checkArgument(
        namespaceId.levels() >= 2, "Must specify at least catalog and namespace");

    try {
      List<String> parts = namespaceId.listStyleId();
      String catalog = parts.get(0);
      List<String> namespaceParts = parts.subList(1, parts.size());
      String namespacePath = encodeNamespace(namespaceParts);

      String path = "/polaris/v1/" + catalog + "/namespaces/" + namespacePath + "/generic-tables";
      Set<String> tableNames = new LinkedHashSet<>();
      String pageToken = null;
      do {
        PolarisModels.ListGenericTablesResponse response =
            restClient.get(
                withQuery(path, "", pageToken), PolarisModels.ListGenericTablesResponse.class);
        if (response == null) {
          break;
        }
        if (response.getIdentifiers() != null) {
          for (PolarisModels.TableIdentifier id : response.getIdentifiers()) {
            if (shouldIncludeTable(
                catalog, namespacePath, id.getName(), request.getIncludeDeclared())) {
              tableNames.add(id.getName());
            }
          }
        }
        pageToken = response.getNextPageToken();
      } while (pageToken != null && !pageToken.isEmpty());

      ListTablesResponse result = new ListTablesResponse();
      result.setTables(tableNames);
      return result;
    } catch (RestClientException e) {
      if (e.isNotFound()) {
        throw new NamespaceNotFoundException("Namespace not found: " + namespaceId.stringStyleId());
      }
      throw new InternalException("Failed to list tables: " + e.getMessage());
    }
  }

  @Override
  public DeregisterTableResponse deregisterTable(DeregisterTableRequest request) {
    ObjectIdentifier tableId = ObjectIdentifier.of(request.getId());
    ValidationUtil.checkArgument(
        tableId.levels() >= 3, "Table identifier must have catalog, namespace, and table name");

    try {
      List<String> parts = tableId.listStyleId();
      String catalog = parts.get(0);
      String tableName = parts.get(parts.size() - 1);
      List<String> namespaceParts = parts.subList(1, parts.size() - 1);
      String namespacePath = encodeNamespace(namespaceParts);

      PolarisModels.LoadGenericTableResponse getResponse =
          restClient.get(
              "/polaris/v1/"
                  + catalog
                  + "/namespaces/"
                  + namespacePath
                  + "/generic-tables/"
                  + tableName,
              PolarisModels.LoadGenericTableResponse.class);

      PolarisModels.GenericTable table = getResponse != null ? getResponse.getTable() : null;
      if (table == null) {
        throw new TableNotFoundException("Table not found: " + tableId.stringStyleId());
      }
      if (!TABLE_FORMAT_LANCE.equalsIgnoreCase(table.getFormat())) {
        throw new InvalidInputException(
            String.format(
                "Table %s is not a Lance table (format: %s)",
                tableId.stringStyleId(), table.getFormat()));
      }

      String location = table.getBaseLocation();
      restClient.delete(
          "/polaris/v1/"
              + catalog
              + "/namespaces/"
              + namespacePath
              + "/generic-tables/"
              + tableName);

      DeregisterTableResponse result = new DeregisterTableResponse();
      result.setId(request.getId());
      result.setLocation(location);
      result.setProperties(table.getProperties());
      return result;
    } catch (RestClientException e) {
      if (e.isNotFound()) {
        throw new TableNotFoundException("Table not found: " + tableId.stringStyleId());
      }
      throw new InternalException("Failed to deregister table: " + e.getMessage());
    }
  }

  /**
   * Encodes namespace levels for a Polaris (Iceberg REST) URL path: each level percent-encoded,
   * levels joined by the unit separator 0x1F ("%1F"). Joining with "." addresses a single namespace
   * whose name contains dots, so nested namespaces were never found.
   */
  static String encodeNamespace(List<String> levels) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < levels.size(); i++) {
      if (i > 0) {
        sb.append("%1F");
      }
      sb.append(encode(levels.get(i)));
    }
    return sb.toString();
  }

  private static String encode(String value) {
    try {
      return URLEncoder.encode(value, "UTF-8").replace("+", "%20");
    } catch (UnsupportedEncodingException e) {
      throw new IllegalStateException(e);
    }
  }

  private static String withQuery(String path, String query, String pageToken) {
    StringBuilder sb = new StringBuilder(query);
    if (pageToken != null && !pageToken.isEmpty()) {
      if (sb.length() > 0) {
        sb.append('&');
      }
      sb.append("pageToken=").append(encode(pageToken));
    }
    return sb.length() == 0 ? path : path + "?" + sb;
  }

  @Override
  public void close() throws IOException {
    if (restClient != null) {
      restClient.close();
    }
  }

  private boolean shouldIncludeTable(
      String catalog, String namespacePath, String tableName, Boolean includeDeclared) {
    if (LanceTableUtil.includeDeclared(includeDeclared)) {
      return true;
    }

    try {
      PolarisModels.LoadGenericTableResponse response =
          restClient.get(
              "/polaris/v1/"
                  + catalog
                  + "/namespaces/"
                  + namespacePath
                  + "/generic-tables/"
                  + tableName,
              PolarisModels.LoadGenericTableResponse.class);
      PolarisModels.GenericTable table = response.getTable();
      if (table == null || !TABLE_FORMAT_LANCE.equalsIgnoreCase(table.getFormat())) {
        return false;
      }
      return LanceTableUtil.hasStorageComponents(table.getBaseLocation(), Collections.emptyMap());
    } catch (Exception e) {
      LOG.debug("Failed to check if table is Lance table: {}", e.getMessage());
      return false;
    }
  }
}
