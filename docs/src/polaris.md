# Apache Polaris

This document describes how the Polaris Catalog implements the Lance Namespace client spec.

## Background

Apache Polaris is an open-source catalog implementation for Apache Iceberg that provides a REST API for managing tables and namespaces. 
Polaris supports the Generic Table API which allows registering non-Iceberg table formats. 
For details on Polaris Catalog, see the [Polaris Catalog Documentation](https://polaris.apache.org).

## Namespace Implementation Configuration Properties

The Lance Polaris namespace implementation accepts the following configuration properties:

The **endpoint** property is required and specifies the Polaris server endpoint URL (e.g., `http://localhost:8181`). Must start with `http://` or `https://`.

The **auth_token** property is optional and specifies the bearer token for authentication.

The **connect_timeout** property is optional and specifies the connection timeout in milliseconds. Default value is `10000` (10 seconds).

The **read_timeout** property is optional and specifies the read timeout in milliseconds. Default value is `30000` (30 seconds).

The **max_retries** property is optional and specifies the maximum number of retries for failed requests. Default value is `3`.

## Object Mapping

### Namespace

The **root namespace** (empty identifier) represents the Polaris server itself.

The **catalog** is the first level of the namespace hierarchy. It determines which Polaris catalog the operations target. A single-element identifier (e.g., `["my-catalog"]`) lists all top-level namespaces under that catalog.

A **child namespace** is a nested namespace in Polaris. Polaris supports arbitrary nesting depth. The **namespace identifier** format is `[catalog, namespace1, namespace2, ...]` (e.g., `["my-catalog", "schema", "subschema"]`).

For API calls, namespace levels (excluding the catalog) are URL-encoded and joined with the unit separator `0x1F` (`%1F`), as the Iceberg REST specification requires. Joining with `.` would address a single namespace whose name contains a dot. The catalog is used in the API path as `/api/catalog/v1/{catalog}/namespaces`.

**Namespace properties** are stored in the namespace's properties map, returned by the Polaris namespace API.

### Table

A **table** is represented as a [Generic Table](https://github.com/polaris-catalog/polaris/blob/main/spec/polaris-catalog-apis/generic-tables-api.yaml) object in Polaris with `format` set to `lance`.

The **table identifier** format is `[catalog, namespace1, namespace2, ..., table_name]` (e.g., `["my-catalog", "schema", "my_table"]`).

The **table location** is stored in the `base-location` field of the Generic Table, pointing to the root location of the Lance table.

**Table properties** are stored in the Generic Table's `properties` map. An optional `doc` field can store a table description.

## Lance Table Identification

A table in Polaris is identified as a Lance table when it is a Generic Table with `format` set to `lance`. The `base-location` may be declared before a Lance dataset exists. The table `properties` should contain `table_type=lance` for consistency with other catalog implementations.

## Basic Operations

### CreateNamespace

Creates a new namespace in Polaris.

The implementation:

1. Parse the namespace identifier to extract the catalog (first level) and namespace levels
2. Validate that at least 2 levels are provided (catalog + namespace)
3. Construct a CreateNamespaceRequest with the namespace array and properties
4. POST to `/api/catalog/v1/{catalog}/namespaces` endpoint
5. Return the created namespace properties

**Error Handling:**

If the namespace already exists, return error code `2` (NamespaceAlreadyExists).

If the parent namespace does not exist, return error code `1` (NamespaceNotFound).

If the server returns an error, return error code `18` (Internal).

### ListNamespaces

Lists child namespaces under a given parent namespace.

The implementation:

1. Parse the parent namespace identifier to extract the catalog (first level)
2. Validate that at least 1 level (catalog) is provided
3. For catalog-level listing: GET `/api/catalog/v1/{catalog}/namespaces`
4. For nested namespace listing: GET `/api/catalog/v1/{catalog}/namespaces?parent={parent}`, with the parent levels encoded as above
5. Follow `next-page-token` until every page is read
6. Return the name of each child namespace (the last level of each response namespace), relative to the parent

**Error Handling:**

If the parent namespace does not exist, return error code `1` (NamespaceNotFound).

If the server returns an error, return error code `18` (Internal).

### DescribeNamespace

Retrieves properties and metadata for a namespace.

The implementation:

1. Parse the namespace identifier to extract the catalog (first level) and namespace path
2. Validate that at least 2 levels are provided (catalog + namespace)
3. GET `/api/catalog/v1/{catalog}/namespaces/{namespace}` with URL-encoded namespace path
4. Return the namespace properties

**Error Handling:**

If the namespace does not exist, return error code `1` (NamespaceNotFound).

If the server returns an error, return error code `18` (Internal).

### DropNamespace

Removes a namespace from Polaris. Only RESTRICT mode is supported; CASCADE mode is not implemented.

The implementation:

1. Parse the namespace identifier to extract the catalog (first level) and namespace path
2. Validate that at least 2 levels are provided (catalog + namespace)
3. DELETE `/api/catalog/v1/{catalog}/namespaces/{namespace}` with URL-encoded namespace path

**Error Handling:**

If the namespace does not exist, return error code `1` (NamespaceNotFound).

If the namespace is not empty, return error code `3` (NamespaceNotEmpty).

If the server returns an error, return error code `18` (Internal).

### DeclareTable

Declares a new Lance table in Polaris without creating the underlying data.

The implementation:

1. Parse the table identifier to extract catalog (first level), namespace (middle levels), and table name (last level)
2. Validate that at least 3 levels are provided (catalog + namespace + table)
3. Construct a CreateGenericTableRequest with:
    - `name`: the table name
    - `format`: `lance`
    - `base-location`: the specified location; when none is given, `{namespace location}/{table name}.lance`, where the namespace location is the namespace's `location` property (Polaris does not default a generic table's location)
    - `doc`: optional description from properties
    - `properties`: table properties including `table_type=lance`
4. POST to `/api/catalog/polaris/v1/{catalog}/namespaces/{namespace}/generic-tables`
5. Return the created table location, table properties, and `managed_versioning=false`

**Error Handling:**

If the parent namespace does not exist, return error code `1` (NamespaceNotFound).

If the table already exists, return error code `5` (TableAlreadyExists).

If the server returns an error, return error code `18` (Internal).

### RegisterTable

Registers an existing Lance dataset as a Lance table in Polaris.

The implementation:

1. Parse the table identifier to extract catalog (first level), namespace (middle levels), and table name (last level)
2. Validate that at least 3 levels are provided and that a location is given
3. POST a CreateGenericTableRequest (format `lance`, `base-location` set to the given location) to `/api/catalog/polaris/v1/{catalog}/namespaces/{namespace}/generic-tables`
4. Return the table location and properties

**Error Handling:**

If the parent namespace does not exist, return error code `1` (NamespaceNotFound).

If the table already exists, return error code `5` (TableAlreadyExists).

If the server returns an error, return error code `18` (Internal).

### ListTables

Lists all Lance tables in a namespace.

The implementation:

1. Parse the namespace identifier to extract the catalog (first level) and namespace path
2. Validate that at least 2 levels are provided (catalog + namespace)
3. GET `/api/catalog/polaris/v1/{catalog}/namespaces/{namespace}/generic-tables`, following `next-page-token` until every page is read
4. When `include_declared=true` or unset, extract table names from the response identifiers
5. When `include_declared=false`, load each generic table and only include entries whose `base-location` can be opened as a Lance dataset

**Error Handling:**

If the namespace does not exist, return error code `1` (NamespaceNotFound).

If the server returns an error, return error code `18` (Internal).

### DescribeTable

Retrieves metadata for a Lance table. Only `load_detailed_metadata=false` is supported. The response includes the table location, Polaris table properties as `properties`, and `managed_versioning=false`.

The implementation:

1. Parse the table identifier to extract catalog (first level), namespace (middle levels), and table name (last level)
2. Validate that at least 3 levels are provided (catalog + namespace + table)
3. GET `/api/catalog/polaris/v1/{catalog}/namespaces/{namespace}/generic-tables/{table}`
4. Verify the table format is `lance`
5. Return the table location from `base-location` and Polaris table properties
6. If `check_declared=true`, set `is_only_declared=true` when the location cannot be opened as a Lance dataset

**Error Handling:**

If the table does not exist, return error code `4` (TableNotFound).

If the table format is not `lance`, return error code `13` (InvalidInput).

If the server returns an error, return error code `18` (Internal).

### DeregisterTable

Removes a Lance table registration from Polaris without deleting the underlying data.

The implementation:

1. Parse the table identifier to extract catalog (first level), namespace (middle levels), and table name (last level)
2. Validate that at least 3 levels are provided (catalog + namespace + table)
3. Load the generic table, then DELETE `/api/catalog/polaris/v1/{catalog}/namespaces/{namespace}/generic-tables/{table}`
4. Return the table id, location, and Polaris table properties

**Error Handling:**

If the table does not exist, return error code `4` (TableNotFound).

If the server returns an error, return error code `18` (Internal).
