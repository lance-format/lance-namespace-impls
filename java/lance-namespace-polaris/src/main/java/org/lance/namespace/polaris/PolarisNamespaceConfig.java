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

import org.lance.namespace.errors.InvalidInputException;

import java.util.Map;

/** Configuration for Polaris namespace implementation. */
public class PolarisNamespaceConfig {
  public static final String POLARIS_ENDPOINT = "endpoint";
  public static final String POLARIS_AUTH_TOKEN = "auth_token";
  public static final String POLARIS_CLIENT_ID = "client_id";
  public static final String POLARIS_CLIENT_SECRET = "client_secret";
  public static final String POLARIS_SCOPE = "scope";
  public static final String POLARIS_OAUTH2_SERVER_URI = "oauth2_server_uri";
  private static final String DEFAULT_SCOPE = "PRINCIPAL_ROLE:ALL";
  public static final String POLARIS_CONNECT_TIMEOUT = "connect_timeout";
  public static final String POLARIS_READ_TIMEOUT = "read_timeout";
  public static final String POLARIS_MAX_RETRIES = "max_retries";

  private static final int DEFAULT_CONNECT_TIMEOUT = 10000; // 10 seconds
  private static final int DEFAULT_READ_TIMEOUT = 30000; // 30 seconds
  private static final int DEFAULT_MAX_RETRIES = 3;

  private final String endpoint;
  private final String authToken;
  private final String clientId;
  private final String clientSecret;
  private final String scope;
  private final String oauth2ServerUri;
  private final int connectTimeout;
  private final int readTimeout;
  private final int maxRetries;

  public PolarisNamespaceConfig(Map<String, String> properties) {
    this.endpoint = getRequiredProperty(properties, POLARIS_ENDPOINT);
    this.authToken = properties.get(POLARIS_AUTH_TOKEN);
    this.clientId = properties.get(POLARIS_CLIENT_ID);
    this.clientSecret = properties.get(POLARIS_CLIENT_SECRET);
    this.scope = properties.getOrDefault(POLARIS_SCOPE, DEFAULT_SCOPE);
    this.oauth2ServerUri = properties.get(POLARIS_OAUTH2_SERVER_URI);
    this.connectTimeout =
        Integer.parseInt(
            properties.getOrDefault(
                POLARIS_CONNECT_TIMEOUT, String.valueOf(DEFAULT_CONNECT_TIMEOUT)));
    this.readTimeout =
        Integer.parseInt(
            properties.getOrDefault(POLARIS_READ_TIMEOUT, String.valueOf(DEFAULT_READ_TIMEOUT)));
    this.maxRetries =
        Integer.parseInt(
            properties.getOrDefault(POLARIS_MAX_RETRIES, String.valueOf(DEFAULT_MAX_RETRIES)));

    validateConfig();
  }

  private String getRequiredProperty(Map<String, String> properties, String key) {
    String value = properties.get(key);
    if (value == null || value.trim().isEmpty()) {
      throw new InvalidInputException(
          String.format("Required configuration property '%s' is not set", key));
    }
    return value.trim();
  }

  private void validateConfig() {
    if (!endpoint.startsWith("http://") && !endpoint.startsWith("https://")) {
      throw new InvalidInputException(
          "Polaris endpoint must start with http:// or https://: " + endpoint);
    }

    if ((clientId == null) != (clientSecret == null)) {
      throw new InvalidInputException(
          "Both client_id and client_secret must be set for OAuth2 client credentials");
    }

    if (connectTimeout <= 0) {
      throw new InvalidInputException("Connect timeout must be positive: " + connectTimeout);
    }

    if (readTimeout <= 0) {
      throw new InvalidInputException("Read timeout must be positive: " + readTimeout);
    }

    if (maxRetries < 0) {
      throw new InvalidInputException("Max retries cannot be negative: " + maxRetries);
    }
  }

  public String getEndpoint() {
    return endpoint;
  }

  public String getAuthToken() {
    return authToken;
  }

  public String getClientId() {
    return clientId;
  }

  public String getClientSecret() {
    return clientSecret;
  }

  public String getScope() {
    return scope;
  }

  public boolean hasClientCredentials() {
    return clientId != null && clientSecret != null;
  }

  /** Token endpoint: oauth2_server_uri if set, else {endpoint}/api/catalog/v1/oauth/tokens. */
  public String getOAuth2ServerUri() {
    return oauth2ServerUri != null ? oauth2ServerUri : getFullApiUrl() + "/v1/oauth/tokens";
  }

  public int getConnectTimeout() {
    return connectTimeout;
  }

  public int getReadTimeout() {
    return readTimeout;
  }

  public int getMaxRetries() {
    return maxRetries;
  }

  /** Get the full API URL for Polaris catalog operations. Format: {endpoint}/api/catalog */
  public String getFullApiUrl() {
    String baseUrl =
        endpoint.endsWith("/") ? endpoint.substring(0, endpoint.length() - 1) : endpoint;
    return baseUrl + "/api/catalog";
  }
}
