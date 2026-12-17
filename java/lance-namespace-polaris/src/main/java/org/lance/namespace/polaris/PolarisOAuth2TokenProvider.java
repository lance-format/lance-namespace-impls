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

import org.lance.namespace.errors.InternalException;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UnsupportedEncodingException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.function.Supplier;

/**
 * OAuth2 client-credentials tokens for Polaris, fetched on first use and renewed before they
 * expire, so a long-running engine (a Trino coordinator) does not start failing with HTTP 401.
 */
class PolarisOAuth2TokenProvider implements Supplier<String> {
  private static final long REFRESH_MARGIN_SECONDS = 60;
  private static final long DEFAULT_EXPIRES_IN_SECONDS = 3600;

  private final String tokenUri;
  private final String form;
  private final int connectTimeoutMs;
  private final int readTimeoutMs;
  private final ObjectMapper mapper = new ObjectMapper();

  private String token;
  private long refreshAtEpochSeconds;

  PolarisOAuth2TokenProvider(PolarisNamespaceConfig config) {
    this.tokenUri = config.getOAuth2ServerUri();
    this.form =
        "grant_type=client_credentials"
            + "&client_id="
            + encode(config.getClientId())
            + "&client_secret="
            + encode(config.getClientSecret())
            + "&scope="
            + encode(config.getScope());
    this.connectTimeoutMs = config.getConnectTimeout();
    this.readTimeoutMs = config.getReadTimeout();
  }

  @Override
  public synchronized String get() {
    long now = System.currentTimeMillis() / 1000;
    if (token == null || now >= refreshAtEpochSeconds) {
      fetch(now);
    }
    return token;
  }

  private void fetch(long now) {
    HttpURLConnection conn = null;
    try {
      conn = (HttpURLConnection) new URL(tokenUri).openConnection();
      conn.setRequestMethod("POST");
      conn.setConnectTimeout(connectTimeoutMs);
      conn.setReadTimeout(readTimeoutMs);
      conn.setDoOutput(true);
      conn.setRequestProperty("Content-Type", "application/x-www-form-urlencoded");
      try (OutputStream out = conn.getOutputStream()) {
        out.write(form.getBytes(StandardCharsets.UTF_8));
      }
      int status = conn.getResponseCode();
      String body = read(status < 400 ? conn.getInputStream() : conn.getErrorStream());
      if (status != 200) {
        throw new InternalException("Polaris token request failed: HTTP " + status + ": " + body);
      }
      JsonNode json = mapper.readTree(body);
      JsonNode accessToken = json.get("access_token");
      if (accessToken == null || accessToken.asText().isEmpty()) {
        throw new InternalException("Polaris token response has no access_token");
      }
      long expiresIn =
          json.has("expires_in") ? json.get("expires_in").asLong() : DEFAULT_EXPIRES_IN_SECONDS;
      this.token = accessToken.asText();
      this.refreshAtEpochSeconds = now + Math.max(1, expiresIn - REFRESH_MARGIN_SECONDS);
    } catch (IOException e) {
      throw new InternalException("Polaris token request failed: " + e.getMessage());
    } finally {
      if (conn != null) {
        conn.disconnect();
      }
    }
  }

  private static String read(InputStream in) throws IOException {
    if (in == null) {
      return "";
    }
    try (InputStream input = in) {
      ByteArrayOutputStream buffer = new ByteArrayOutputStream();
      byte[] chunk = new byte[4096];
      int n;
      while ((n = input.read(chunk)) != -1) {
        buffer.write(chunk, 0, n);
      }
      return new String(buffer.toByteArray(), StandardCharsets.UTF_8);
    }
  }

  private static String encode(String value) {
    try {
      return URLEncoder.encode(value, "UTF-8");
    } catch (UnsupportedEncodingException e) {
      throw new IllegalStateException(e);
    }
  }
}
