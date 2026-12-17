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
import org.lance.namespace.errors.InvalidInputException;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPolarisOAuth2TokenProvider {
  private HttpServer server;
  private final AtomicInteger requests = new AtomicInteger();
  private final List<String> bodies = new ArrayList<>();
  private volatile int status = 200;
  private volatile long expiresIn = 3600;

  @BeforeEach
  public void startServer() throws Exception {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext(
        "/api/catalog/v1/oauth/tokens",
        exchange -> {
          int n = requests.incrementAndGet();
          bodies.add(read(exchange.getRequestBody()));
          String body =
              status == 200
                  ? "{\"access_token\":\"token-"
                      + n
                      + "\",\"token_type\":\"bearer\",\"expires_in\":"
                      + expiresIn
                      + "}"
                  : "{\"error\":\"unauthorized_client\"}";
          byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
          exchange.sendResponseHeaders(status, bytes.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
          }
        });
    server.start();
  }

  @AfterEach
  public void stopServer() {
    server.stop(0);
  }

  private PolarisOAuth2TokenProvider provider() {
    Map<String, String> props = new HashMap<>();
    props.put("endpoint", "http://127.0.0.1:" + server.getAddress().getPort());
    props.put("client_id", "my client");
    props.put("client_secret", "s3cr&t");
    return new PolarisOAuth2TokenProvider(new PolarisNamespaceConfig(props));
  }

  @Test
  public void testFetchesOnceAndCaches() {
    PolarisOAuth2TokenProvider provider = provider();
    assertThat(provider.get()).isEqualTo("token-1");
    assertThat(provider.get()).isEqualTo("token-1");
    assertThat(requests.get()).isEqualTo(1);
    assertThat(bodies.get(0))
        .isEqualTo(
            "grant_type=client_credentials&client_id=my+client&client_secret=s3cr%26t"
                + "&scope=PRINCIPAL_ROLE%3AALL");
  }

  @Test
  public void testRenewsAfterExpiry() throws Exception {
    // expires_in shorter than the refresh margin: renewed after one second
    expiresIn = 1;
    PolarisOAuth2TokenProvider provider = provider();
    assertThat(provider.get()).isEqualTo("token-1");
    Thread.sleep(2100);
    assertThat(provider.get()).isEqualTo("token-2");
  }

  @Test
  public void testFailedTokenRequest() {
    status = 401;
    assertThatThrownBy(() -> provider().get())
        .isInstanceOf(InternalException.class)
        .hasMessageContaining("HTTP 401");
  }

  @Test
  public void testClientIdWithoutSecretIsRejected() {
    Map<String, String> props = new HashMap<>();
    props.put("endpoint", "http://localhost:8181");
    props.put("client_id", "only-id");
    assertThatThrownBy(() -> new PolarisNamespaceConfig(props))
        .isInstanceOf(InvalidInputException.class);
  }

  private static String read(InputStream in) throws java.io.IOException {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    byte[] chunk = new byte[1024];
    int n;
    while ((n = in.read(chunk)) != -1) {
      buffer.write(chunk, 0, n);
    }
    return new String(buffer.toByteArray(), StandardCharsets.UTF_8);
  }
}
