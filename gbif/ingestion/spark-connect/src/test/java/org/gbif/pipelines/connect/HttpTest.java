package org.gbif.pipelines.connect;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class HttpTest {

  private final AtomicInteger requests = new AtomicInteger();
  private int firstStatus;
  private HttpServer server;
  private String url;

  /** Answers the first request with firstStatus, and the others with 200 and the query. */
  @BeforeEach
  void start() throws Exception {
    start(0);
  }

  private void start(int port) throws Exception {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 0);
    server.createContext(
        "/",
        exchange -> {
          byte[] body = exchange.getRequestURI().getRawQuery().getBytes(UTF_8);
          int status = requests.incrementAndGet() == 1 ? firstStatus : 200;
          exchange.sendResponseHeaders(status, body.length);
          exchange.getResponseBody().write(body);
          exchange.close();
        });
    server.start();
    url = "http://localhost:" + server.getAddress().getPort() + "/?name=M%C3%BCll+%26";
  }

  @AfterEach
  void stop() {
    server.stop(0);
  }

  @Test
  void retriesATemporaryFailure() {
    firstStatus = 503;
    assertEquals("name=M%C3%BCll+%26", new String(Http.get(url), UTF_8));
    assertEquals(2, requests.get());
  }

  @Test
  void waitsForAServiceThatIsStarting() throws Exception {
    firstStatus = 200;
    int port = server.getAddress().getPort();
    server.stop(0);
    Thread starting =
        new Thread(
            () -> {
              try {
                Thread.sleep(1_000);
                start(port);
              } catch (Exception e) {
                throw new IllegalStateException(e);
              }
            });
    starting.start();
    assertEquals("name=M%C3%BCll+%26", new String(Http.get(url), UTF_8));
    starting.join();
  }

  @Test
  void failsAtOnceIfTheRequestIsRejected() {
    firstStatus = 400;
    assertThrows(IllegalStateException.class, () -> Http.get(url));
    assertEquals(1, requests.get());
  }
}
