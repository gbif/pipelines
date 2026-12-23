package org.gbif.pipelines.connect;

import java.io.IOException;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.util.Timeout;

/**
 * Calls the lookup services, using one client per JVM shared by all its tasks. Requests block on
 * pooled connections, which costs less CPU than the JDK's client as that hands each request to
 * other threads.
 */
class Http {

  private static final int ATTEMPTS = 10; // about 2 minutes, for a sidecar that is starting
  private static final int MAX_CONNECTIONS = 256; // more than the concurrent tasks of an executor

  /** Retries are done here, and compression would only cost CPU on calls within a pod. */
  private static final CloseableHttpClient CLIENT =
      HttpClients.custom()
          .setConnectionManager(
              PoolingHttpClientConnectionManagerBuilder.create()
                  .setMaxConnTotal(MAX_CONNECTIONS)
                  .setMaxConnPerRoute(MAX_CONNECTIONS)
                  .setDefaultConnectionConfig(
                      ConnectionConfig.custom()
                          .setConnectTimeout(Timeout.ofSeconds(10))
                          .setSocketTimeout(Timeout.ofSeconds(60))
                          .build())
                  .build())
          .setDefaultRequestConfig(
              RequestConfig.custom().setResponseTimeout(Timeout.ofSeconds(60)).build())
          .disableAutomaticRetries()
          .disableRedirectHandling()
          .disableCookieManagement()
          .disableAuthCaching()
          .disableContentCompression()
          .build();

  private record Response(int status, byte[] body) {}

  /** Retries temporary failures. Anything else fails the task, so no record is silently wrong. */
  static byte[] get(String uri) {
    for (int attempt = 1; ; attempt++) {
      String error;
      try {
        Response response =
            CLIENT.execute(
                new HttpGet(uri),
                r -> new Response(r.getCode(), EntityUtils.toByteArray(r.getEntity())));
        if (response.status == 200) {
          return response.body;
        }
        error = "HTTP " + response.status;
        if (response.status < 500 && response.status != 429) {
          throw new IllegalStateException(error + " from " + uri);
        }
      } catch (IOException e) {
        error = e.toString();
      }
      if (attempt == ATTEMPTS) {
        throw new IllegalStateException(error + " after " + ATTEMPTS + " attempts: " + uri);
      }
      try {
        Thread.sleep(Math.min(30_000L, 250L << attempt));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
  }
}
