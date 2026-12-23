package org.gbif.pipelines.connect;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.core.type.TypeReference;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.net.URLEncoder;
import java.util.Map;
import java.util.stream.Collectors;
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

  private static final int ATTEMPTS = 10; // about 2 minutes
  private static final int CONNECT_ATTEMPTS = 45; // about 20 minutes, for a starting sidecar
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

  private static final int MAX_QUERY = 7_500; // servers commonly reject headers over 8 KB

  private record Response(int status, byte[] body) {}

  /** Sends the fields of the request as parameters. Null if they are too long to be real values. */
  static <T> T get(String uri, Object request, Class<T> type) {
    String query =
        Terms.MAPPER
            .convertValue(request, new TypeReference<Map<String, String>>() {})
            .entrySet()
            .stream()
            .map(e -> e.getKey() + "=" + URLEncoder.encode(e.getValue(), UTF_8))
            .collect(Collectors.joining("&"));
    if (query.length() > MAX_QUERY) {
      return null;
    }
    try {
      return Terms.MAPPER.readValue(get(uri + "?" + query), type);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Retries temporary failures. Anything else fails the task, so no record is silently wrong. */
  static byte[] get(String uri) {
    for (int attempt = 1; ; attempt++) {
      String error;
      int attempts = ATTEMPTS;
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
        if (e instanceof ConnectException) { // refused, so nothing is listening yet
          attempts = CONNECT_ATTEMPTS;
        }
      }
      if (attempt >= attempts) {
        throw new IllegalStateException(error + " after " + attempt + " attempts: " + uri);
      }
      try {
        Thread.sleep(Math.min(30_000L, 250L << Math.min(attempt, 7)));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
  }
}
