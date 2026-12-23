package org.gbif.pipelines.connect;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeRequest;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse.Location;

/** Reverse geocodes using geocode-ws, normally a sidecar of the executor. */
class GeocodeClient implements Function<GeocodeRequest, GeocodeResponse> {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final int ATTEMPTS = 10; // about 2 minutes, for a sidecar that is starting
  private static final Map<String, GeocodeClient> INSTANCES = new ConcurrentHashMap<>();

  private final HttpClient http =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
  private final String url;

  private GeocodeClient(String url) {
    this.url = url;
  }

  /** One client per JVM, shared by all its tasks. */
  static GeocodeClient get(String url) {
    return INSTANCES.computeIfAbsent(url, GeocodeClient::new);
  }

  @Override
  public GeocodeResponse apply(GeocodeRequest r) {
    String uri = url + "/geocode/reverse?lat=" + r.getLat() + "&lng=" + r.getLng();
    if (r.getUncertaintyMeters() != null) {
      uri += "&uncertaintyMeters=" + r.getUncertaintyMeters();
    }
    try {
      return new GeocodeResponse(
          MAPPER.readValue(fetch(uri), new TypeReference<List<Location>>() {}));
    } catch (IOException e) {
      throw new IllegalStateException("Geocoding failed: " + uri, e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /** Retries temporary failures. Anything else fails the task, so no record is silently wrong. */
  private byte[] fetch(String uri) throws IOException, InterruptedException {
    HttpRequest request =
        HttpRequest.newBuilder(URI.create(uri)).timeout(Duration.ofSeconds(60)).build();
    for (int attempt = 1; ; attempt++) {
      String error;
      try {
        HttpResponse<byte[]> response = http.send(request, HttpResponse.BodyHandlers.ofByteArray());
        if (response.statusCode() == 200) {
          return response.body();
        }
        error = "HTTP " + response.statusCode();
        if (response.statusCode() < 500 && response.statusCode() != 429) {
          throw new IllegalStateException(error + " from " + uri);
        }
      } catch (IOException e) {
        error = e.toString();
      }
      if (attempt == ATTEMPTS) {
        throw new IOException(error + " after " + ATTEMPTS + " attempts");
      }
      Thread.sleep(Math.min(30_000L, 250L << attempt));
    }
  }
}
