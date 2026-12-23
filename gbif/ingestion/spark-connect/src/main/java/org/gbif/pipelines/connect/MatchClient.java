package org.gbif.pipelines.connect;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.core.type.TypeReference;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.net.URLEncoder;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchRequest;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchResponse;

/** Matches names using matching-ws, normally a sidecar of the executor. */
record MatchClient(String url)
    implements Function<NameUsageMatchRequest, NameUsageMatchResponse>, Serializable {

  private static final int MAX_LENGTH = 7_500; // servers commonly reject headers over 8 KB

  @Override
  public NameUsageMatchResponse apply(NameUsageMatchRequest request) {
    String query =
        Terms.MAPPER
            .convertValue(request, new TypeReference<Map<String, String>>() {})
            .entrySet()
            .stream()
            .map(e -> e.getKey() + "=" + URLEncoder.encode(e.getValue(), UTF_8))
            .collect(Collectors.joining("&"));
    if (query.length() > MAX_LENGTH) {
      return null; // not a name, so no match
    }
    try {
      return Terms.MAPPER.readValue(
          Http.get(url + "/species/match?" + query), NameUsageMatchResponse.class);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
