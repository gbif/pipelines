package org.gbif.pipelines.connect;

import java.io.Serializable;
import java.util.function.Function;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchRequest;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchResponse;

/** Matches names using matching-ws, normally a sidecar of the executor. */
record MatchClient(String url)
    implements Function<NameUsageMatchRequest, NameUsageMatchResponse>, Serializable {

  @Override
  public NameUsageMatchResponse apply(NameUsageMatchRequest request) {
    return Http.get(url + "/species/match", request, NameUsageMatchResponse.class);
  }
}
