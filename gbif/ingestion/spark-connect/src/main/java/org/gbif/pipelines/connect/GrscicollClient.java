package org.gbif.pipelines.connect;

import java.io.Serializable;
import java.util.function.Function;
import org.gbif.pipelines.core.parsers.grscicoll.GrscicollLookupRequest;
import org.gbif.pipelines.core.parsers.grscicoll.GrscicollLookupResponse;

/** Matches institutions and collections using the lookup of the GBIF registry. */
record GrscicollClient(String url)
    implements Function<GrscicollLookupRequest, GrscicollLookupResponse>, Serializable {

  @Override
  public GrscicollLookupResponse apply(GrscicollLookupRequest request) {
    return Http.get(url + "/grscicoll/lookup", request, GrscicollLookupResponse.class);
  }
}
