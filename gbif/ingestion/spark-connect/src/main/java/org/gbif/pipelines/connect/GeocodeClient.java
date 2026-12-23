package org.gbif.pipelines.connect;

import com.fasterxml.jackson.core.type.TypeReference;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.function.Function;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeRequest;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse.Location;

/** Reverse geocodes using geocode-ws, normally a sidecar of the executor. */
record GeocodeClient(String url)
    implements Function<GeocodeRequest, GeocodeResponse>, Serializable {

  @Override
  public GeocodeResponse apply(GeocodeRequest r) {
    String uri = url + "/geocode/reverse?lat=" + r.getLat() + "&lng=" + r.getLng();
    if (r.getUncertaintyMeters() != null) {
      uri += "&uncertaintyMeters=" + r.getUncertaintyMeters();
    }
    try {
      return new GeocodeResponse(
          Terms.MAPPER.readValue(Http.get(uri), new TypeReference<List<Location>>() {}));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
