package org.gbif.pipelines.core.interpreters;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeRequest;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse;

public class KeyValueTestStore implements Function<GeocodeRequest, GeocodeResponse>, Serializable {

  private final Map<GeocodeRequest, GeocodeResponse> map = new HashMap<>();

  @Override
  public GeocodeResponse apply(GeocodeRequest latLng) {
    return map.get(latLng);
  }

  public void put(GeocodeRequest latLng, GeocodeResponse value) {
    map.put(latLng, value);
  }
}
