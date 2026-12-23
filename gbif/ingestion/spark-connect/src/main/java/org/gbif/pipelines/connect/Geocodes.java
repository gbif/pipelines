package org.gbif.pipelines.connect;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeRequest;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse.Location;

/**
 * The geocodes needed to interpret one location. Interpreting can take several, as other
 * coordinates are tried (e.g. swapped) if they are not in the country. GeocodeUdf collects them and
 * LocationUdf reuses them, so the service is only called again if one is missing.
 */
class Geocodes implements Function<GeocodeRequest, GeocodeResponse> {

  /** One geocode, as JSON. */
  record Geocode(Double lat, Double lng, Double uncertaintyMeters, List<Location> locations) {}

  private final Map<GeocodeRequest, GeocodeResponse> known = new LinkedHashMap<>();
  private final Function<GeocodeRequest, GeocodeResponse> service;

  Geocodes(String json, Function<GeocodeRequest, GeocodeResponse> service)
      throws JsonProcessingException {
    this.service = service;
    if (json != null) {
      for (Geocode g : Terms.MAPPER.readValue(json, new TypeReference<List<Geocode>>() {})) {
        known.put(
            GeocodeRequest.create(g.lat, g.lng, g.uncertaintyMeters),
            new GeocodeResponse(g.locations == null ? List.of() : g.locations));
      }
    }
  }

  @Override
  public GeocodeResponse apply(GeocodeRequest request) {
    return known.computeIfAbsent(request, service);
  }

  String toJson() throws JsonProcessingException {
    return Terms.MAPPER.writeValueAsString(
        known.entrySet().stream()
            .map(
                e ->
                    new Geocode(
                        e.getKey().getLat(),
                        e.getKey().getLng(),
                        e.getKey().getUncertaintyMeters(),
                        e.getValue().getLocations()))
            .toList());
  }
}
