package org.gbif.pipelines.core.parsers.location.parser;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.gbif.kvs.KeyValueStore;
import org.gbif.kvs.geocode.GeocodeRequest;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.rest.client.geocode.GeocodeResponse;

/** Finds the identifiers of features in the given geocode layers which contain the coordinates. */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class GeocodeLayerParser {

  public static List<String> parseLayerIds(
      LocationRecord lr,
      KeyValueStore<GeocodeRequest, GeocodeResponse> kvStore,
      Set<String> layers) {
    Objects.requireNonNull(lr, "LocationRecord is required");
    Objects.requireNonNull(kvStore, "GeocodeService kvStore is required");

    // Take parsed values. Uncertainty isn't needed, but included anyway so we hit the cache.
    GeocodeRequest latLng =
        GeocodeRequest.create(
            lr.getDecimalLatitude(),
            lr.getDecimalLongitude(),
            lr.getCoordinateUncertaintyInMeters());

    if (latLng.getLat() == null || latLng.getLng() == null) {
      throw new IllegalArgumentException("Empty coordinates");
    }

    if (!latLng.isValid()) {
      return Collections.emptyList();
    }

    GeocodeResponse geocodeResponse = kvStore.get(latLng);
    if (geocodeResponse == null || geocodeResponse.getLocations() == null) {
      return Collections.emptyList();
    }

    // Distinct identifiers, keeping the order returned by the geocode service.
    Set<String> ids = new LinkedHashSet<>();
    for (GeocodeResponse.Location l : geocodeResponse.getLocations()) {
      if (l.getType() != null
          && layers.contains(l.getType())
          && l.getId() != null
          && l.getDistance() != null
          && l.getDistance() == 0) {
        ids.add(l.getId());
      }
    }
    return new ArrayList<>(ids);
  }
}
