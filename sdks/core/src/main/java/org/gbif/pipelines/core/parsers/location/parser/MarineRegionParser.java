package org.gbif.pipelines.core.parsers.location.parser;

import java.util.List;
import java.util.Set;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.gbif.kvs.KeyValueStore;
import org.gbif.kvs.geocode.GeocodeRequest;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.rest.client.geocode.GeocodeResponse;

/**
 * Finds the Marine Regions (https://www.marineregions.org/) containing the coordinates, using the
 * MR (combined), MR EEZ, MR IHO and MR LME layers of the geocode service.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class MarineRegionParser {

  public static final Set<String> MARINE_REGION_LAYERS = Set.of("MR", "MR_EEZ", "MR_IHO", "MR_LME");

  public static List<String> parseMarineRegions(
      LocationRecord lr, KeyValueStore<GeocodeRequest, GeocodeResponse> kvStore) {
    return GeocodeLayerParser.parseLayerIds(lr, kvStore, MARINE_REGION_LAYERS);
  }
}
