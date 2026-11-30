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
 * Finds the Key Biodiversity Area (https://www.keybiodiversityareas.org/) sites containing the
 * coordinates, using the KBA layer of the geocode service.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class KbaSiteParser {

  public static final Set<String> KBA_LAYERS = Set.of("KBA");

  public static List<String> parseKbaSites(
      LocationRecord lr, KeyValueStore<GeocodeRequest, GeocodeResponse> kvStore) {
    return GeocodeLayerParser.parseLayerIds(lr, kvStore, KBA_LAYERS);
  }
}
