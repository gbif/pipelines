package org.gbif.pipelines.core.parsers.location.parser;

import java.util.List;
import java.util.Set;
import java.util.function.Function;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeRequest;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse;
import org.gbif.pipelines.io.avro.LocationRecord;

/**
 * Finds the Key Biodiversity Area (https://www.keybiodiversityareas.org/) sites containing the
 * coordinates, using the KBA layer of the geocode service.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class KbaSiteParser {

  public static final Set<String> KBA_LAYERS = Set.of("KBA");

  public static List<String> parseKbaSites(
      LocationRecord lr, Function<GeocodeRequest, GeocodeResponse> geocoder) {
    return GeocodeLayerParser.parseLayerIds(lr, geocoder, KBA_LAYERS);
  }
}
