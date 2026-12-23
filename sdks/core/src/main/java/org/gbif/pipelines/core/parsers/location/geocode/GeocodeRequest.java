package org.gbif.pipelines.core.parsers.location.geocode;

import java.io.Serializable;
import lombok.AllArgsConstructor;
import lombok.Data;

/** A coordinate, with an optional uncertainty, to be reverse geocoded. */
@Data
@AllArgsConstructor(staticName = "create")
public class GeocodeRequest implements Serializable {

  private Double lat;
  private Double lng;
  private Double uncertaintyMeters;

  public static GeocodeRequest create(Double lat, Double lng) {
    return create(lat, lng, null);
  }

  /** True if both coordinates are present and in range. */
  public boolean isValid() {
    return lat != null && lng != null && lat >= -90d && lat <= 90d && lng >= -180d && lng <= 180d;
  }
}
