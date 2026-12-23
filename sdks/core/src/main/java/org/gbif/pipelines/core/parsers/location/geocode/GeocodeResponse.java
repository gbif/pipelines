package org.gbif.pipelines.core.parsers.location.geocode;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/** The features found at, or near, a coordinate. */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class GeocodeResponse implements Serializable {

  private List<Location> locations;

  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class Location implements Serializable {
    private String id;
    private String type;
    private String source;

    @JsonProperty("title")
    private String name;

    private String isoCountryCode2Digit;
    private Double distance;
    private Double distanceMeters;
  }
}
