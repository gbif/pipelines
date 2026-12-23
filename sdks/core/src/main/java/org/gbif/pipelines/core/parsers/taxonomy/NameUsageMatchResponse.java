package org.gbif.pipelines.core.parsers.taxonomy;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/** The parts of a name matching response that are used in interpretation. */
@Data
@Builder(setterPrefix = "with")
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class NameUsageMatchResponse implements Serializable {

  private boolean synonym;
  private Usage usage;
  private Usage acceptedUsage;
  @Builder.Default private List<RankedName> classification = new ArrayList<>();
  @Builder.Default private Diagnostics diagnostics = new Diagnostics();
  private List<Status> additionalStatus;
  private List<String> environments;

  public enum MatchType {
    EXACT,
    VARIANT,
    CANONICAL,
    AMBIGUOUS,
    NONE,
    UNSUPPORTED,
    HIGHERRANK
  }

  @Data
  @Builder(setterPrefix = "with")
  @NoArgsConstructor
  @AllArgsConstructor
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class Usage implements Serializable {
    private String key;
    private String name;
    private String authorship;
    private String rank;
    private String code;
    private String status;
    private String genericName;
    private String infragenericEpithet;
    private String specificEpithet;
    private String infraspecificEpithet;
    private String formattedName;
  }

  @Data
  @Builder(setterPrefix = "with")
  @NoArgsConstructor
  @AllArgsConstructor
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class RankedName implements Serializable {
    private String key;
    private String name;
    private String rank;
  }

  @Data
  @Builder(setterPrefix = "with")
  @NoArgsConstructor
  @AllArgsConstructor
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class Diagnostics implements Serializable {
    private MatchType matchType;
    @Builder.Default private List<String> issues = new ArrayList<>();
    private Integer confidence;
    private String note;
  }

  @Data
  @Builder(setterPrefix = "with")
  @NoArgsConstructor
  @AllArgsConstructor
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class Status implements Serializable {
    private String datasetKey;
    private String statusCode;
  }
}
