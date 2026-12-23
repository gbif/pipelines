package org.gbif.pipelines.core.parsers.grscicoll;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
import java.util.List;
import java.util.UUID;
import lombok.Data;

/** The institution and collection that were matched. */
@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class GrscicollLookupResponse implements Serializable {

  private Match institutionMatch;
  private Match collectionMatch;

  @Data
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class Match implements Serializable {
    private MatchType matchType;
    private Status status;
    private List<Reason> reasons;
    private EntityMatched entityMatched;
  }

  @Data
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class EntityMatched implements Serializable {
    private UUID key;
  }

  public enum MatchType {
    EXACT,
    FUZZY,
    EXPLICIT_MAPPING,
    NONE
  }

  public enum Status {
    ACCEPTED,
    AMBIGUOUS,
    AMBIGUOUS_EXPLICIT_MAPPINGS,
    AMBIGUOUS_OWNER,
    AMBIGUOUS_INSTITUTION_MISMATCH,
    DOUBTFUL
  }

  public enum Reason {
    CODE_MATCH,
    IDENTIFIER_MATCH,
    ALTERNATIVE_CODE_MATCH,
    NAME_MATCH,
    KEY_MATCH,
    DIFFERENT_OWNER,
    BELONGS_TO_INSTITUTION_MATCHED,
    INST_COLL_MISMATCH,
    COUNTRY_MATCH
  }
}
