package org.gbif.pipelines.core.parsers.grscicoll;

import java.io.Serializable;
import lombok.Builder;
import lombok.Data;

/** The verbatim institution and collection to be matched to GRSciColl. */
@Data
@Builder(setterPrefix = "with")
public class GrscicollLookupRequest implements Serializable {

  private String institutionCode;
  private String ownerInstitutionCode;
  private String institutionId;
  private String collectionCode;
  private String collectionId;
  private String datasetKey;
  private String country;
}
