package org.gbif.pipelines.core.parsers.taxonomy;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import lombok.Builder;
import lombok.Data;

/** The verbatim name and classification to be matched to a checklist. */
@Data
@Builder(setterPrefix = "with")
public class NameUsageMatchRequest implements Serializable {

  private String checklistKey;
  private String taxonID;
  private String taxonConceptID;
  private String scientificNameID;
  private String scientificName;
  private String scientificNameAuthorship;
  private String taxonRank;
  private String verbatimTaxonRank;
  private String genericName;
  private String specificEpithet;
  private String infraspecificEpithet;
  private String kingdom;
  private String phylum;

  @JsonProperty("class")
  private String clazz;

  private String order;
  private String superfamily;
  private String family;
  private String subfamily;
  private String tribe;
  private String subtribe;
  private String genus;
}
