package org.gbif.pipelines.core.pojo;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serial;
import java.io.Serializable;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * The DNA-assisted classification of an occurrence, from its nucleotide sequences, matched by
 * {@link org.gbif.pipelines.core.interpreters.core.DnaTaxonomyInterpreter} against the checklists.
 * It doesn't depend on how the classification is obtained.
 */
@Data
@Builder
@JsonIgnoreProperties(ignoreUnknown = true)
@NoArgsConstructor
@AllArgsConstructor
public class DnaClassification implements Serializable {

  @Serial private static final long serialVersionUID = 5172389614370212356L;

  private String scientificName;
  private String taxonRank;
  private String kingdom;
  private String phylum;

  @JsonProperty("class")
  private String clazz;

  private String order;
  private String family;
  private String genus;
  private String species;

  /** How the classification was obtained, e.g. how many sequences matched. */
  private String remarks;
}
