package org.gbif.pipelines.spark.dna;

import java.io.Serializable;
import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * The occurrence given to the {@link DnaClassifier}: the fields the sequence classifier ws
 * received, with the valid sequences only.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class DnaOccurrence implements Serializable {

  private String gbifID;
  private Double decimalLatitude;
  private Double decimalLongitude;
  private List<NucleotideSequence> nucleotideSequence;

  @Data
  @NoArgsConstructor
  @AllArgsConstructor
  public static class NucleotideSequence implements Serializable {

    /** The MD5 of the cleaned sequence, also the key of its vsearch hits. */
    private String nucleotideSequenceID;

    private String sequence;
    private Boolean invalid;
  }
}
