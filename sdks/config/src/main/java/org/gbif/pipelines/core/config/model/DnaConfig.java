package org.gbif.pipelines.core.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class DnaConfig implements Serializable {

  // occurrences whose vsearch hits are read with one lookup. Named after the former sequence
  // classifier ws, so the existing configs keep working
  int batchSizeSequenceClassifier = 1_000;
  // the HBase table with the vsearch hits of the sequences
  VsearchHitsConfig vsearchHits;
  boolean enableDnaTaxonInterpretation = false;
  // checklists to match the DNA-assisted classifications against, the default taxonomy when empty
  List<String> checklistKeys = new ArrayList<>();
  float nucleotideSequenceHighNFractionThreshold = 0.05f;
  float nucleotideSequenceHighAmbiguityThreshold = 0.05f;
}
