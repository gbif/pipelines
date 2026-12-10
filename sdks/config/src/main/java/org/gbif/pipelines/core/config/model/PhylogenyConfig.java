package org.gbif.pipelines.core.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
import lombok.Data;
import lombok.NoArgsConstructor;

/** Linking the tips of the phylogenetic trees published with a dataset to its occurrences. */
@Data
@NoArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class PhylogenyConfig implements Serializable {

  /**
   * Whether occurrence interpretation builds the dataset's phylogenetic trees. They are written to
   * a {@code phylogenetics} folder of the attempt, under the interpretation's outputPath.
   */
  boolean enabled = false;
}
