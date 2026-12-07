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

  boolean enabled = false;

  /**
   * Optional base path of the output, in any Hadoop file system, e.g. {@code
   * hdfs://ha-nn/phylogeny}. If not set, the interpretation's outputPath, so the trees are in a
   * {@code phylogenetics} folder of the attempt, next to simple_occurrence. One CSV per tree and a
   * metadata.json per tree file, read by the registry to serve them.
   */
  String outputPath;
}
