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
   * Base path of the output in the local file system, e.g. an NFS mount, not HDFS. One CSV per tree
   * and a metadata.json per tree file.
   */
  String outputPath;
}
