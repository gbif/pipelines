package org.gbif.pipelines.core.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
import lombok.Data;
import lombok.NoArgsConstructor;

/** The HBase table of vsearch hits read by the DNA taxonomy, written by VsearchHitsHBaseJob. */
@Data
@NoArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class VsearchHitsConfig implements Serializable {

  /** ZooKeeper quorum of the HBase cluster; the pipelines' zkConnectionString when empty. */
  private String zkConnectionString;

  /** Optional HBase znode, e.g. /hbase. */
  private String hbaseZnode;

  /** The table, e.g. prod_dna_vsearch_hits. */
  private String tableName;

  /** The salt modulus the table was written with (its region count). */
  private int saltModulus;
}
