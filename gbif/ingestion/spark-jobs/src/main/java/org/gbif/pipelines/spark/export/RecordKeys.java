package org.gbif.pipelines.spark.export;

import java.io.Serializable;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/** The record and core ids of an occurrence, carried next to its HDFS record into the export. */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class RecordKeys implements Serializable {
  private static final long serialVersionUID = 1L;
  private String id;
  private String coreId;
}
