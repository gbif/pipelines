package org.gbif.pipelines.spark.export;

import java.io.Serializable;
import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.gbif.pipelines.io.avro.json.EventDate;
import org.gbif.pipelines.io.avro.json.EventInheritedRecord;
import org.gbif.pipelines.io.avro.json.LocationInheritedRecord;
import org.gbif.pipelines.io.avro.json.TemporalInheritedRecord;

/**
 * What the event export takes from an event besides its HDFS record: its id, lineage, the values
 * inherited from its parents and what is derived from its children.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class EventExtras implements Serializable {
  private static final long serialVersionUID = 1L;
  private String id;
  private List<String> lineage;
  private LocationInheritedRecord locationInherited;
  private TemporalInheritedRecord temporalInherited;
  private EventInheritedRecord eventInherited;
  private String wktConvexHull;
  private EventDate temporalCoverage;
}
