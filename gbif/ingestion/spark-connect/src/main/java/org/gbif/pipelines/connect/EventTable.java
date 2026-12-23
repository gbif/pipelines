package org.gbif.pipelines.connect;

import com.fasterxml.jackson.core.type.TypeReference;
import java.time.Instant;
import java.util.List;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Row;
import org.gbif.api.vocabulary.OccurrenceIssue;
import org.gbif.pipelines.core.converters.EventHdfsRecordConverter;
import org.gbif.pipelines.core.interpreters.core.IdentifierInterpreter;
import org.gbif.pipelines.core.utils.ModelUtils;
import org.gbif.pipelines.io.avro.EventCoreRecord;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.HumboldtRecord;
import org.gbif.pipelines.io.avro.IdentifierRecord;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;
import org.gbif.pipelines.io.avro.MultimediaRecord;
import org.gbif.pipelines.io.avro.Parent;
import org.gbif.pipelines.io.avro.TemporalRecord;
import org.gbif.pipelines.io.avro.event.EventHdfsRecord;

/** Converts the interpreted records of an event, as JSON, to a row of the event table. */
record EventTable(MetadataRecord metadata) implements MapFunction<Row, EventHdfsRecord> {

  @Override
  public EventHdfsRecord call(Row row) throws Exception {
    ExtendedRecord verbatim = FlatTable.read(row, "verbatim", ExtendedRecord.class);

    EventCoreRecord eventCore = FlatTable.read(row, "eventCore", EventCoreRecord.class);
    String lineage = row.getAs("lineage");
    if (lineage != null && !lineage.equals("[]")) {
      eventCore.setParentsLineage(
          Terms.MAPPER.readValue(lineage, new TypeReference<List<Parent>>() {}));
    }
    if (Boolean.TRUE.equals(row.<Boolean>getAs("hasCycle"))) {
      ModelUtils.addIssue(eventCore, OccurrenceIssue.PARENT_EVENT_INFINITE_LINEAGE);
    }

    IdentifierRecord identifier =
        IdentifierRecord.newBuilder()
            .setId(verbatim.getId())
            .setFirstLoaded(Instant.now().toEpochMilli())
            .build();
    IdentifierInterpreter.interpretInternalId(metadata.getDatasetKey())
        .accept(verbatim, identifier);

    return EventHdfsRecordConverter.builder()
        .metadataRecord(metadata)
        .extendedRecord(verbatim)
        .identifierRecord(identifier)
        .eventCoreRecord(eventCore)
        .temporalRecord(FlatTable.read(row, "temporal", TemporalRecord.class))
        .multimediaRecord(FlatTable.read(row, "multimedia", MultimediaRecord.class))
        .locationRecord(FlatTable.read(row, "location", LocationRecord.class))
        .humboldtRecord(FlatTable.read(row, "humboldt", HumboldtRecord.class))
        .build()
        .convert();
  }
}
