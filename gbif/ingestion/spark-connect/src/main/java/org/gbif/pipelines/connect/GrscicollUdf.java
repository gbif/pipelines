package org.gbif.pipelines.connect;

import java.time.Instant;
import java.util.function.Function;
import org.apache.spark.sql.api.java.UDF1;
import org.gbif.pipelines.core.interpreters.core.GrscicollInterpreter;
import org.gbif.pipelines.core.parsers.grscicoll.GrscicollLookupRequest;
import org.gbif.pipelines.core.parsers.grscicoll.GrscicollLookupResponse;
import org.gbif.pipelines.io.avro.MetadataRecord;
import org.gbif.pipelines.io.avro.grscicoll.GrscicollRecord;

/** Matches the institution and collection of specimens: a JSON GrscicollRecord, without its ID. */
record GrscicollUdf(
    MetadataRecord metadata, Function<GrscicollLookupRequest, GrscicollLookupResponse> lookup)
    implements UDF1<String, String> {

  @Override
  public String call(String terms) throws Exception {
    GrscicollRecord record =
        GrscicollRecord.newBuilder().setCreated(Instant.now().toEpochMilli()).build();
    GrscicollInterpreter.grscicollInterpreter(lookup, metadata)
        .accept(Terms.toRecord(terms), record);
    record.setId(null);
    return Terms.MAPPER.writeValueAsString(record);
  }
}
