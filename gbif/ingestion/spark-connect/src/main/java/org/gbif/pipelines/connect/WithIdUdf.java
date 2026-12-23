package org.gbif.pipelines.connect;

import org.apache.spark.sql.api.java.UDF2;
import org.gbif.pipelines.io.avro.LocationRecord;

/** Sets the record's ID on a location that was interpreted once for many records. */
class WithIdUdf implements UDF2<String, String, String> {

  @Override
  public String call(String location, String id) throws Exception {
    LocationRecord record = LocationUdf.MAPPER.readValue(location, LocationRecord.class);
    record.setId(id);
    record.setCoreId(id); // as in the existing pipeline, which sets both to the occurrence ID
    return LocationUdf.MAPPER.writeValueAsString(record);
  }
}
