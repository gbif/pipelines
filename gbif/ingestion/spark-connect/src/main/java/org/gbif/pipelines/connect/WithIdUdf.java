package org.gbif.pipelines.connect;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.spark.sql.api.java.UDF3;

/** Sets the IDs of a record on an interpretation that is shared by many records. */
class WithIdUdf implements UDF3<String, String, String, String> {

  @Override
  public String call(String json, String id, String parentId) throws Exception {
    ObjectNode record = (ObjectNode) Terms.MAPPER.readTree(json);
    record.put("id", id);
    record.put("coreId", id); // as in the existing pipeline, which sets both to the occurrence ID
    if (parentId != null) {
      record.put("parentId", parentId);
    }
    for (JsonNode taxon : record.path("taxonRecords")) {
      ((ObjectNode) taxon).put("id", id);
    }
    return record.toString();
  }
}
