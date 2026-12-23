package org.gbif.pipelines.connect;

import com.fasterxml.jackson.core.type.TypeReference;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.spark.sql.api.java.UDF1;
import org.gbif.api.vocabulary.Extension;
import org.gbif.pipelines.core.interpreters.extension.HumboldtInterpreter;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchRequest;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchResponse;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.HumboldtRecord;

/** Interprets the Humboldt extension of an event, matching its names: a JSON HumboldtRecord. */
record HumboldtUdf(
    List<String> checklists,
    Vocabularies vocabularies,
    Function<NameUsageMatchRequest, NameUsageMatchResponse> matcher)
    implements UDF1<String, String> {

  @Override
  public String call(String rows) throws Exception {
    ExtendedRecord er =
        ExtendedRecord.newBuilder()
            .setId("shared")
            .setExtensions(
                Map.of(
                    Extension.HUMBOLDT.getRowType(),
                    Terms.MAPPER.readValue(
                        rows, new TypeReference<List<Map<String, String>>>() {})))
            .build();
    HumboldtRecord humboldt =
        HumboldtRecord.newBuilder()
            .setId(er.getId())
            .setCreated(Instant.now().toEpochMilli())
            .build();
    HumboldtInterpreter.builder()
        .matcher(matcher)
        .checklistKeys(checklists)
        .vocabularyService(vocabularies.get())
        .create()
        .interpret(er, humboldt);
    return Terms.MAPPER.writeValueAsString(humboldt);
  }
}
