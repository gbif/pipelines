package org.gbif.pipelines.connect;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.apache.spark.sql.api.java.UDF2;
import org.gbif.pipelines.core.interpreters.core.MultiTaxonomyInterpreter;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchRequest;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchResponse;
import org.gbif.pipelines.io.avro.MultiTaxonRecord;

/** Matches identification terms to each checklist: a JSON MultiTaxonRecord. */
record TaxonomyUdf(
    List<String> checklists, Function<NameUsageMatchRequest, NameUsageMatchResponse> matcher)
    implements UDF2<String, String, String> {

  @Override
  public String call(String terms, String countryChecklist) throws Exception {
    List<String> keys = new ArrayList<>(checklists);
    if (countryChecklist != null) {
      keys.add(countryChecklist);
    }
    MultiTaxonRecord taxon =
        MultiTaxonRecord.newBuilder().setCreated(Instant.now().toEpochMilli()).build();
    MultiTaxonomyInterpreter.interpretMultiTaxonomy(matcher, null, keys, null)
        .accept(Terms.toRecord(terms), taxon);
    return Terms.MAPPER.writeValueAsString(taxon);
  }
}
