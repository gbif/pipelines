package org.gbif.pipelines.connect;

import java.util.Map;
import java.util.function.Function;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.api.java.UDF2;
import org.gbif.pipelines.core.interpreters.core.LocationInterpreter;
import org.gbif.pipelines.core.interpreters.core.MultiTaxonomyInterpreter;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeRequest;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;

/**
 * Interprets location terms, given their {@link Geocodes} if any: a JSON LocationRecord, and the
 * key of the checklist that names in that country are also matched to, if there is one.
 */
record LocationUdf(
    MetadataRecord metadata,
    Map<String, String> countryChecklists,
    Function<GeocodeRequest, GeocodeResponse> geocoder)
    implements UDF2<String, String, Row> {

  static final String RESULT = "location STRING, countryChecklist STRING";

  @Override
  public Row call(String terms, String geocodesJson) throws Exception {
    ExtendedRecord er = Terms.toRecord(terms);
    Geocodes geocodes = new Geocodes(geocodesJson, geocoder);
    LocationRecord location = LocationInterpreter.interpret(er, metadata, geocodes);
    return RowFactory.create(
        Terms.MAPPER.writeValueAsString(location),
        MultiTaxonomyInterpreter.countryChecklistKey(er, geocodes, countryChecklists).orElse(null));
  }
}
