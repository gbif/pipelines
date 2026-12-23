package org.gbif.pipelines.connect;

import java.util.Map;
import java.util.function.Function;
import org.apache.spark.sql.api.java.UDF1;
import org.gbif.pipelines.core.interpreters.core.LocationInterpreter;
import org.gbif.pipelines.core.interpreters.core.MultiTaxonomyInterpreter;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeRequest;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;

/** Looks up the {@link Geocodes} for coordinates and a country, by interpreting only those. */
record GeocodeUdf(
    MetadataRecord metadata,
    Map<String, String> countryChecklists,
    Function<GeocodeRequest, GeocodeResponse> geocoder)
    implements UDF1<String, String> {

  @Override
  public String call(String terms) throws Exception {
    ExtendedRecord er = Terms.toRecord(terms);
    Geocodes geocodes = new Geocodes(null, geocoder);
    LocationInterpreter.interpret(er, metadata, geocodes);
    MultiTaxonomyInterpreter.countryChecklistKey(er, geocodes, countryChecklists);
    return geocodes.toJson();
  }
}
