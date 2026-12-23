package org.gbif.pipelines.core.interpreters.core;

import static org.gbif.api.vocabulary.OccurrenceIssue.COUNTRY_INVALID;
import static org.gbif.pipelines.core.interpreters.core.TaxonomyInterpreter.createNameUsageMatchRequest;
import static org.gbif.pipelines.core.interpreters.core.TaxonomyInterpreter.createTaxonRecord;
import static org.gbif.pipelines.core.parsers.location.parser.LocationParser.parseCountry;
import static org.gbif.pipelines.core.utils.ModelUtils.*;

import java.util.*;
import java.util.function.BiConsumer;
import java.util.function.Function;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.gbif.api.vocabulary.Country;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.pipelines.core.parsers.VocabularyParser;
import org.gbif.pipelines.core.parsers.common.ParsedField;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeRequest;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse;
import org.gbif.pipelines.core.parsers.location.parser.LocationParser;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchRequest;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchResponse;
import org.gbif.pipelines.core.utils.ModelUtils;
import org.gbif.pipelines.io.avro.*;

/**
 * Interpreter for taxonomic fields present in an {@link ExtendedRecord} avro file. These fields
 * should be based on the Darwin Core specification (http://rs.tdwg.org/dwc/terms/).
 *
 * <p>The interpretation uses the name matcher to match the taxonomic fields to an existing species.
 *
 * <p>The interpretation will match against each of the configured taxonomies.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class MultiTaxonomyInterpreter {

  /**
   * Interprets a utils from the taxonomic fields specified in the {@link ExtendedRecord} received.
   */
  public static BiConsumer<ExtendedRecord, MultiTaxonRecord> interpretMultiTaxonomy(
      Function<NameUsageMatchRequest, NameUsageMatchResponse> matcher,
      Function<GeocodeRequest, GeocodeResponse> geocoder,
      List<String> checklistKeys,
      Map<String, String> countryChecklistKeyMap) {
    return (er, mtr) -> {
      if (matcher == null) {
        return;
      }

      ModelUtils.checkNullOrEmpty(er);
      final List<TaxonRecord> trs = new ArrayList<>();

      List<String> keys = new ArrayList<>(checklistKeys);
      countryChecklistKey(er, geocoder, countryChecklistKeyMap).ifPresent(keys::add);

      for (String checklistKey : keys) {
        final NameUsageMatchRequest nameUsageMatchRequest =
            createNameUsageMatchRequest(er, checklistKey);
        TaxonRecord taxonRecord =
            TaxonRecord.newBuilder().setId(er.getId()).setDatasetKey(checklistKey).build();
        createTaxonRecord(nameUsageMatchRequest, matcher, checklistKey, taxonRecord);
        trs.add(taxonRecord);
      }

      mtr.setId(er.getId());
      mtr.setTaxonRecords(trs);
      setCoreId(er, mtr);
      setParentEventId(er, mtr);
    };
  }

  /** The checklist to use in addition to the others for the country of the record, if any. */
  public static Optional<String> countryChecklistKey(
      ExtendedRecord er,
      Function<GeocodeRequest, GeocodeResponse> geocoder,
      Map<String, String> countryChecklistKeyMap) {
    if (countryChecklistKeyMap == null || countryChecklistKeyMap.isEmpty() || geocoder == null) {
      return Optional.empty();
    }

    // Only geocode if the record has no valid country or country code
    return parsedCountry(er, VocabularyParser.countryParser())
        .or(() -> parsedCountry(er, VocabularyParser.countryCodeParser()))
        .or(() -> Optional.ofNullable(LocationParser.parse(er, geocoder).getResult().getCountry()))
        .map(country -> countryChecklistKeyMap.get(country.getIso2LetterCode()));
  }

  private static Optional<Country> parsedCountry(
      ExtendedRecord er, VocabularyParser<Country> parser) {
    ParsedField<Country> parsed = parseCountry(er, parser, COUNTRY_INVALID.name());
    return parsed.isSuccessful() ? Optional.ofNullable(parsed.getResult()) : Optional.empty();
  }

  /** Sets the coreId field. */
  public static void setCoreId(ExtendedRecord er, MultiTaxonRecord mtr) {
    Optional.ofNullable(er.getCoreId()).ifPresent(mtr::setCoreId);
  }

  /** Sets the parentEventId field. */
  public static void setParentEventId(ExtendedRecord er, MultiTaxonRecord mtr) {
    extractOptValue(er, DwcTerm.parentEventID).ifPresent(mtr::setParentId);
  }
}
