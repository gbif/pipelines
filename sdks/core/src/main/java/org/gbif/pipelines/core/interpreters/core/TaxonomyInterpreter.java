package org.gbif.pipelines.core.interpreters.core;

import static org.gbif.api.vocabulary.OccurrenceIssue.TAXON_MATCH_FUZZY;
import static org.gbif.api.vocabulary.OccurrenceIssue.TAXON_MATCH_HIGHERRANK;
import static org.gbif.api.vocabulary.OccurrenceIssue.TAXON_MATCH_NONE;
import static org.gbif.pipelines.core.utils.ModelUtils.*;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.gbif.api.model.Constants;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchRequest;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchResponse;
import org.gbif.pipelines.core.parsers.taxonomy.TaxonRecordConverter;
import org.gbif.pipelines.core.utils.IdentificationUtils;
import org.gbif.pipelines.core.utils.ModelUtils;
import org.gbif.pipelines.io.avro.*;

/**
 * Interpreter for taxonomic fields present in an {@link ExtendedRecord} avro file. These fields
 * should be based in the Darwin Core specification (http://rs.tdwg.org/dwc/terms/).
 *
 * <p>The interpretation uses the name matcher to match the taxonomic fields to an existing species.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class TaxonomyInterpreter {

  public static final String KINGDOM_RANK = "KINGDOM";
  public static final String INCERTAE_SEDIS_NAME = "incertae sedis";
  public static final String INCERTAE_SEDIS_KEY = "0";

  public static final RankedNameWithAuthorship INCERTAE_SEDIS_WITH_AUTHORSHIP =
      RankedNameWithAuthorship.newBuilder()
          .setRank(KINGDOM_RANK)
          .setName(INCERTAE_SEDIS_NAME)
          .setKey(INCERTAE_SEDIS_KEY)
          .build();

  public static final RankedName INCERTAE_SEDIS =
      RankedName.newBuilder()
          .setRank(KINGDOM_RANK)
          .setName(INCERTAE_SEDIS_NAME)
          .setKey(INCERTAE_SEDIS_KEY)
          .build();

  /**
   * Interprets a utils from the taxonomic fields specified in the {@link ExtendedRecord} received.
   */
  public static BiConsumer<ExtendedRecord, TaxonRecord> taxonomyInterpreter(
      Function<NameUsageMatchRequest, NameUsageMatchResponse> matcher, String checklistKey) {
    return (er, tr) -> {
      if (matcher == null) {
        return;
      }

      ModelUtils.checkNullOrEmpty(er);
      NameUsageMatchRequest nameUsageMatchRequest = createNameUsageMatchRequest(er, checklistKey);
      createTaxonRecord(nameUsageMatchRequest, matcher, checklistKey, tr);
      tr.setId(er.getId());
    };
  }

  protected static NameUsageMatchRequest createNameUsageMatchRequest(
      ExtendedRecord er, String checklistKey) {
    Map<String, String> termsSource = IdentificationUtils.getIdentificationFieldTermsSource(er);
    // https://github.com/gbif/portal-feedback/issues/4231
    String scientificName =
        extractNullAwareOptValue(termsSource, DwcTerm.scientificName)
            .orElse(extractValue(termsSource, DwcTerm.verbatimIdentification));
    return NameUsageMatchRequest.builder()
        .withChecklistKey(checklistKey)
        .withKingdom(extractValue(termsSource, DwcTerm.kingdom))
        .withPhylum(extractValue(termsSource, DwcTerm.phylum))
        .withClazz(extractValue(termsSource, DwcTerm.class_))
        .withOrder(extractValue(termsSource, DwcTerm.order))
        .withSuperfamily(extractValue(termsSource, DwcTerm.superfamily))
        .withFamily(extractValue(termsSource, DwcTerm.family))
        .withSubfamily(extractValue(termsSource, DwcTerm.subfamily))
        .withTribe(extractValue(termsSource, DwcTerm.tribe))
        .withSubtribe(extractValue(termsSource, DwcTerm.subtribe))
        .withGenus(extractValue(termsSource, DwcTerm.genus))
        .withScientificName(scientificName)
        .withScientificNameAuthorship(extractValue(termsSource, DwcTerm.scientificNameAuthorship))
        .withGenericName(extractValue(termsSource, DwcTerm.genericName))
        .withSpecificEpithet(extractValue(termsSource, DwcTerm.specificEpithet))
        .withInfraspecificEpithet(extractValue(termsSource, DwcTerm.infraspecificEpithet))
        .withScientificNameAuthorship(extractValue(termsSource, DwcTerm.scientificNameAuthorship))
        .withTaxonRank(extractValue(termsSource, DwcTerm.taxonRank))
        .withVerbatimTaxonRank(extractValue(termsSource, DwcTerm.verbatimTaxonRank))
        .withScientificNameID(extractValue(termsSource, DwcTerm.scientificNameID))
        .withTaxonID(extractValue(termsSource, DwcTerm.taxonID))
        .withTaxonConceptID(extractValue(termsSource, DwcTerm.taxonConceptID))
        .build();
  }

  protected static void createTaxonRecord(
      NameUsageMatchRequest nameUsageMatchRequest,
      Function<NameUsageMatchRequest, NameUsageMatchResponse> matcher,
      String checklistKey,
      TaxonRecord tr) {
    matchTaxon(
        nameUsageMatchRequest,
        matcher,
        tr,
        r -> {
          if (Constants.NUB_DATASET_KEY.toString().equals(checklistKey)) {
            tr.setUsage(INCERTAE_SEDIS_WITH_AUTHORSHIP);
            tr.setClassification(Collections.singletonList(INCERTAE_SEDIS));
          } else {
            tr.setUsage(null);
            tr.setClassification(Collections.emptyList());
          }
        },
        r -> {
          TaxonRecordConverter.convert(r, tr);
        });
  }

  public static void matchTaxon(
      NameUsageMatchRequest nameUsageMatchRequest,
      Function<NameUsageMatchRequest, NameUsageMatchResponse> matcher,
      Issues issuesModel,
      Consumer<NameUsageMatchResponse> noMatchConsumer,
      Consumer<NameUsageMatchResponse> matchConsumer) {

    NameUsageMatchResponse usageMatch = matcher.apply(nameUsageMatchRequest);

    if (usageMatch == null
        || isEmpty(usageMatch)
        || checkFuzzy(usageMatch, nameUsageMatchRequest)) {
      // "NO_MATCHING_RESULTS". This
      // happens when we get an empty response from the WS
      addIssue(issuesModel, TAXON_MATCH_NONE);
      noMatchConsumer.accept(usageMatch);
    } else {

      NameUsageMatchResponse.MatchType matchType = usageMatch.getDiagnostics().getMatchType();

      // copy any issues asserted by the lookup itself
      if (usageMatch.getDiagnostics().getIssues() != null) {
        addIssueSet(
            issuesModel,
            usageMatch.getDiagnostics().getIssues().stream()
                .map(org.gbif.api.vocabulary.OccurrenceIssue::valueOf)
                .collect(Collectors.toSet()));
      }

      if (NameUsageMatchResponse.MatchType.NONE == matchType) {
        addIssue(issuesModel, TAXON_MATCH_NONE);
      } else if (NameUsageMatchResponse.MatchType.VARIANT == matchType) {
        addIssue(issuesModel, TAXON_MATCH_FUZZY);
      } else if (NameUsageMatchResponse.MatchType.HIGHERRANK == matchType) {
        addIssue(issuesModel, TAXON_MATCH_HIGHERRANK);
      }

      matchConsumer.accept(usageMatch);
    }
  }

  /** Sets the coreId field. */
  public static void setCoreId(ExtendedRecord er, TaxonRecord tr) {
    Optional.ofNullable(er.getCoreId()).ifPresent(tr::setCoreId);
  }

  /**
   * To be able to return NONE, if response is FUZZY and higher taxa is null or empty Fix for
   * https://github.com/gbif/pipelines/issues/254
   */
  @VisibleForTesting
  protected static boolean checkFuzzy(
      NameUsageMatchResponse usageMatch, NameUsageMatchRequest identification) {
    boolean isFuzzy =
        NameUsageMatchResponse.MatchType.VARIANT == usageMatch.getDiagnostics().getMatchType();
    boolean isEmptyTaxa =
        Strings.isNullOrEmpty(identification.getKingdom())
            && Strings.isNullOrEmpty(identification.getPhylum())
            && Strings.isNullOrEmpty(identification.getClazz())
            && Strings.isNullOrEmpty(identification.getOrder())
            && Strings.isNullOrEmpty(identification.getFamily());
    return isFuzzy && isEmptyTaxa;
  }

  private static boolean isEmpty(NameUsageMatchResponse response) {
    return response == null
        || response.getUsage() == null
        || (response.getClassification() == null || response.getClassification().isEmpty())
        || response.getDiagnostics() == null;
  }
}
