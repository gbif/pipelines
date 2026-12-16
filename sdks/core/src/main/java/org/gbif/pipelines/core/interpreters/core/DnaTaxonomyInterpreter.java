package org.gbif.pipelines.core.interpreters.core;

import static org.apache.commons.lang3.StringUtils.*;
import static org.gbif.api.vocabulary.OccurrenceIssue.TAXON_MATCH_NONE;
import static org.gbif.pipelines.core.utils.ModelUtils.addIssue;

import java.util.function.BiConsumer;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.gbif.kvs.KeyValueStore;
import org.gbif.kvs.species.NameUsageMatchRequest;
import org.gbif.pipelines.core.pojo.DnaClassification;
import org.gbif.pipelines.io.avro.TaxonRecord;
import org.gbif.rest.client.species.NameUsageMatchResponse;

/**
 * Counterpart of {@link TaxonomyInterpreter} for DNA assisted classification: the name usage match
 * request is built from the {@link DnaClassification} instead of from an ExtendedRecord. Lives in
 * the same package to reuse the protected {@link TaxonomyInterpreter#createTaxonRecord}, so the
 * matching, no-match handling and issues are exactly the same.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class DnaTaxonomyInterpreter {

  /**
   * Interprets the taxonomy of a {@link DnaClassification} into the {@link TaxonRecord}. The
   * classification can be null when the occurrence has none. The id of the record is set by the
   * caller, as the classification doesn't have it.
   */
  public static BiConsumer<DnaClassification, TaxonRecord> dnaTaxonomyInterpreter(
      KeyValueStore<NameUsageMatchRequest, NameUsageMatchResponse> kvStore, String checklistKey) {
    return (classification, tr) -> {
      // set before the kvStore check, so the record is still indexed with the checklist it was
      // interpreted against (dnaChecklistKey)
      tr.setDatasetKey(checklistKey);

      if (kvStore == null) {
        return;
      }

      NameUsageMatchRequest request = createNameUsageMatchRequest(classification, checklistKey);

      // No classification or an empty one: nothing to look up,
      // represented like a name matching without a match
      if (request == null) {
        addIssue(tr, TAXON_MATCH_NONE);
        TaxonomyInterpreter.setNoMatch(checklistKey, tr);
        return;
      }

      TaxonomyInterpreter.createTaxonRecord(request, kvStore, checklistKey, tr);
    };
  }

  /** Returns null if the classification has nothing to match on. */
  static NameUsageMatchRequest createNameUsageMatchRequest(
      DnaClassification c, String checklistKey) {
    if (c == null) {
      return null;
    }

    String scientificName = trimToNull(c.getScientificName());
    String kingdom = trimToNull(c.getKingdom());
    String phylum = trimToNull(c.getPhylum());
    String clazz = trimToNull(c.getClazz());
    String order = trimToNull(c.getOrder());
    String family = trimToNull(c.getFamily());
    String genus = trimToNull(c.getGenus());
    String species = trimToNull(c.getSpecies());

    if (scientificName == null
        && kingdom == null
        && phylum == null
        && clazz == null
        && order == null
        && family == null
        && genus == null
        && species == null) {
      return null;
    }

    return NameUsageMatchRequest.builder()
        .withChecklistKey(checklistKey)
        .withScientificName(scientificName)
        .withTaxonRank(trimToNull(c.getTaxonRank()))
        .withKingdom(kingdom)
        .withPhylum(phylum)
        .withClazz(clazz)
        .withOrder(order)
        .withFamily(family)
        .withGenus(genus)
        .withSpecies(species)
        .build();
  }
}
