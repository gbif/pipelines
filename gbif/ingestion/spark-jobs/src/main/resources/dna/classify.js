/*
 * DNA classification of an occurrence from the vsearch hits of its sequences, run with GraalJS by
 * JsScriptDnaClassifier.
 *
 * Dummy version, to be replaced by the real classification: it returns the taxonomy of the hit
 * with the highest identity among all the sequences of the occurrence. Ties go to the lowest
 * hitRank, then to the first one found. Hits without any taxonomy are skipped. The names are
 * returned as the hits have them.
 *
 * occurrence: {gbifID, decimalLatitude, decimalLongitude,
 *              nucleotideSequence: [{nucleotideSequenceID, sequence, invalid}]}
 * context: not used yet
 * vsearchHits: [{nucleotideSequenceID, hitCount, udbVersion, vsearchVersion, runTs, hits: [...]}],
 *              the SequenceHits of gbif-dna-lookup
 * returns: {gbifID, classification}, the classification is null when no hit has a taxonomy. The
 *          fields the hit doesn't have are left out of the classification, which reads them as null
 */

const RANKS = ['kingdom', 'phylum', 'class', 'order', 'family', 'genus', 'species'];

// the taxonomy fields of a hit copied to the classification
const TAXONOMY = ['scientificName', 'taxonRank', ...RANKS];

function hasTaxonomy(hit) {
  return hit.scientificName != null || RANKS.some((rank) => hit[rank] != null);
}

function isBetter(hit, best) {
  if (best === null || hit.identity > best.identity) {
    return true;
  }
  return hit.identity === best.identity && (hit.hitRank ?? Infinity) < (best.hitRank ?? Infinity);
}

function classify(occurrence, context, vsearchHits) {
  let best = null;
  for (const sequenceHits of vsearchHits ?? []) {
    for (const hit of sequenceHits?.hits ?? []) {
      if (typeof hit.identity === 'number' && hasTaxonomy(hit) && isBetter(hit, best)) {
        best = hit;
      }
    }
  }

  const classification =
    best === null
      ? null
      : {
          ...Object.fromEntries(TAXONOMY.map((field) => [field, best[field]])),
          remarks: `Best vsearch hit ${best.ID} with ${best.identity}% identity`,
        };

  return { gbifID: occurrence?.gbifID ?? null, classification };
}
