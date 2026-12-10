package org.gbif.pipelines.core.phylogeny;

import java.io.Serial;
import java.io.Serializable;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.gbif.pipelines.core.converters.OccurrenceJsonConverter;
import org.gbif.pipelines.io.avro.MultiTaxonRecord;
import org.gbif.pipelines.io.avro.TaxonRecord;

/**
 * The taxonomy columns of a node in the tree CSVs, from a match against the default checklist: the
 * one of the occurrence referencing the node, or the one of the node label when no occurrence
 * references it.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class PhylogenyTaxonomy implements Serializable {

  @Serial private static final long serialVersionUID = -4021395827312456821L;

  /** Null if there is no match */
  private String scientificName;

  /** Null if there is no match */
  private String taxonKey;

  /** Taxon match issues separated by '|', e.g. TAXON_MATCH_NONE. Null if there are none. */
  private String matchIssues;

  /** The columns of the default checklist's record, all null if there is none. */
  public static PhylogenyTaxonomy of(MultiTaxonRecord taxon) {
    if (taxon == null || taxon.getTaxonRecords() == null) {
      return new PhylogenyTaxonomy();
    }
    return of(
        taxon.getTaxonRecords().stream()
            .filter(tr -> OccurrenceJsonConverter.DEFAULT_TAXONOMY_KEY.equals(tr.getDatasetKey()))
            .findFirst()
            .orElse(null));
  }

  /** The columns of a taxon record, all null if the record is null. */
  public static PhylogenyTaxonomy of(TaxonRecord taxonRecord) {
    PhylogenyTaxonomy taxonomy = new PhylogenyTaxonomy();
    if (taxonRecord == null) {
      return taxonomy;
    }
    if (taxonRecord.getUsage() != null) {
      taxonomy.setScientificName(taxonRecord.getUsage().getName());
      taxonomy.setTaxonKey(taxonRecord.getUsage().getKey());
    }
    if (taxonRecord.getIssues() != null
        && taxonRecord.getIssues().getIssueList() != null
        && !taxonRecord.getIssues().getIssueList().isEmpty()) {
      taxonomy.setMatchIssues(String.join("|", taxonRecord.getIssues().getIssueList()));
    }
    return taxonomy;
  }
}
