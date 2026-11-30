package org.gbif.pipelines.core.phylogeny;

import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_FILE_NAME;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_NAME;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_TIP_LABEL;

import java.io.Serial;
import java.io.Serializable;
import java.util.List;
import java.util.Map;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.gbif.api.vocabulary.Extension;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.IdentifierRecord;
import org.gbif.pipelines.io.avro.MultiTaxonRecord;

/**
 * An occurrence referencing a node (tip or internal node) of a phylogenetic tree through the
 * Phylogenetic Material Citation extension, with the taxonomy of the occurrence that goes into the
 * tree output.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OccurrencePhylogenetic implements Serializable {

  @Serial private static final long serialVersionUID = 6230478171045623367L;

  /** gbifID of the occurrence */
  private String gbifId;

  // What the occurrence's Phylogenetic Material Citation row says, it may not exist in the trees

  /** e.g. global_tree.nex */
  private String fileName;

  /** e.g. tree_a, null means any tree of the file */
  private String treeName;

  /** Label of the node, e.g. Puma_concolor */
  private String tipId;

  /** The occurrence's match against the default checklist */
  private PhylogenyTaxonomy taxonomy;

  /**
   * The tree node an occurrence references, with the occurrence's gbifID and taxonomy, or null if
   * it has no Phylogenetic Material Citation row with a tip id. Only one row per occurrence is
   * expected, the first one is used.
   */
  public static OccurrencePhylogenetic from(
      ExtendedRecord verbatim, IdentifierRecord identifier, MultiTaxonRecord taxon) {
    Map<String, String> row = firstRow(verbatim);
    String tipId = row == null ? null : trimToNull(row.get(PHYLOGENETIC_TREE_TIP_LABEL));
    if (tipId == null) {
      return null;
    }
    return OccurrencePhylogenetic.builder()
        .gbifId(identifier != null ? identifier.getInternalId() : null)
        .fileName(trimToNull(row.get(PHYLOGENETIC_TREE_FILE_NAME)))
        .treeName(trimToNull(row.get(PHYLOGENETIC_TREE_NAME)))
        .tipId(tipId)
        .taxonomy(PhylogenyTaxonomy.of(taxon))
        .build();
  }

  private static Map<String, String> firstRow(ExtendedRecord verbatim) {
    if (verbatim == null || verbatim.getExtensions() == null) {
      return null;
    }
    List<Map<String, String>> rows =
        verbatim.getExtensions().get(Extension.PHYLOGENETIC_MATERIAL_CITATION.getRowType());
    return rows == null || rows.isEmpty() ? null : rows.get(0);
  }

  private static String trimToNull(String s) {
    if (s == null) {
      return null;
    }
    String t = s.trim();
    return t.isEmpty() ? null : t;
  }
}
