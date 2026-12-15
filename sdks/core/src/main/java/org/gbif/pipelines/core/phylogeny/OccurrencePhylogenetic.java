package org.gbif.pipelines.core.phylogeny;

import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_FILE_NAME;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_NAME;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_TIP_ID;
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
   * The tree nodes an occurrence references, one per Phylogenetic Material Citation row with a tip
   * id, each with the occurrence's gbifID and taxonomy. E.g. a specimen in two tree files has two
   * rows. Empty if it has none.
   */
  public static List<OccurrencePhylogenetic> from(
      ExtendedRecord verbatim, String gbifId, MultiTaxonRecord taxon) {
    PhylogenyTaxonomy taxonomy = PhylogenyTaxonomy.of(taxon);
    return rows(verbatim).stream()
        .filter(row -> tipId(row) != null)
        .map(
            row ->
                OccurrencePhylogenetic.builder()
                    .gbifId(gbifId)
                    .fileName(trimToNull(row.get(PHYLOGENETIC_TREE_FILE_NAME)))
                    .treeName(trimToNull(row.get(PHYLOGENETIC_TREE_NAME)))
                    .tipId(tipId(row))
                    .taxonomy(taxonomy)
                    .build())
        .toList();
  }

  /**
   * phylogeneticTreeTipID or, if the row has none, phylogeneticTreeTipLabel: deprecated, from a
   * draft of the extension, but some datasets still use it, see {@link
   * PhylogeneticMaterialCitationTerms#PHYLOGENETIC_TREE_TIP_LABEL}.
   */
  private static String tipId(Map<String, String> row) {
    String tipId = trimToNull(row.get(PHYLOGENETIC_TREE_TIP_ID));
    return tipId != null ? tipId : trimToNull(row.get(PHYLOGENETIC_TREE_TIP_LABEL));
  }

  private static List<Map<String, String>> rows(ExtendedRecord verbatim) {
    if (verbatim == null || verbatim.getExtensions() == null) {
      return List.of();
    }
    List<Map<String, String>> rows =
        verbatim.getExtensions().get(Extension.PHYLOGENETIC_MATERIAL_CITATION.getRowType());
    return rows == null ? List.of() : rows;
  }

  private static String trimToNull(String s) {
    if (s == null) {
      return null;
    }
    String t = s.trim();
    return t.isEmpty() ? null : t;
  }
}
