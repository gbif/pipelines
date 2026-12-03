package org.gbif.pipelines.core.phylogeny;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;

/**
 * Terms of the Phylogenetic Material Citation extension, which links an occurrence to a tip of a
 * phylogenetic tree.
 *
 * <p>See
 * https://rs.gbif.org/sandbox/extension/gbif/1.0/phylogenetic_material_citation_2026-10-07.xml
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class PhylogeneticMaterialCitationTerms {

  private static final String NS = "http://rs.gbif.org/terms/1.0/";

  /** The identifier of the tip on the phylogenetic tree, its label in the file. Required. */
  public static final String PHYLOGENETIC_TREE_TIP_ID = NS + "phylogeneticTreeTipID";

  /**
   * Deprecated: the tip's term in a draft of the extension, replaced by {@link
   * #PHYLOGENETIC_TREE_TIP_ID} in the published version. It isn't in the extension anymore, but
   * some datasets were published with the draft and still use it, e.g. 3a1ca64a and 93c64cf4 on the
   * test environment, so it's read when a row has no {@link #PHYLOGENETIC_TREE_TIP_ID}. Remove it
   * once those datasets are republished with the current term.
   */
  public static final String PHYLOGENETIC_TREE_TIP_LABEL = NS + "phylogeneticTreeTipLabel";

  /** The filename of the phylogenetic tree. Required. */
  public static final String PHYLOGENETIC_TREE_FILE_NAME = NS + "phylogeneticTreeFileName";

  /** The name of the phylogenetic tree within the file, should there be multiple. Optional. */
  public static final String PHYLOGENETIC_TREE_NAME = NS + "phylogeneticTreeName";
}
