package org.gbif.pipelines.core.phylogeny;

import java.io.Serial;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/** Result of reading a phylogenetic tree file with {@link PhylogeneticTreeReader}. */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TreeParseResult implements Serializable {

  @Serial private static final long serialVersionUID = 2187644307162270853L;

  private String fileName;

  /** Format the file was read as, upper case, e.g. NEXUS. Null if it isn't supported. */
  private String format;

  private Status status;

  /** Names of the trees in the file, in file order. Empty when {@link Status#INVALID}. */
  @Builder.Default private List<String> treeNames = new ArrayList<>();

  /**
   * Labelled nodes, tips and internal nodes, of all trees in the file, in tree order. Empty when
   * {@link Status#INVALID}.
   */
  @Builder.Default private List<TreeNode> nodes = new ArrayList<>();

  /** Names of the repairs that were applied, e.g. {@code EXPONENT_UNDERSCORE} */
  @Builder.Default private List<String> repairsApplied = new ArrayList<>();

  /** Parser errors, from the first attempt and, if any, from the retry after the repairs */
  @Builder.Default private List<String> errors = new ArrayList<>();

  /** Problems found in trees that were parsed, e.g. node labels repeated within a tree */
  @Builder.Default private List<String> warnings = new ArrayList<>();

  public enum Status {
    /** Parsed on the first attempt */
    VALID,
    /** Invalid, but parsed after {@link PhylogeneticTreeReader#repair repairing} it */
    REPAIRED,
    /** Couldn't be parsed, even after the repairs */
    INVALID
  }

  public enum NodeType {
    /** A leaf of the tree, e.g. a sampled specimen */
    TIP,
    /** A branching point, the common ancestor of the tips below it, e.g. a clade named Felidae */
    INTERNAL
  }

  /**
   * A labelled node of a phylogenetic tree. Unlabelled nodes and support values on internal nodes
   * (e.g. 0.95) are not kept, see {@link PhylogeneticTreeReader}.
   */
  @Data
  @Builder
  @NoArgsConstructor
  @AllArgsConstructor
  public static class TreeNode implements Serializable {

    @Serial private static final long serialVersionUID = -3168712345982317601L;

    /** File the tree comes from, as listed by the registry */
    private String fileName;

    /** Name of the tree within the file, see {@link PhylogeneticTreeReader} for unnamed trees */
    private String treeName;

    /** Label of the node, matched against the extension's phylogeneticTreeTipLabel */
    private String label;

    private NodeType type;
  }
}
