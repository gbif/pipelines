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
   * All nodes, tips and internal nodes, of all trees in the file, in tree order (preorder). Empty
   * when {@link Status#INVALID}.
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
   * A node of a phylogenetic tree. The label of an internal node can be a support value (e.g. 0.95)
   * instead of a name, it's then in {@link #support}, see {@link PhylogeneticTreeReader}.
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

    /** Position of the node in the tree in preorder, the root is 0 */
    private int id;

    /** Id of the parent node, null for the root */
    private Integer parentId;

    /**
     * Label of the node, matched against the extension's phylogeneticTreeTipLabel. Null if it has
     * none or it's a support value.
     */
    private String label;

    /** Support value of an internal node written as its label, e.g. 0.95 or 95/88 */
    private String support;

    private NodeType type;
  }
}
