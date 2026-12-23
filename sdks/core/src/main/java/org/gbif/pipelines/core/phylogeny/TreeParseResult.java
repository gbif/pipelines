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

  /**
   * Format of the file as the registry reports it, upper case, e.g. NEXUS, also when it isn't
   * supported, e.g. PHYLOXML. Null if the registry reports none.
   */
  private String format;

  /** Whether the file could be parsed, if not {@link #errors} says why */
  private boolean valid;

  /**
   * Names of the trees in the file, in file order, as the registry lists them: null for an unnamed
   * tree, and names can repeat. Empty when not valid.
   */
  @Builder.Default private List<String> treeNames = new ArrayList<>();

  /**
   * All nodes, tips and internal nodes, of all trees in the file: tree by tree, in the order of
   * {@link #treeNames}, and each tree in preorder. Empty when not valid.
   */
  @Builder.Default private List<TreeNode> nodes = new ArrayList<>();

  /** Parser errors */
  @Builder.Default private List<String> errors = new ArrayList<>();

  /** Problems found in trees that were parsed, e.g. node labels repeated within a tree */
  @Builder.Default private List<String> warnings = new ArrayList<>();

  /** A tree in messages: its name, e.g. {@code 'tree_a'}, or its index if it has none */
  public static String describeTree(int index, String name) {
    return name == null ? String.valueOf(index) : "'" + name + "'";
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

    /** Position of the tree in its file, 0-based, as the registry's index */
    private int treeIndex;

    /** Name of the tree within the file, null if it has none */
    private String treeName;

    /** Position of the node in the tree in preorder, the root is 0 */
    private int id;

    /** Id of the parent node, null for the root */
    private Integer parentId;

    /**
     * Length of the branch to the parent node, as in the file. Null when the file has none, e.g.
     * for the root or a tree without branch lengths, or when it isn't a finite number (NaN).
     */
    private Double branchLength;

    /**
     * Label of the node, matched against the extension's phylogeneticTreeTipID. Null if it has none
     * or it's a support value.
     */
    private String label;

    /** Support value of an internal node written as its label, e.g. 0.95 or 95/88 */
    private String support;

    private NodeType type;
  }
}
