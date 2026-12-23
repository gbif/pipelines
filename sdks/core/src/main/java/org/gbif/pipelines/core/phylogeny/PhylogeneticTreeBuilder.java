package org.gbif.pipelines.core.phylogeny;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.AccessLevel;
import lombok.Data;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.NodeType;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.TreeNode;

/**
 * Builds the trees, every node, with the taxonomy of each labelled node, tips and internal nodes:
 * the taxonomy of an occurrence referencing the node or, if none does, the one of its label. Nodes
 * without a label, or whose label is a support value, have no taxonomy. It joins two sources:
 *
 * <ul>
 *   <li>{@link TreeNode}: a node as found in a tree file published in the registry, so its file,
 *       tree and label exist;
 *   <li>{@link OccurrencePhylogenetic}: the node an occurrence's extension row says it is. Its
 *       file, tree and tip id may not exist in the trees.
 * </ul>
 *
 * <p>An occurrence references a node when its extension row names the node's file, the node's label
 * as tip id, and either the node's tree or no tree at all (no tree name means every tree of the
 * file). If several occurrences reference the node, the one with the lowest gbifID is used, so
 * reruns give the same result. If they have different taxonKeys, it's reported as a conflict: a
 * node should be referenced by one occurrence, or by occurrences of the same taxon.
 *
 * <p>Example, tip {@code Puma_concolor} of tree {@code tree1} in {@code cats.nex}:
 *
 * <pre>
 * occurrences with tip id Puma_concolor:
 * gbifID  fileName  treeName  taxonKey
 * 30      cats.nex  tree1     2435099   references the node
 * 20      cats.nex  -         2435099   references the node
 * 10      dogs.nex  -         9999999   another file, ignored
 * 40      cats.nex  tree2     9999999   another tree, ignored
 * </pre>
 *
 * The node is linked to gbifID 20. There is no conflict: 20 and 30 have the same taxonKey.
 *
 * <p>A node that no occurrence references gets the taxonomy of its label, matched like the
 * scientific name of an occurrence.
 *
 * <h2>How to use it</h2>
 *
 * <ol>
 *   <li>{@link #numberNodes} puts the nodes of all the trees in one list and gives each node a
 *       <b>position</b>: its index in that list.
 *   <li>The caller works out a {@link NodeLink} for each of the {@link
 *       NumberedTrees#labelledNodes}: with {@link #chooseOccurrence} if occurrences reference the
 *       node, else by matching its label. It returns the links sorted by position.
 *   <li>{@link NumberedTrees#withLinks} pairs each node with its link while the rows of the trees
 *       are read, see {@link LinkedTrees#rows}.
 * </ol>
 *
 * <p>The positions let the links come back as one sorted stream that is read alongside the rows, so
 * the links of a tree with millions of nodes are never all in memory at once.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class PhylogeneticTreeBuilder {

  /**
   * One line of a tree's CSV: the node, e.g. {@code Puma_concolor}, with {@code 1001, Puma
   * concolor, 2435099, null} when linked to occurrence 1001 or, when not linked and the label
   * doesn't match any taxon, {@code null, null, null, TAXON_MATCH_NONE}.
   *
   * @param gbifId the occurrence the taxonomy comes from, null when it comes from the label
   * @param taxonomy null for a node without a label
   */
  public record NodeRow(TreeNode node, String gbifId, PhylogenyTaxonomy taxonomy) {}

  /**
   * One tree, with its counts and conflicts. They are filled in while the tree's rows are read, see
   * {@link LinkedTrees#rows}, and are complete once all its rows have been read.
   */
  @Data
  public static class PhylogeneticTree {
    private final String fileName;

    /** Position of the tree in its file, 0-based, as the registry's index */
    private final int index;

    private final String treeName;

    /** In the order found, once each: a label repeated in the tree gives one conflict */
    private final Set<String> conflicts = new LinkedHashSet<>();

    private long tips;

    private long internalNodes;

    /** Nodes referenced by an occurrence, with the taxonomy of the occurrence */
    private long matchedByOccurrence;

    /** Labelled nodes not referenced by any occurrence, whose label matched a taxon */
    private long matchedByTaxonomy;

    /** Labelled nodes not referenced by any occurrence, whose label doesn't match any taxon */
    private long unmatched;

    /** Every node, tips and internal nodes */
    public long getNodes() {
      return tips + internalNodes;
    }

    private NodeRow count(NodeRow row) {
      if (row.node().getType() == NodeType.TIP) {
        tips++;
      } else {
        internalNodes++;
      }
      return row;
    }
  }

  /**
   * A node with a label, which occurrences can reference. An occurrence references it when its
   * extension row names the same file, the label as tip id, and the same tree or no tree, see
   * {@link #references}.
   *
   * @param position where the node is in {@link NumberedTrees}
   * @param treeIndex index of the tree in its file, used to name an unnamed tree in conflicts
   * @param treeName null if the tree has no name
   */
  public record LabelledNode(
      int position, String fileName, int treeIndex, String treeName, String label) {}

  /**
   * Where the taxonomy of a labelled node comes from: an occurrence that references the node, or
   * else the node's label matched as a scientific name.
   *
   * @param position the node's position in {@link NumberedTrees}
   * @param gbifId the occurrence the taxonomy comes from, null if it comes from the label
   * @param conflict a message if the occurrences referencing the node have different taxonKeys,
   *     otherwise null
   */
  public record NodeLink(
      int position, String gbifId, PhylogenyTaxonomy taxonomy, String conflict) {}

  /** Occurrences listed in a conflict message, a node can be referenced by thousands */
  static final int MAX_OCCURRENCES_LISTED = 10;

  /**
   * Lowest gbifID first. gbifIDs are compared as numbers (999 before 1001), the ones that aren't
   * numbers go last.
   */
  private static final Comparator<OccurrencePhylogenetic> LOWEST_GBIF_ID_FIRST =
      Comparator.comparing(PhylogeneticTreeBuilder::gbifIdAsNumber)
          .thenComparing(
              OccurrencePhylogenetic::getGbifId, Comparator.nullsLast(Comparator.naturalOrder()));

  /** A tree of a file, by index: trees can have no name, or the same one */
  private record TreeKey(String fileName, int treeIndex) {}

  /**
   * Step 1: puts the nodes of all the trees of the files in one list, tree by tree, and numbers
   * them, see {@link NumberedTrees}.
   *
   * @param files the parsed tree files published with the dataset
   */
  public static NumberedTrees numberNodes(List<TreeParseResult> files) {
    Map<TreeKey, PhylogeneticTree> trees = new LinkedHashMap<>();
    Map<TreeKey, List<TreeNode>> nodesByTree = new HashMap<>();
    for (TreeParseResult file : files) {
      List<String> names = file.getTreeNames();
      for (int index = 0; index < names.size(); index++) {
        trees.put(
            new TreeKey(file.getFileName(), index),
            new PhylogeneticTree(file.getFileName(), index, names.get(index)));
      }
      for (TreeNode node : file.getNodes()) {
        nodesByTree
            .computeIfAbsent(
                new TreeKey(node.getFileName(), node.getTreeIndex()), key -> new ArrayList<>())
            .add(node);
      }
    }

    List<TreeNode> nodes = new ArrayList<>();
    List<TreePositions> treePositions = new ArrayList<>();
    trees.forEach(
        (key, tree) -> {
          int start = nodes.size();
          nodes.addAll(nodesByTree.getOrDefault(key, List.of()));
          treePositions.add(new TreePositions(tree, start, nodes.size()));
        });
    return new NumberedTrees(nodes, treePositions);
  }

  /**
   * Where the nodes of a tree are in {@link NumberedTrees}.
   *
   * @param start the position of the tree's first node
   * @param end the position just after the tree's last node, equal to start for a tree without
   *     nodes
   */
  private record TreePositions(PhylogeneticTree tree, int start, int end) {}

  /**
   * Step 2, for a node referenced by occurrences: links it to the one with the lowest gbifID, with
   * a conflict if they don't all have the same taxonKey. The Spark job runs it on the executors.
   *
   * @param referencing the occurrences referencing the node, see {@link #references}, not empty
   */
  public static NodeLink chooseOccurrence(
      LabelledNode node, List<OccurrencePhylogenetic> referencing) {
    List<OccurrencePhylogenetic> sorted =
        referencing.stream().sorted(LOWEST_GBIF_ID_FIRST).toList();
    OccurrencePhylogenetic chosen = sorted.get(0);
    String conflict = haveDifferentTaxonKeys(sorted) ? conflictMessage(node, sorted) : null;
    return new NodeLink(node.position(), chosen.getGbifId(), chosen.getTaxonomy(), conflict);
  }

  /**
   * The nodes of all the trees in one list: tree by tree in the order of {@link #getTrees}, which
   * is file order, and within a tree in preorder. A node's index in the list is its position, which
   * is how a {@link NodeLink} names its node.
   */
  public static final class NumberedTrees {

    @Getter private final List<PhylogeneticTree> trees;

    private final List<TreeNode> nodes;

    /** One per tree, in the order of {@link #getTrees} */
    private final List<TreePositions> treePositions;

    private NumberedTrees(List<TreeNode> nodes, List<TreePositions> treePositions) {
      this.trees = treePositions.stream().map(TreePositions::tree).toList();
      this.nodes = nodes;
      this.treePositions = treePositions;
    }

    /** False if no node has a label, so there is nothing to link */
    public boolean hasLabelledNodes() {
      return nodes.stream().anyMatch(node -> node.getLabel() != null);
    }

    /**
     * The labelled nodes, sorted by position. They're created as they're iterated, so the nodes of
     * a big tree aren't copied.
     */
    public Iterable<LabelledNode> labelledNodes() {
      return () ->
          IntStream.range(0, nodes.size())
              .filter(position -> nodes.get(position).getLabel() != null)
              .mapToObj(position -> labelledNode(position, nodes.get(position)))
              .iterator();
    }

    /**
     * Step 3: the trees with their links, ready to be read row by row.
     *
     * @param links at most one per labelled node, sorted by position. They're read as the rows are,
     *     so they can be lazy. A labelled node without a link is unmatched.
     */
    public LinkedTrees withLinks(Iterator<NodeLink> links) {
      return new LinkedTrees(this, links);
    }

    private static LabelledNode labelledNode(int position, TreeNode node) {
      return new LabelledNode(
          position, node.getFileName(), node.getTreeIndex(), node.getTreeName(), node.getLabel());
    }
  }

  /**
   * The trees with the links of their nodes. The rows are made as they are read, tree by tree, in
   * the order of {@link #getTrees}.
   */
  public static final class LinkedTrees {

    private final NumberedTrees numbered;

    /** Sorted by position */
    private final Iterator<NodeLink> links;

    /** The link read from {@link #links} but not used yet, null before the first one */
    private NodeLink nextLink;

    /** Index of the tree whose rows must be read next */
    private int nextTree;

    private LinkedTrees(NumberedTrees numbered, Iterator<NodeLink> links) {
      this.numbered = numbered;
      this.links = links;
    }

    public List<PhylogeneticTree> getTrees() {
      return numbered.getTrees();
    }

    /**
     * One row per node of the tree, in preorder. The trees must be read in the order of {@link
     * #getTrees}, each one fully and once, because the links are read in that order. The tree's
     * counts and conflicts are complete once all its rows have been read.
     */
    public Iterator<NodeRow> rows(PhylogeneticTree tree) {
      List<TreePositions> treePositions = numbered.treePositions;
      if (nextTree >= treePositions.size() || treePositions.get(nextTree).tree() != tree) {
        throw new IllegalStateException("The rows of the trees must be read in order, once");
      }
      TreePositions positions = treePositions.get(nextTree++);
      return new Iterator<>() {
        private int position = positions.start();

        @Override
        public boolean hasNext() {
          return position < positions.end();
        }

        @Override
        public NodeRow next() {
          if (!hasNext()) {
            throw new NoSuchElementException();
          }
          int current = position++;
          return tree.count(row(tree, current, numbered.nodes.get(current)));
        }
      };
    }

    /** The row of a node, counted in its tree */
    private NodeRow row(PhylogeneticTree tree, int position, TreeNode node) {
      if (node.getLabel() == null) {
        return new NodeRow(node, null, null);
      }
      NodeLink link = linkAt(position);
      if (link.gbifId() != null) {
        tree.matchedByOccurrence++;
        // a set: a label repeated in the tree gives the same conflict, counted once
        if (link.conflict() != null) {
          tree.getConflicts().add(link.conflict());
        }
        return new NodeRow(node, link.gbifId(), link.taxonomy());
      }
      if (link.taxonomy().getTaxonKey() != null) {
        tree.matchedByTaxonomy++;
      } else {
        tree.unmatched++;
      }
      return new NodeRow(node, null, link.taxonomy());
    }

    /**
     * The link of the node at the position. The positions are asked for in increasing order and the
     * links are sorted the same way, so this moves forward through the links, skipping none twice:
     * a merge of two sorted lists. A node without a link is unmatched.
     */
    private NodeLink linkAt(int position) {
      while (nextLink == null || nextLink.position() < position) {
        if (!links.hasNext()) {
          return unmatched(position);
        }
        nextLink = links.next();
      }
      return nextLink.position() == position ? nextLink : unmatched(position);
    }

    private static NodeLink unmatched(int position) {
      return new NodeLink(position, null, new PhylogenyTaxonomy(), null);
    }
  }

  /**
   * Whether the occurrence's extension row points to a tree: same file and same tree name, or no
   * tree name. If it also has the node's label as tip id, the occurrence references the node. A
   * tree without a name is only referenced by rows without a tree name, and a name repeated in the
   * file references all its trees. The Spark job does the same comparison as a join.
   *
   * <p>E.g. for a node of {@code tree1} in {@code cats.nex}: {@code cats.nex/tree1} and {@code
   * cats.nex/-} do, {@code cats.nex/tree2} and {@code dogs.nex/tree1} don't. File and tree names
   * are compared exactly, as published: {@code trees/cats.nex} or {@code Cats.NEX} don't match
   * {@code cats.nex}.
   */
  public static boolean references(
      OccurrencePhylogenetic occurrence, String fileName, String treeName) {
    return Objects.equals(occurrence.getFileName(), fileName)
        && (occurrence.getTreeName() == null || occurrence.getTreeName().equals(treeName));
  }

  private static boolean haveDifferentTaxonKeys(List<OccurrencePhylogenetic> occurrences) {
    return occurrences.stream().map(PhylogeneticTreeBuilder::taxonKey).distinct().count() > 1;
  }

  private static String taxonKey(OccurrencePhylogenetic occurrence) {
    return occurrence.getTaxonomy().getTaxonKey();
  }

  private static long gbifIdAsNumber(OccurrencePhylogenetic occurrence) {
    try {
      return Long.parseLong(occurrence.getGbifId());
    } catch (NumberFormatException e) {
      return Long.MAX_VALUE;
    }
  }

  /**
   * E.g. "Node 'Puma' in tree 'tree1' is referenced by occurrences with different taxonKeys: 999
   * (taxonKey 10), 1002 (taxonKey 20); using 999". A tree without a name is given by its index, "in
   * tree 0".
   *
   * @param candidates sorted, the first one is the one used
   */
  private static String conflictMessage(
      LabelledNode node, List<OccurrencePhylogenetic> candidates) {
    String occurrences =
        candidates.stream()
            .limit(MAX_OCCURRENCES_LISTED)
            .map(c -> c.getGbifId() + " (taxonKey " + taxonKey(c) + ")")
            .collect(Collectors.joining(", "));
    if (candidates.size() > MAX_OCCURRENCES_LISTED) {
      occurrences += " and " + (candidates.size() - MAX_OCCURRENCES_LISTED) + " more";
    }
    return String.format(
        "Node '%s' in tree %s is referenced by occurrences with different taxonKeys: %s; using %s",
        node.label(),
        TreeParseResult.describeTree(node.treeIndex(), node.treeName()),
        occurrences,
        candidates.get(0).getGbifId());
  }
}
