package org.gbif.pipelines.core.phylogeny;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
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
import java.util.function.Function;
import java.util.stream.Collectors;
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
   * One tree, with its counts and conflicts, complete once its rows are read, see {@link
   * LinkedTrees#rows}.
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

  /** A tree of a file, by index: trees can have no name, or the same one */
  private record TreeKey(String fileName, int treeIndex) {}

  /**
   * What an occurrence must name to reference a node: its file, its tree (or no tree, see {@link
   * #matchesTree}) and its label as tip id.
   *
   * @param treeName null for a tree without a name
   */
  public record NodeLabel(String fileName, String treeName, String label) {}

  /**
   * A labelled node no occurrence references, whose label is matched.
   *
   * @param position of the node in the order the rows are read, see {@link LinkedTrees}
   */
  public record NodeToMatch(int position, String label) {}

  /** The taxonomy of the label of the node at a position, see {@link NodeToMatch} */
  public record LabelMatch(int position, PhylogenyTaxonomy taxonomy) {}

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

  /**
   * Links the nodes to the occurrences referencing them, and asks for the taxonomy of the labels of
   * the others. The rows are made as they are read, see {@link LinkedTrees#rows}, so a tree with
   * millions of nodes isn't held twice, nor the taxonomy of all its labels.
   *
   * @param files tree side: the parsed tree files published with the dataset
   * @param matchOccurrencesWithTreeLabels occurrence side: the occurrences referencing any of the
   *     given node labels, by file, tree and tip id as in {@link #matchesTree}, so only those are
   *     read. Called once, with the distinct labels of the nodes, and not called when there are no
   *     labelled nodes.
   * @param matchLabels taxonomy of the label of each given node, for the labelled nodes no
   *     occurrence references, in the order of their positions; a node left out is unmatched.
   *     Called once, with the nodes in the order of their positions, and not called when every
   *     labelled node is linked. Read as the rows are, it can be lazy.
   */
  public static LinkedTrees link(
      List<TreeParseResult> files,
      Function<Set<NodeLabel>, List<OccurrencePhylogenetic>> matchOccurrencesWithTreeLabels,
      Function<List<NodeToMatch>, Iterator<LabelMatch>> matchLabels) {
    Map<TreeKey, PhylogeneticTree> trees = treesInFileOrder(files);
    OrderedNodes ordered = nodesInTreeOrder(files, trees.keySet());
    Map<String, List<OccurrencePhylogenetic>> occurrencesByLabel =
        occurrencesByLabel(ordered.nodes(), matchOccurrencesWithTreeLabels);
    // the labels of the nodes no occurrence references, all at once
    List<NodeToMatch> toMatch = nodesToMatch(ordered.nodes(), occurrencesByLabel);
    Iterator<LabelMatch> labelMatches =
        toMatch.isEmpty() ? Collections.emptyIterator() : matchLabels.apply(toMatch);
    return new LinkedTrees(
        new ArrayList<>(trees.values()),
        ordered.nodes(),
        ordered.treeEnds(),
        occurrencesByLabel,
        labelMatches);
  }

  /**
   * The nodes in the order the rows are read: tree by tree, each in tree order.
   *
   * @param treeEnds for each tree, the position after its last node
   */
  private record OrderedNodes(List<TreeNode> nodes, int[] treeEnds) {}

  private static Map<TreeKey, PhylogeneticTree> treesInFileOrder(List<TreeParseResult> files) {
    Map<TreeKey, PhylogeneticTree> trees = new LinkedHashMap<>();
    for (TreeParseResult file : files) {
      List<String> names = file.getTreeNames();
      for (int index = 0; index < names.size(); index++) {
        trees.put(
            new TreeKey(file.getFileName(), index),
            new PhylogeneticTree(file.getFileName(), index, names.get(index)));
      }
    }
    return trees;
  }

  private static OrderedNodes nodesInTreeOrder(
      List<TreeParseResult> files, Collection<TreeKey> treesInOrder) {
    Map<TreeKey, List<TreeNode>> nodesByTree = new HashMap<>();
    for (TreeParseResult file : files) {
      for (TreeNode node : file.getNodes()) {
        nodesByTree
            .computeIfAbsent(
                new TreeKey(node.getFileName(), node.getTreeIndex()), key -> new ArrayList<>())
            .add(node);
      }
    }
    List<TreeNode> nodes = new ArrayList<>();
    int[] treeEnds = new int[treesInOrder.size()];
    int treePosition = 0;
    for (TreeKey key : treesInOrder) {
      nodes.addAll(nodesByTree.getOrDefault(key, List.of()));
      treeEnds[treePosition++] = nodes.size();
    }
    return new OrderedNodes(nodes, treeEnds);
  }

  /**
   * The occurrences referencing the labels of the nodes, by label. The occurrences aren't read if
   * there are no labels. An occurrence without tree name references the label in every tree of the
   * file, so it's filtered again for each node.
   */
  private static Map<String, List<OccurrencePhylogenetic>> occurrencesByLabel(
      List<TreeNode> nodes,
      Function<Set<NodeLabel>, List<OccurrencePhylogenetic>> matchOccurrencesWithTreeLabels) {
    Set<NodeLabel> labels =
        nodes.stream()
            .filter(node -> node.getLabel() != null)
            .map(node -> new NodeLabel(node.getFileName(), node.getTreeName(), node.getLabel()))
            .collect(Collectors.toSet());
    return labels.isEmpty()
        ? Map.of()
        : matchOccurrencesWithTreeLabels.apply(labels).stream()
            .collect(Collectors.groupingBy(OccurrencePhylogenetic::getTipId));
  }

  /** The labelled nodes no occurrence references, with their positions */
  private static List<NodeToMatch> nodesToMatch(
      List<TreeNode> nodes, Map<String, List<OccurrencePhylogenetic>> occurrencesByLabel) {
    List<NodeToMatch> toMatch = new ArrayList<>();
    for (int i = 0; i < nodes.size(); i++) {
      TreeNode node = nodes.get(i);
      if (node.getLabel() != null && referencing(node, occurrencesByLabel).isEmpty()) {
        toMatch.add(new NodeToMatch(i, node.getLabel()));
      }
    }
    return toMatch;
  }

  /**
   * The trees, whose rows are made as they are read: tree by tree, in the order of {@link
   * #getTrees}, each once.
   */
  public static final class LinkedTrees {

    @Getter private final List<PhylogeneticTree> trees;
    private final List<TreeNode> nodes;

    /** Position after the last node of each tree */
    private final int[] ends;

    private final Map<String, List<OccurrencePhylogenetic>> occurrencesByLabel;
    private final Iterator<LabelMatch> labelMatches;

    /** Next match not used yet, null if there is none */
    private LabelMatch nextMatch;

    /** The tree whose rows are read next */
    private int nextTree;

    private LinkedTrees(
        List<PhylogeneticTree> trees,
        List<TreeNode> nodes,
        int[] ends,
        Map<String, List<OccurrencePhylogenetic>> occurrencesByLabel,
        Iterator<LabelMatch> labelMatches) {
      this.trees = trees;
      this.nodes = nodes;
      this.ends = ends;
      this.occurrencesByLabel = occurrencesByLabel;
      this.labelMatches = labelMatches;
    }

    /**
     * One row per node of the tree, in tree order. Each tree must be read in the order of {@link
     * #getTrees}, fully, once: the label matches are read in that order. The tree's counts and
     * conflicts are complete once its rows are read.
     */
    public Iterator<NodeRow> rows(PhylogeneticTree tree) {
      if (nextTree >= trees.size() || trees.get(nextTree) != tree) {
        throw new IllegalStateException("The rows of the trees must be read in order, once");
      }
      int start = nextTree == 0 ? 0 : ends[nextTree - 1];
      int end = ends[nextTree++];
      return new Iterator<>() {
        private int position = start;

        @Override
        public boolean hasNext() {
          return position < end;
        }

        @Override
        public NodeRow next() {
          if (!hasNext()) {
            throw new NoSuchElementException();
          }
          int current = position++;
          return tree.count(row(tree, current, nodes.get(current)));
        }
      };
    }

    private NodeRow row(PhylogeneticTree tree, int position, TreeNode node) {
      if (node.getLabel() == null) {
        return new NodeRow(node, null, null);
      }
      List<OccurrencePhylogenetic> referencing = referencing(node, occurrencesByLabel);
      if (!referencing.isEmpty()) {
        return linkedRow(tree, node, referencing);
      }
      PhylogenyTaxonomy taxonomy = labelTaxonomy(position);
      if (taxonomy.getTaxonKey() != null) {
        tree.matchedByTaxonomy++;
      } else {
        tree.unmatched++;
      }
      return new NodeRow(node, null, taxonomy);
    }

    /**
     * The taxonomy of the label of the node at the position: unmatched if the matcher left it out
     */
    private PhylogenyTaxonomy labelTaxonomy(int position) {
      while (nextMatch == null || nextMatch.position() < position) {
        if (!labelMatches.hasNext()) {
          return new PhylogenyTaxonomy();
        }
        nextMatch = labelMatches.next();
      }
      return nextMatch.position() == position ? nextMatch.taxonomy() : new PhylogenyTaxonomy();
    }
  }

  /** The occurrences referencing the node, lowest gbifID first. None for a node without label. */
  private static List<OccurrencePhylogenetic> referencing(
      TreeNode node, Map<String, List<OccurrencePhylogenetic>> occurrencesByLabel) {
    if (node.getLabel() == null) {
      return List.of();
    }
    return occurrencesByLabel.getOrDefault(node.getLabel(), List.of()).stream()
        .filter(occurrence -> matchesTree(occurrence, node))
        .sorted(LOWEST_GBIF_ID_FIRST)
        .toList();
  }

  /**
   * Links the node to the first of the occurrences referencing it. A conflict is reported once for
   * a label repeated in the tree.
   *
   * @param occurrencePhylogenetics sorted, not empty
   */
  private static NodeRow linkedRow(
      PhylogeneticTree tree, TreeNode node, List<OccurrencePhylogenetic> occurrencePhylogenetics) {
    OccurrencePhylogenetic first = occurrencePhylogenetics.get(0);
    tree.matchedByOccurrence++;
    if (haveDifferentTaxonKeys(occurrencePhylogenetics)) {
      tree.getConflicts().add(conflictMessage(node, occurrencePhylogenetics));
    }
    return new NodeRow(node, first.getGbifId(), first.getTaxonomy());
  }

  /**
   * Whether the occurrence's extension row points to the node's tree: same file and same tree name,
   * or no tree name. The tip id is already the node's label. A tree without a name is only linked
   * by rows without a tree name, and a name repeated in the file links all its trees.
   *
   * <p>E.g. for a node of {@code tree1} in {@code cats.nex}: {@code cats.nex/tree1} and {@code
   * cats.nex/-} do, {@code cats.nex/tree2} and {@code dogs.nex/tree1} don't. File and tree names
   * are compared exactly, as published: {@code trees/cats.nex} or {@code Cats.NEX} don't match
   * {@code cats.nex}.
   */
  private static boolean matchesTree(OccurrencePhylogenetic occurrence, TreeNode node) {
    return references(occurrence, node.getFileName(), node.getTreeName());
  }

  /**
   * Whether the occurrence's extension row points to a tree: same file and same tree name, or no
   * tree name. The same rule as {@link #matchesTree}, for the occurrence side.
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
  private static String conflictMessage(TreeNode node, List<OccurrencePhylogenetic> candidates) {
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
        node.getLabel(),
        TreeParseResult.describeTree(node.getTreeIndex(), node.getTreeName()),
        occurrences,
        candidates.get(0).getGbifId());
  }
}
