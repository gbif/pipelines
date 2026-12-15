package org.gbif.pipelines.core.phylogeny;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.AccessLevel;
import lombok.Data;
import lombok.NoArgsConstructor;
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

  /** The nodes of one tree, with how each labelled node was linked. */
  @Data
  public static class PhylogeneticTree {
    private final String fileName;

    /** Position of the tree in its file, 0-based, as the registry's index */
    private final int index;

    private final String treeName;

    /** One per node, in the order of the tree */
    private final List<NodeRow> rows = new ArrayList<>();

    /** In the order found, once each: a label repeated in the tree gives one conflict */
    private final Set<String> conflicts = new LinkedHashSet<>();

    /** Nodes referenced by an occurrence, with the taxonomy of the occurrence */
    private long matchedByOccurrence;

    /** Labelled nodes not referenced by any occurrence, whose label matched a taxon */
    private long matchedByTaxonomy;

    /** Labelled nodes not referenced by any occurrence, whose label doesn't match any taxon */
    private long unmatched;

    private void addLinked(TreeNode node, OccurrencePhylogenetic occurrence) {
      add(node, occurrence.getGbifId(), occurrence.getTaxonomy());
      matchedByOccurrence++;
    }

    private void addNotLinked(TreeNode node, PhylogenyTaxonomy taxonomy) {
      add(node, null, taxonomy);
      if (taxonomy.getTaxonKey() != null) {
        matchedByTaxonomy++;
      } else {
        unmatched++;
      }
    }

    private void addUnlabelled(TreeNode node) {
      add(node, null, null);
    }

    private void add(TreeNode node, String gbifId, PhylogenyTaxonomy taxonomy) {
      rows.add(new NodeRow(node, gbifId, taxonomy));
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
   * @param files tree side: the parsed tree files published with the dataset
   * @param matchOccurrencesWithTreeLabels occurrence side: the occurrences referencing any of the
   *     given node labels, by file, tree and tip id as in {@link #matchesTree}, so only those are
   *     read. Called once, with the distinct labels of the nodes, and not called when there are no
   *     labelled nodes.
   * @param matchLabels taxonomy of each given label, for the labelled nodes no occurrence
   *     references. Called once, with their distinct labels, and not called when every labelled
   *     node is linked.
   * @return one per parsed tree, in the order of the files, so every tree gets a CSV
   */
  public static List<PhylogeneticTree> build(
      List<TreeParseResult> files,
      Function<Set<NodeLabel>, List<OccurrencePhylogenetic>> matchOccurrencesWithTreeLabels,
      Function<Set<String>, Map<String, PhylogenyTaxonomy>> matchLabels) {

    // every tree, in file order
    Map<TreeKey, PhylogeneticTree> trees = new LinkedHashMap<>();
    for (TreeParseResult file : files) {
      List<String> names = file.getTreeNames();
      for (int index = 0; index < names.size(); index++) {
        trees.put(
            new TreeKey(file.getFileName(), index),
            new PhylogeneticTree(file.getFileName(), index, names.get(index)));
      }
    }

    List<TreeNode> nodes = files.stream().flatMap(file -> file.getNodes().stream()).toList();

    // get tree labels, with their file and tree
    Set<NodeLabel> labels =
        nodes.stream()
            .filter(node -> node.getLabel() != null)
            .map(node -> new NodeLabel(node.getFileName(), node.getTreeName(), node.getLabel()))
            .collect(Collectors.toSet());

    // get the occurrences referencing them, the occurrences aren't read if there are none. An
    // occurrence without tree name references the label in every tree of the file, so it's
    // filtered again for each node
    Map<String, List<OccurrencePhylogenetic>> occurrencesByLabel =
        labels.isEmpty()
            ? Map.of()
            : matchOccurrencesWithTreeLabels.apply(labels).stream()
                .collect(Collectors.groupingBy(OccurrencePhylogenetic::getTipId));

    // the occurrences referencing each node, sorted, in the order of the nodes
    List<List<OccurrencePhylogenetic>> referencing =
        nodes.stream().map(node -> referencing(node, occurrencesByLabel)).toList();

    // match the labels of the nodes no occurrence references, all at once
    Set<String> notLinkedLabels = new HashSet<>();
    for (int i = 0; i < nodes.size(); i++) {
      if (nodes.get(i).getLabel() != null && referencing.get(i).isEmpty()) {
        notLinkedLabels.add(nodes.get(i).getLabel());
      }
    }
    Map<String, PhylogenyTaxonomy> labelTaxonomies =
        notLinkedLabels.isEmpty() ? Map.of() : matchLabels.apply(notLinkedLabels);

    for (int i = 0; i < nodes.size(); i++) {
      TreeNode node = nodes.get(i);
      PhylogeneticTree tree = trees.get(new TreeKey(node.getFileName(), node.getTreeIndex()));
      if (node.getLabel() == null) {
        tree.addUnlabelled(node);
      } else if (referencing.get(i).isEmpty()) {
        // a label the matcher left out is unmatched
        tree.addNotLinked(
            node, labelTaxonomies.getOrDefault(node.getLabel(), new PhylogenyTaxonomy()));
      } else {
        link(tree, node, referencing.get(i));
      }
    }
    return new ArrayList<>(trees.values());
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
  private static void link(
      PhylogeneticTree tree, TreeNode node, List<OccurrencePhylogenetic> occurrencePhylogenetics) {
    tree.addLinked(node, occurrencePhylogenetics.get(0));
    if (haveDifferentTaxonKeys(occurrencePhylogenetics)) {
      tree.getConflicts().add(conflictMessage(node, occurrencePhylogenetics));
    }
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
