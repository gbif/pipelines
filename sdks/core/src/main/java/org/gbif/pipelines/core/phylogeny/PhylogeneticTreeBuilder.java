package org.gbif.pipelines.core.phylogeny;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.AccessLevel;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.NodeType;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.TreeNode;

/**
 * Builds the trees with the taxonomy of each labelled node, tips and internal nodes: the taxonomy
 * of an occurrence referencing the node or, if none does, the one of its label. It joins two
 * sources:
 *
 * <ul>
 *   <li>{@link TreeNode}: a node as found in a tree file published in the registry, so its file,
 *       tree and label exist;
 *   <li>{@link OccurrencePhylogenetic}: the node an occurrence's extension row says it is. Its
 *       file, tree and tip id may not exist in the trees.
 * </ul>
 *
 * <p>For every node, the occurrences with the node's label as tip id are split in two groups:
 *
 * <ol>
 *   <li><b>same file</b>: the occurrence names the node's file, and either names the node's tree or
 *       no tree at all (no tree name means every tree of the file);
 *   <li><b>label only</b>: any other occurrence with the label as tip id, whatever file or tree it
 *       names.
 * </ol>
 *
 * The first group wins when it isn't empty. Within the winning group the occurrence with the lowest
 * gbifID is used, so reruns give the same result. If the group's occurrences have different
 * taxonKeys, it's reported as a conflict.
 *
 * <p>Example, tip {@code Puma_concolor} of tree {@code tree1} in {@code cats.nex}:
 *
 * <pre>
 * occurrences:
 * gbifID  fileName      treeName  taxonKey
 * 30      cats.nex      tree1     2435099   same file
 * 20      cats.nex      -         2435099   same file
 * 10      old_cats.nex  -         9999999   label only, ignored: there are same file ones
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
   * One line of a tree's CSV, e.g. {@code Puma_concolor, TIP, Puma concolor, 2435099, null} or,
   * when the label doesn't match any taxon, {@code clade_x, TIP, null, null, TAXON_MATCH_NONE}.
   */
  public record NodeRow(String label, NodeType type, PhylogenyTaxonomy taxonomy) {}

  /** The labelled nodes of one tree, with how each was linked. */
  @Data
  public static class TaxonomicTree {
    private final String fileName;
    private final String treeName;

    /** One per labelled node, in the order of the tree */
    private final List<NodeRow> rows = new ArrayList<>();

    private final List<String> conflicts = new ArrayList<>();

    private long matchedByFile;
    private long matchedByLabelOnly;

    /** Nodes not referenced by any occurrence, whose label matched a taxon */
    private long matchedByTaxonomy;

    /** Nodes not referenced by any occurrence, whose label doesn't match any taxon */
    private long unmatched;

    private void addLinked(TreeNode node, PhylogenyTaxonomy taxonomy, boolean sameFile) {
      add(node, taxonomy);
      if (sameFile) {
        matchedByFile++;
      } else {
        matchedByLabelOnly++;
      }
    }

    private void addNotLinked(TreeNode node, PhylogenyTaxonomy taxonomy) {
      add(node, taxonomy);
      if (taxonomy.getTaxonKey() != null) {
        matchedByTaxonomy++;
      } else {
        unmatched++;
      }
    }

    private void add(TreeNode node, PhylogenyTaxonomy taxonomy) {
      PhylogenyTaxonomy columns = taxonomy != null ? taxonomy : new PhylogenyTaxonomy();
      rows.add(new NodeRow(node.getLabel(), node.getType(), columns));
    }
  }

  /**
   * Lowest gbifID first. gbifIDs are compared as numbers (999 before 1001), the ones that aren't
   * numbers go last.
   */
  private static final Comparator<OccurrencePhylogenetic> LOWEST_GBIF_ID_FIRST =
      Comparator.comparing(PhylogeneticTreeBuilder::gbifIdAsNumber)
          .thenComparing(
              OccurrencePhylogenetic::getGbifId, Comparator.nullsLast(Comparator.naturalOrder()));

  /**
   * @param nodes tree side: the labelled nodes of all the trees published with the dataset
   * @param matchOccurrencesWithTreeLabels occurrence side: the occurrences referencing any of the
   *     given labels. Called once, with the distinct labels of the nodes.
   * @param matchLabel taxonomy of a label, for the nodes no occurrence references. Called once per
   *     distinct label.
   * @return one per tree, in the order of the nodes
   */
  public static List<TaxonomicTree> build(
      List<TreeNode> nodes,
      Function<Set<String>, List<OccurrencePhylogenetic>> matchOccurrencesWithTreeLabels,
      Function<String, PhylogenyTaxonomy> matchLabel) {

    // get tree labels
    Set<String> labels = nodes.stream().map(TreeNode::getLabel).collect(Collectors.toSet());

    // get labels that have a corresponding occurrence
    Map<String, List<OccurrencePhylogenetic>> occurrencesByLabel =
        matchOccurrencesWithTreeLabels.apply(labels).stream()
            .collect(Collectors.groupingBy(OccurrencePhylogenetic::getTipId));

    // key "fileName/treeName", in the order the trees are found
    Map<String, TaxonomicTree> trees = new LinkedHashMap<>();
    // the same label can be in several trees
    Map<String, PhylogenyTaxonomy> labelTaxonomies = new HashMap<>();

    for (TreeNode node : nodes) {
      TaxonomicTree tree =
          trees.computeIfAbsent(
              node.getFileName() + "/" + node.getTreeName(),
              key -> new TaxonomicTree(node.getFileName(), node.getTreeName()));
      List<OccurrencePhylogenetic> occurrencePhylogenetic = occurrencesByLabel.get(node.getLabel());
      if (occurrencePhylogenetic == null) {
        tree.addNotLinked(node, labelTaxonomies.computeIfAbsent(node.getLabel(), matchLabel));
      } else {
        link(tree, node, occurrencePhylogenetic);
      }
    }
    return new ArrayList<>(trees.values());
  }

  /** Links the node to the best of the occurrences referencing its label. */
  private static void link(
      TaxonomicTree tree, TreeNode node, List<OccurrencePhylogenetic> referencing) {
    List<OccurrencePhylogenetic> sameFile =
        referencing.stream().filter(c -> pointsToTreeOf(c, node)).toList();
    boolean bySameFile = !sameFile.isEmpty();
    List<OccurrencePhylogenetic> candidates =
        (bySameFile ? sameFile : referencing).stream().sorted(LOWEST_GBIF_ID_FIRST).toList();

    OccurrencePhylogenetic chosen = candidates.get(0);
    tree.addLinked(node, chosen.getTaxonomy(), bySameFile);
    if (haveDifferentTaxonKeys(candidates)) {
      tree.getConflicts().add(conflictMessage(node, candidates));
    }
  }

  /**
   * Whether the occurrence points to the node's tree: same file and same tree, or no tree name.
   *
   * <p>E.g. for a node of {@code tree1} in {@code cats.nex}: {@code cats.nex/tree1} and {@code
   * cats.nex/-} do, {@code cats.nex/tree2} and {@code dogs.nex/tree1} don't.
   */
  private static boolean pointsToTreeOf(OccurrencePhylogenetic occurrence, TreeNode node) {
    return Objects.equals(occurrence.getFileName(), node.getFileName())
        && (occurrence.getTreeName() == null
            || occurrence.getTreeName().equals(node.getTreeName()));
  }

  private static boolean haveDifferentTaxonKeys(List<OccurrencePhylogenetic> occurrences) {
    return occurrences.stream().map(PhylogeneticTreeBuilder::taxonKey).distinct().count() > 1;
  }

  private static String taxonKey(OccurrencePhylogenetic occurrence) {
    return occurrence.getTaxonomy() == null ? null : occurrence.getTaxonomy().getTaxonKey();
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
   * (taxonKey 10), 1002 (taxonKey 20); using 999"
   *
   * @param candidates sorted, the first one is the one used
   */
  private static String conflictMessage(TreeNode node, List<OccurrencePhylogenetic> candidates) {
    String occurrences =
        candidates.stream()
            .map(c -> c.getGbifId() + " (taxonKey " + taxonKey(c) + ")")
            .collect(Collectors.joining(", "));
    return String.format(
        "Node '%s' in tree '%s' is referenced by occurrences with different taxonKeys: %s; using %s",
        node.getLabel(), node.getTreeName(), occurrences, candidates.get(0).getGbifId());
  }
}
