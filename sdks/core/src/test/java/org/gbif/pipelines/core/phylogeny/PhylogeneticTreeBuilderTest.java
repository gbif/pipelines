package org.gbif.pipelines.core.phylogeny;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.NodeLabel;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.NodeRow;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.PhylogeneticTree;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.NodeType;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.TreeNode;
import org.junit.Assert;
import org.junit.Test;

public class PhylogeneticTreeBuilderTest {

  private static final PhylogenyTaxonomy NO_MATCH =
      new PhylogenyTaxonomy(null, null, "TAXON_MATCH_NONE");

  @Test
  public void fileAndTreeMatchTest() {
    List<PhylogeneticTree> result =
        build(
            Arrays.asList(tip("cats.nex", "tree_a", "Puma"), tip("cats.nex", "tree_b", "Puma")),
            Collections.singletonList(occurrence("1", "cats.nex", "tree_a", "Puma", "10")));

    PhylogeneticTree treeA = tree(result, "cats.nex", "tree_a");
    Assert.assertEquals("10", row(treeA, "Puma").taxonomy().getTaxonKey());
    Assert.assertEquals(1, treeA.getMatchedByOccurrence());

    // the occurrence names tree_a, so in tree_b the label is matched instead
    PhylogeneticTree treeB = tree(result, "cats.nex", "tree_b");
    Assert.assertEquals(NO_MATCH, row(treeB, "Puma").taxonomy());
    Assert.assertEquals(0, treeB.getMatchedByOccurrence());
    Assert.assertEquals(1, treeB.getUnmatched());
  }

  @Test
  public void emptyTreeNameLinksEveryTreeOfTheFileTest() {
    List<PhylogeneticTree> result =
        build(
            Arrays.asList(tip("cats.nex", "tree_a", "Puma"), tip("cats.nex", "tree_b", "Puma")),
            Collections.singletonList(occurrence("1", "cats.nex", null, "Puma", "10")));

    Assert.assertEquals(1, tree(result, "cats.nex", "tree_a").getMatchedByOccurrence());
    Assert.assertEquals(1, tree(result, "cats.nex", "tree_b").getMatchedByOccurrence());
  }

  @Test
  public void otherFileIsNotLinkedTest() {
    List<PhylogeneticTree> result =
        build(
            Collections.singletonList(tip("cats.nex", "tree1", "Puma")),
            Arrays.asList(
                occurrence("1", "dogs.nex", null, "Puma", "10"),
                occurrence("2", null, null, "Puma", "20")));

    PhylogeneticTree tree = tree(result, "cats.nex", "tree1");
    Assert.assertEquals(NO_MATCH, row(tree, "Puma").taxonomy());
    Assert.assertEquals(0, tree.getMatchedByOccurrence());
    Assert.assertEquals(1, tree.getUnmatched());
  }

  @Test
  public void otherFileIsIgnoredTest() {
    List<PhylogeneticTree> result =
        build(
            Collections.singletonList(tip("cats.nex", "tree1", "Puma")),
            Arrays.asList(
                // lower gbifID, but another file
                occurrence("1", "dogs.nex", null, "Puma", "10"),
                occurrence("2", "cats.nex", null, "Puma", "20")));

    PhylogeneticTree tree = tree(result, "cats.nex", "tree1");
    Assert.assertEquals("20", row(tree, "Puma").taxonomy().getTaxonKey());
    Assert.assertEquals(1, tree.getMatchedByOccurrence());
    Assert.assertTrue(tree.getConflicts().isEmpty());
  }

  @Test
  public void tieWithSameTaxonKeyIsNotAConflictTest() {
    List<PhylogeneticTree> result =
        build(
            Collections.singletonList(tip("cats.nex", "tree1", "Puma")),
            Arrays.asList(
                occurrence("1002", "cats.nex", null, "Puma", "10"),
                occurrence("1001", "cats.nex", null, "Puma", "10")));

    PhylogeneticTree tree = tree(result, "cats.nex", "tree1");
    Assert.assertEquals("10", row(tree, "Puma").taxonomy().getTaxonKey());
    Assert.assertTrue(tree.getConflicts().isEmpty());
  }

  @Test
  public void tieWithDifferentTaxonKeysIsAConflictTest() {
    List<PhylogeneticTree> result =
        build(
            Collections.singletonList(tip("cats.nex", "tree1", "Puma")),
            Arrays.asList(
                occurrence("1002", "cats.nex", null, "Puma", "20"),
                // numeric order, not string order: 999 < 1001
                occurrence("999", "cats.nex", null, "Puma", "10"),
                occurrence("1001", "cats.nex", null, "Puma", "10")));

    PhylogeneticTree tree = tree(result, "cats.nex", "tree1");
    Assert.assertEquals("10", row(tree, "Puma").taxonomy().getTaxonKey());
    Assert.assertEquals(
        Collections.singleton(
            "Node 'Puma' in tree 'tree1' is referenced by occurrences with different taxonKeys: "
                + "999 (taxonKey 10), 1001 (taxonKey 10), 1002 (taxonKey 20); using 999"),
        tree.getConflicts());
  }

  @Test
  public void conflictListsTheFirstOccurrencesTest() {
    List<OccurrencePhylogenetic> occurrences = new ArrayList<>();
    for (int i = 1; i <= 25; i++) {
      occurrences.add(
          occurrence(String.valueOf(i), "cats.nex", null, "Puma", i == 1 ? "20" : "10"));
    }

    String conflict =
        tree(
                build(Collections.singletonList(tip("cats.nex", "tree1", "Puma")), occurrences),
                "cats.nex",
                "tree1")
            .getConflicts()
            .iterator()
            .next();
    Assert.assertTrue(conflict.contains("1 (taxonKey 20), 2 (taxonKey 10)"));
    Assert.assertTrue(conflict.contains("10 (taxonKey 10) and 15 more; using 1"));
    Assert.assertFalse(conflict.contains("11 (taxonKey"));
  }

  @Test
  public void treeWithoutLabelledNodesTest() {
    TreeParseResult file =
        TreeParseResult.builder()
            .fileName("cats.nex")
            .treeNames(new ArrayList<>(Arrays.asList("tree_a", "tree_b")))
            .nodes(new ArrayList<>(Collections.singletonList(tip("cats.nex", "tree_a", "Puma"))))
            .build();

    List<PhylogeneticTree> result =
        PhylogeneticTreeBuilder.build(
            Collections.singletonList(file),
            occurrencesOf(List.of()),
            eachLabel(label -> NO_MATCH));

    // tree_b has no labelled nodes, it's still returned, in file order, with no rows
    Assert.assertEquals(2, result.size());
    Assert.assertEquals("tree_a", result.get(0).getTreeName());
    Assert.assertEquals(1, result.get(0).getRows().size());
    Assert.assertEquals("tree_b", result.get(1).getTreeName());
    // the position of the tree in the file
    Assert.assertEquals(1, result.get(1).getIndex());
    Assert.assertTrue(result.get(1).getRows().isEmpty());
  }

  @Test
  public void noLabelledNodesDoesNotReadOccurrencesTest() {
    TreeParseResult invalid = TreeParseResult.builder().fileName("broken.nwk").build();

    List<PhylogeneticTree> result =
        PhylogeneticTreeBuilder.build(
            Collections.singletonList(invalid),
            labels -> {
              throw new AssertionError("Occurrences must not be read without labelled nodes");
            },
            eachLabel(label -> NO_MATCH));

    Assert.assertTrue(result.isEmpty());
  }

  @Test
  public void unmatchedNodeTest() {
    List<PhylogeneticTree> result =
        build(
            Arrays.asList(tip("cats.nex", "tree1", "Puma"), tip("cats.nex", "tree1", "Felis")),
            Collections.singletonList(occurrence("1", "cats.nex", null, "Puma", "10")));

    PhylogeneticTree tree = tree(result, "cats.nex", "tree1");
    // tips keep the order of the tree
    Assert.assertEquals(
        Arrays.asList(
            new NodeRow(
                tip("cats.nex", "tree1", "Puma"), "1", new PhylogenyTaxonomy("name", "10", null)),
            new NodeRow(tip("cats.nex", "tree1", "Felis"), null, NO_MATCH)),
        tree.getRows());
    Assert.assertEquals(1, tree.getMatchedByOccurrence());
    Assert.assertEquals(1, tree.getUnmatched());
  }

  @Test
  public void unlabelledNodesTest() {
    TreeNode support = support("cats.nex", "tree1", "95");
    TreeNode unlabelled = tip("cats.nex", "tree1", null);
    List<Set<String>> calls = new ArrayList<>();

    List<PhylogeneticTree> result =
        PhylogeneticTreeBuilder.build(
            files(support, tip("cats.nex", "tree1", "Puma"), unlabelled),
            occurrencesOf(List.of()),
            labels -> {
              calls.add(labels);
              return eachLabel(label -> NO_MATCH).apply(labels);
            });

    // every node is a row, the unlabelled ones without taxonomy
    PhylogeneticTree tree = tree(result, "cats.nex", "tree1");
    Assert.assertEquals(
        Arrays.asList(
            new NodeRow(support, null, null),
            new NodeRow(tip("cats.nex", "tree1", "Puma"), null, NO_MATCH),
            new NodeRow(unlabelled, null, null)),
        tree.getRows());
    // only labelled nodes are counted and matched
    Assert.assertEquals(1, tree.getUnmatched());
    Assert.assertEquals(List.of(Set.of("Puma")), calls);
  }

  @Test
  public void occurrencesAreReadByFileTreeAndLabelTest() {
    List<Set<NodeLabel>> calls = new ArrayList<>();

    PhylogeneticTreeBuilder.build(
        files(
            tip("cats.nex", "tree1", "Puma"),
            tip("cats.nex", "tree1", "Puma"),
            tip("dogs.nwk", null, "Canis")),
        labels -> {
          calls.add(labels);
          return List.of();
        },
        eachLabel(label -> NO_MATCH));

    // distinct, with the file and tree each occurrence must name
    Assert.assertEquals(
        List.of(
            Set.of(
                new NodeLabel("cats.nex", "tree1", "Puma"),
                new NodeLabel("dogs.nwk", null, "Canis"))),
        calls);
  }

  @Test
  public void onlyUnlabelledNodesDoesNotReadOccurrencesTest() {
    List<PhylogeneticTree> result =
        PhylogeneticTreeBuilder.build(
            files(support("cats.nex", "tree1", "95"), tip("cats.nex", "tree1", null)),
            labels -> {
              throw new AssertionError("Occurrences must not be read without labelled nodes");
            },
            labels -> {
              throw new AssertionError("No labels to match");
            });

    Assert.assertEquals(2, tree(result, "cats.nex", "tree1").getRows().size());
  }

  @Test
  public void repeatedLabelConflictIsReportedOnceTest() {
    List<PhylogeneticTree> result =
        build(
            Arrays.asList(tip("cats.nex", "tree1", "Puma"), tip("cats.nex", "tree1", "Puma")),
            Arrays.asList(
                occurrence("1", "cats.nex", null, "Puma", "10"),
                occurrence("2", "cats.nex", null, "Puma", "20")));

    PhylogeneticTree tree = tree(result, "cats.nex", "tree1");
    // both nodes are linked to the same occurrence
    Assert.assertEquals(2, tree.getMatchedByOccurrence());
    Assert.assertEquals(1, tree.getConflicts().size());
  }

  @Test
  public void internalNodeTest() {
    List<PhylogeneticTree> result =
        build(
            Arrays.asList(
                node("cats.nex", "tree1", "Felidae", NodeType.INTERNAL),
                tip("cats.nex", "tree1", "Puma")),
            Collections.singletonList(occurrence("1", "cats.nex", null, "Felidae", "9703")));

    PhylogeneticTree tree = tree(result, "cats.nex", "tree1");
    Assert.assertEquals(
        Arrays.asList(
            new NodeRow(
                node("cats.nex", "tree1", "Felidae", NodeType.INTERNAL),
                "1",
                new PhylogenyTaxonomy("name", "9703", null)),
            new NodeRow(tip("cats.nex", "tree1", "Puma"), null, NO_MATCH)),
        tree.getRows());
  }

  @Test
  public void notLinkedNodesGetTheTaxonomyOfTheirLabelTest() {
    List<Set<String>> calls = new ArrayList<>();
    Function<Set<String>, Map<String, PhylogenyTaxonomy>> matchLabels =
        labels -> {
          calls.add(labels);
          return eachLabel(
                  label ->
                      label.equals("Felidae")
                          ? new PhylogenyTaxonomy("Felidae", "9703", null)
                          : NO_MATCH)
              .apply(labels);
        };

    List<PhylogeneticTree> result =
        PhylogeneticTreeBuilder.build(
            files(
                node("cats.nex", "tree1", "Felidae", NodeType.INTERNAL),
                tip("cats.nex", "tree1", "Puma"),
                tip("cats.nex", "tree1", "clade_x"),
                node("cats.nex", "tree2", "Felidae", NodeType.INTERNAL)),
            occurrencesOf(
                Collections.singletonList(occurrence("1", "cats.nex", null, "Puma", "10"))),
            matchLabels);

    PhylogeneticTree tree = tree(result, "cats.nex", "tree1");
    Assert.assertEquals(
        Arrays.asList(
            new NodeRow(
                node("cats.nex", "tree1", "Felidae", NodeType.INTERNAL),
                null,
                new PhylogenyTaxonomy("Felidae", "9703", null)),
            new NodeRow(
                tip("cats.nex", "tree1", "Puma"), "1", new PhylogenyTaxonomy("name", "10", null)),
            new NodeRow(tip("cats.nex", "tree1", "clade_x"), null, NO_MATCH)),
        tree.getRows());
    Assert.assertEquals(1, tree.getMatchedByOccurrence());
    Assert.assertEquals(1, tree.getMatchedByTaxonomy());
    Assert.assertEquals(1, tree.getUnmatched());
    // one call, without the referenced labels, and a label in two trees is matched once
    Assert.assertEquals(List.of(Set.of("Felidae", "clade_x")), calls);
  }

  @Test
  public void labelLeftOutByTheMatcherIsUnmatchedTest() {
    List<PhylogeneticTree> result =
        PhylogeneticTreeBuilder.build(
            files(tip("cats.nex", "tree1", "Puma")),
            occurrencesOf(Collections.emptyList()),
            labels -> Map.of());

    PhylogeneticTree tree = tree(result, "cats.nex", "tree1");
    Assert.assertEquals(
        List.of(new NodeRow(tip("cats.nex", "tree1", "Puma"), null, new PhylogenyTaxonomy())),
        tree.getRows());
    Assert.assertEquals(1, tree.getUnmatched());
  }

  @Test
  public void treesWithoutNameOrRepeatedTest() {
    TreeNode unnamed = tip("cats.nwk", null, "Puma");
    TreeNode first = tip("dogs.nex", "a", "Canis");
    TreeNode second = tip("dogs.nex", "a", "Canis");
    List<TreeParseResult> files = files(unnamed, first);
    // a second tree with the same name in dogs.nex
    TreeParseResult dogs = files.get(1);
    dogs.getTreeNames().add("a");
    second.setTreeIndex(1);
    dogs.getNodes().add(second);

    List<PhylogeneticTree> result =
        PhylogeneticTreeBuilder.build(
            files,
            occurrencesOf(
                List.of(
                    // a tree name can't link an unnamed tree, no tree name does
                    occurrence("1", "cats.nwk", "tree1", "Puma", "10"),
                    occurrence("2", "cats.nwk", null, "Puma", "10"),
                    // a repeated name links all its trees
                    occurrence("3", "dogs.nex", "a", "Canis", "20"))),
            eachLabel(label -> NO_MATCH));

    Assert.assertEquals(3, result.size());
    Assert.assertEquals(List.of(0, 0, 1), result.stream().map(PhylogeneticTree::getIndex).toList());
    Assert.assertNull(result.get(0).getTreeName());
    Assert.assertEquals("2", result.get(0).getRows().get(0).gbifId());
    Assert.assertEquals("3", result.get(1).getRows().get(0).gbifId());
    Assert.assertEquals("3", result.get(2).getRows().get(0).gbifId());
  }

  /** Matches with a label matcher that never finds a taxon */
  private static List<PhylogeneticTree> build(
      List<TreeNode> treeNodes, List<OccurrencePhylogenetic> occurrences) {
    return PhylogeneticTreeBuilder.build(
        files(treeNodes), occurrencesOf(occurrences), eachLabel(label -> NO_MATCH));
  }

  /** Matches each label on its own */
  private static Function<Set<String>, Map<String, PhylogenyTaxonomy>> eachLabel(
      Function<String, PhylogenyTaxonomy> matchLabel) {
    return labels -> labels.stream().collect(Collectors.toMap(Function.identity(), matchLabel));
  }

  /** The parsed files of the nodes, with their tree names in the order of the nodes */
  private static List<TreeParseResult> files(TreeNode... nodes) {
    return files(Arrays.asList(nodes));
  }

  private static List<TreeParseResult> files(List<TreeNode> nodes) {
    Map<String, TreeParseResult> files = new LinkedHashMap<>();
    for (TreeNode node : nodes) {
      TreeParseResult file =
          files.computeIfAbsent(
              node.getFileName(), name -> TreeParseResult.builder().fileName(name).build());
      if (!file.getTreeNames().contains(node.getTreeName())) {
        file.getTreeNames().add(node.getTreeName());
      }
      node.setTreeIndex(file.getTreeNames().indexOf(node.getTreeName()));
      file.getNodes().add(node);
    }
    return new ArrayList<>(files.values());
  }

  /** Like the Spark join: the occurrences referencing the given labels */
  private static Function<Set<NodeLabel>, List<OccurrencePhylogenetic>> occurrencesOf(
      List<OccurrencePhylogenetic> occurrences) {
    return labels ->
        occurrences.stream()
            .filter(c -> labels.stream().anyMatch(label -> references(c, label)))
            .toList();
  }

  private static boolean references(OccurrencePhylogenetic occurrence, NodeLabel label) {
    return label.label().equals(occurrence.getTipId())
        && PhylogeneticTreeBuilder.references(occurrence, label.fileName(), label.treeName());
  }

  private static TreeNode tip(String fileName, String treeName, String label) {
    return node(fileName, treeName, label, NodeType.TIP);
  }

  private static TreeNode node(String fileName, String treeName, String label, NodeType type) {
    return TreeNode.builder().fileName(fileName).treeName(treeName).label(label).type(type).build();
  }

  /** An internal node whose label is a support value */
  private static TreeNode support(String fileName, String treeName, String value) {
    TreeNode node = node(fileName, treeName, null, NodeType.INTERNAL);
    node.setSupport(value);
    return node;
  }

  private static OccurrencePhylogenetic occurrence(
      String gbifId, String fileName, String treeName, String tipId, String taxonKey) {
    return OccurrencePhylogenetic.builder()
        .gbifId(gbifId)
        .fileName(fileName)
        .treeName(treeName)
        .tipId(tipId)
        .taxonomy(new PhylogenyTaxonomy("name", taxonKey, null))
        .build();
  }

  private static PhylogeneticTree tree(
      List<PhylogeneticTree> trees, String fileName, String treeName) {
    return trees.stream()
        .filter(t -> t.getFileName().equals(fileName) && t.getTreeName().equals(treeName))
        .findFirst()
        .orElseThrow();
  }

  private static NodeRow row(PhylogeneticTree tree, String label) {
    return tree.getRows().stream()
        .filter(r -> label.equals(r.node().getLabel()))
        .findFirst()
        .orElseThrow();
  }
}
