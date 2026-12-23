package org.gbif.pipelines.core.phylogeny;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.LabelledNode;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.LinkedTrees;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.NodeLink;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.NodeRow;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.NumberedTrees;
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
    List<TestTree> result =
        build(
            Arrays.asList(tip("cats.nex", "tree_a", "Puma"), tip("cats.nex", "tree_b", "Puma")),
            Collections.singletonList(occurrence("1", "cats.nex", "tree_a", "Puma", "10")));

    TestTree treeA = tree(result, "cats.nex", "tree_a");
    Assert.assertEquals("10", row(treeA, "Puma").taxonomy().getTaxonKey());
    Assert.assertEquals(1, treeA.getMatchedByOccurrence());

    // the occurrence names tree_a, so in tree_b the label is matched instead
    TestTree treeB = tree(result, "cats.nex", "tree_b");
    Assert.assertEquals(NO_MATCH, row(treeB, "Puma").taxonomy());
    Assert.assertEquals(0, treeB.getMatchedByOccurrence());
    Assert.assertEquals(1, treeB.getUnmatched());
  }

  @Test
  public void emptyTreeNameLinksEveryTreeOfTheFileTest() {
    List<TestTree> result =
        build(
            Arrays.asList(tip("cats.nex", "tree_a", "Puma"), tip("cats.nex", "tree_b", "Puma")),
            Collections.singletonList(occurrence("1", "cats.nex", null, "Puma", "10")));

    Assert.assertEquals(1, tree(result, "cats.nex", "tree_a").getMatchedByOccurrence());
    Assert.assertEquals(1, tree(result, "cats.nex", "tree_b").getMatchedByOccurrence());
  }

  @Test
  public void otherFileIsNotLinkedTest() {
    List<TestTree> result =
        build(
            Collections.singletonList(tip("cats.nex", "tree1", "Puma")),
            Arrays.asList(
                occurrence("1", "dogs.nex", null, "Puma", "10"),
                occurrence("2", null, null, "Puma", "20")));

    TestTree tree = tree(result, "cats.nex", "tree1");
    Assert.assertEquals(NO_MATCH, row(tree, "Puma").taxonomy());
    Assert.assertEquals(0, tree.getMatchedByOccurrence());
    Assert.assertEquals(1, tree.getUnmatched());
  }

  @Test
  public void otherFileIsIgnoredTest() {
    List<TestTree> result =
        build(
            Collections.singletonList(tip("cats.nex", "tree1", "Puma")),
            Arrays.asList(
                // lower gbifID, but another file
                occurrence("1", "dogs.nex", null, "Puma", "10"),
                occurrence("2", "cats.nex", null, "Puma", "20")));

    TestTree tree = tree(result, "cats.nex", "tree1");
    Assert.assertEquals("20", row(tree, "Puma").taxonomy().getTaxonKey());
    Assert.assertEquals(1, tree.getMatchedByOccurrence());
    Assert.assertTrue(tree.getConflicts().isEmpty());
  }

  @Test
  public void tieWithSameTaxonKeyIsNotAConflictTest() {
    List<TestTree> result =
        build(
            Collections.singletonList(tip("cats.nex", "tree1", "Puma")),
            Arrays.asList(
                occurrence("1002", "cats.nex", null, "Puma", "10"),
                occurrence("1001", "cats.nex", null, "Puma", "10")));

    TestTree tree = tree(result, "cats.nex", "tree1");
    Assert.assertEquals("10", row(tree, "Puma").taxonomy().getTaxonKey());
    Assert.assertTrue(tree.getConflicts().isEmpty());
  }

  @Test
  public void tieWithDifferentTaxonKeysIsAConflictTest() {
    List<TestTree> result =
        build(
            Collections.singletonList(tip("cats.nex", "tree1", "Puma")),
            Arrays.asList(
                occurrence("1002", "cats.nex", null, "Puma", "20"),
                // numeric order, not string order: 999 < 1001
                occurrence("999", "cats.nex", null, "Puma", "10"),
                occurrence("1001", "cats.nex", null, "Puma", "10")));

    TestTree tree = tree(result, "cats.nex", "tree1");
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

    List<TestTree> result =
        build(Collections.singletonList(file), List.of(), eachLabel(label -> NO_MATCH));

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
  public void noLabelledNodesDoesNotLinkTest() {
    TreeParseResult invalid = TreeParseResult.builder().fileName("broken.nwk").build();

    LinkedTrees linked = link(Collections.singletonList(invalid), NOT_LINKED);

    Assert.assertTrue(linked.getTrees().isEmpty());
  }

  @Test
  public void unmatchedNodeTest() {
    List<TestTree> result =
        build(
            Arrays.asList(tip("cats.nex", "tree1", "Puma"), tip("cats.nex", "tree1", "Felis")),
            Collections.singletonList(occurrence("1", "cats.nex", null, "Puma", "10")));

    TestTree tree = tree(result, "cats.nex", "tree1");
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

    List<TestTree> result =
        build(
            files(support, tip("cats.nex", "tree1", "Puma"), unlabelled),
            List.of(),
            labels -> {
              calls.add(labels);
              return eachLabel(label -> NO_MATCH).apply(labels);
            });

    // every node is a row, the unlabelled ones without taxonomy
    TestTree tree = tree(result, "cats.nex", "tree1");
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
  public void labelledNodesTest() {
    List<List<LabelledNode>> calls = new ArrayList<>();

    link(
        files(
            tip("cats.nex", "tree1", "Puma"),
            support("cats.nex", "tree1", "95"),
            tip("cats.nex", "tree1", "Puma"),
            tip("dogs.nwk", null, "Canis")),
        nodes -> {
          List<LabelledNode> labelled = new ArrayList<>();
          nodes.forEach(labelled::add);
          calls.add(labelled);
          return Collections.emptyIterator();
        });

    // once, each labelled node with its position and what an occurrence must name
    Assert.assertEquals(
        List.of(
            List.of(
                new LabelledNode(0, "cats.nex", 0, "tree1", "Puma"),
                new LabelledNode(2, "cats.nex", 0, "tree1", "Puma"),
                new LabelledNode(3, "dogs.nwk", 0, null, "Canis"))),
        calls);
  }

  @Test
  public void onlyUnlabelledNodesDoesNotLinkTest() {
    LinkedTrees linked =
        link(files(support("cats.nex", "tree1", "95"), tip("cats.nex", "tree1", null)), NOT_LINKED);

    Assert.assertEquals(2, rows(linked, linked.getTrees().get(0)).size());
  }

  @Test
  public void repeatedLabelConflictIsReportedOnceTest() {
    List<TestTree> result =
        build(
            Arrays.asList(tip("cats.nex", "tree1", "Puma"), tip("cats.nex", "tree1", "Puma")),
            Arrays.asList(
                occurrence("1", "cats.nex", null, "Puma", "10"),
                occurrence("2", "cats.nex", null, "Puma", "20")));

    TestTree tree = tree(result, "cats.nex", "tree1");
    // both nodes are linked to the same occurrence
    Assert.assertEquals(2, tree.getMatchedByOccurrence());
    Assert.assertEquals(1, tree.getConflicts().size());
  }

  @Test
  public void internalNodeTest() {
    List<TestTree> result =
        build(
            Arrays.asList(
                node("cats.nex", "tree1", "Felidae", NodeType.INTERNAL),
                tip("cats.nex", "tree1", "Puma")),
            Collections.singletonList(occurrence("1", "cats.nex", null, "Felidae", "9703")));

    TestTree tree = tree(result, "cats.nex", "tree1");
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

    List<TestTree> result =
        build(
            files(
                node("cats.nex", "tree1", "Felidae", NodeType.INTERNAL),
                tip("cats.nex", "tree1", "Puma"),
                tip("cats.nex", "tree1", "clade_x"),
                node("cats.nex", "tree2", "Felidae", NodeType.INTERNAL)),
            Collections.singletonList(occurrence("1", "cats.nex", null, "Puma", "10")),
            matchLabels);

    TestTree tree = tree(result, "cats.nex", "tree1");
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
    List<TestTree> result =
        build(files(tip("cats.nex", "tree1", "Puma")), List.of(), labels -> Map.of());

    TestTree tree = tree(result, "cats.nex", "tree1");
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

    List<TestTree> result =
        build(
            files,
            List.of(
                // a tree name can't link an unnamed tree, no tree name does
                occurrence("1", "cats.nwk", "tree1", "Puma", "10"),
                occurrence("2", "cats.nwk", null, "Puma", "10"),
                // a repeated name links all its trees
                occurrence("3", "dogs.nex", "a", "Canis", "20")),
            eachLabel(label -> NO_MATCH));

    Assert.assertEquals(3, result.size());
    Assert.assertEquals(List.of(0, 0, 1), result.stream().map(TestTree::getIndex).toList());
    Assert.assertNull(result.get(0).getTreeName());
    Assert.assertEquals("2", result.get(0).getRows().get(0).gbifId());
    Assert.assertEquals("3", result.get(1).getRows().get(0).gbifId());
    Assert.assertEquals("3", result.get(2).getRows().get(0).gbifId());
  }

  @Test
  public void countsTest() {
    List<TestTree> result =
        build(
            files(
                node("cats.nex", "tree1", "Felidae", NodeType.INTERNAL),
                tip("cats.nex", "tree1", "Puma"),
                tip("cats.nex", "tree1", null)),
            List.of(),
            eachLabel(label -> NO_MATCH));

    PhylogeneticTree tree = tree(result, "cats.nex", "tree1").tree();
    Assert.assertEquals(2, tree.getTips());
    Assert.assertEquals(1, tree.getInternalNodes());
    Assert.assertEquals(3, tree.getNodes());
  }

  @Test
  public void linksAreReadAsTheRowsAreTest() {
    List<List<Integer>> calls = new ArrayList<>();
    LinkedTrees linked =
        link(
            files(
                tip("cats.nex", "tree1", "Puma"),
                tip("cats.nex", "tree2", "Felis"),
                tip("cats.nex", "tree1", "Lynx")),
            nodes -> {
              List<Integer> positions = new ArrayList<>();
              nodes.forEach(node -> positions.add(node.position()));
              calls.add(positions);
              return List.of(
                      new NodeLink(0, null, new PhylogenyTaxonomy("Puma", "1", null), null),
                      new NodeLink(2, "7", new PhylogenyTaxonomy("Felis", "3", null), "conflict"))
                  .iterator();
            });

    // positions in the order the rows are read: tree by tree, each in tree order
    Assert.assertEquals(List.of(List.of(0, 1, 2)), calls);
    PhylogeneticTree tree1 = linked.getTrees().get(0);
    List<NodeRow> rows = rows(linked, tree1);
    Assert.assertEquals("1", rows.get(0).taxonomy().getTaxonKey());
    // left out by the matcher
    Assert.assertEquals(new PhylogenyTaxonomy(), rows.get(1).taxonomy());
    Assert.assertEquals(1, tree1.getMatchedByTaxonomy());
    Assert.assertEquals(1, tree1.getUnmatched());
    // linked to an occurrence, with its conflict
    PhylogeneticTree tree2 = linked.getTrees().get(1);
    NodeRow felis = linked.rows(tree2).next();
    Assert.assertEquals("7", felis.gbifId());
    Assert.assertEquals("3", felis.taxonomy().getTaxonKey());
    Assert.assertEquals(1, tree2.getMatchedByOccurrence());
    Assert.assertEquals(Set.of("conflict"), tree2.getConflicts());
  }

  @Test
  public void rowsMustBeReadInOrderTest() {
    LinkedTrees linked =
        link(
            files(tip("cats.nex", "tree1", "Puma"), tip("cats.nex", "tree2", "Felis")),
            linker(List.of(), eachLabel(label -> NO_MATCH)));

    PhylogeneticTree tree2 = linked.getTrees().get(1);
    Assert.assertThrows(IllegalStateException.class, () -> linked.rows(tree2));
    linked.rows(linked.getTrees().get(0));
    linked.rows(tree2);
    Assert.assertThrows(IllegalStateException.class, () -> linked.rows(tree2));
  }

  private static final Function<Iterable<LabelledNode>, Iterator<NodeLink>> NOT_LINKED =
      nodes -> {
        throw new AssertionError("Nothing to link without labelled nodes");
      };

  /** Like the Spark job: numbers the nodes, and links them only if any is labelled */
  private static LinkedTrees link(
      List<TreeParseResult> files, Function<Iterable<LabelledNode>, Iterator<NodeLink>> linker) {
    NumberedTrees numbered = PhylogeneticTreeBuilder.numberNodes(files);
    return numbered.withLinks(
        numbered.hasLabelledNodes()
            ? linker.apply(numbered.labelledNodes())
            : Collections.emptyIterator());
  }

  /** Links the nodes, and reads the rows of every tree, in order */
  private static List<TestTree> build(
      List<TreeParseResult> files,
      List<OccurrencePhylogenetic> occurrences,
      Function<Set<String>, Map<String, PhylogenyTaxonomy>> matchLabels) {
    LinkedTrees linked = link(files, linker(occurrences, matchLabels));
    List<TestTree> trees = new ArrayList<>();
    for (PhylogeneticTree tree : linked.getTrees()) {
      trees.add(new TestTree(tree, rows(linked, tree)));
    }
    return trees;
  }

  private static List<NodeRow> rows(LinkedTrees linked, PhylogeneticTree tree) {
    List<NodeRow> rows = new ArrayList<>();
    linked.rows(tree).forEachRemaining(rows::add);
    return rows;
  }

  /**
   * Like the Spark job: each node linked to the occurrences referencing it, and the labels of the
   * others matched, each distinct label once, in one call, not made when every node is linked. The
   * links in the order of the nodes, a label left out of the map is left out of the links.
   */
  private static Function<Iterable<LabelledNode>, Iterator<NodeLink>> linker(
      List<OccurrencePhylogenetic> occurrences,
      Function<Set<String>, Map<String, PhylogenyTaxonomy>> matchLabels) {
    return nodes -> {
      List<NodeLink> links = new ArrayList<>();
      List<LabelledNode> toMatch = new ArrayList<>();
      for (LabelledNode node : nodes) {
        List<OccurrencePhylogenetic> referencing =
            occurrences.stream()
                .filter(
                    occurrence ->
                        node.label().equals(occurrence.getTipId())
                            && PhylogeneticTreeBuilder.references(
                                occurrence, node.fileName(), node.treeName()))
                .toList();
        if (referencing.isEmpty()) {
          toMatch.add(node);
        } else {
          links.add(PhylogeneticTreeBuilder.chooseOccurrence(node, referencing));
        }
      }
      if (!toMatch.isEmpty()) {
        Map<String, PhylogenyTaxonomy> taxonomies =
            matchLabels.apply(
                toMatch.stream().map(LabelledNode::label).collect(Collectors.toSet()));
        toMatch.stream()
            .filter(node -> taxonomies.containsKey(node.label()))
            .forEach(
                node ->
                    links.add(
                        new NodeLink(node.position(), null, taxonomies.get(node.label()), null)));
      }
      links.sort(Comparator.comparingInt(NodeLink::position));
      return links.iterator();
    };
  }

  /** A tree with its rows */
  private record TestTree(PhylogeneticTree tree, List<NodeRow> getRows) {
    String getFileName() {
      return tree.getFileName();
    }

    String getTreeName() {
      return tree.getTreeName();
    }

    int getIndex() {
      return tree.getIndex();
    }

    long getMatchedByOccurrence() {
      return tree.getMatchedByOccurrence();
    }

    long getMatchedByTaxonomy() {
      return tree.getMatchedByTaxonomy();
    }

    long getUnmatched() {
      return tree.getUnmatched();
    }

    Set<String> getConflicts() {
      return tree.getConflicts();
    }
  }

  /** Matches with a label matcher that never finds a taxon */
  private static List<TestTree> build(
      List<TreeNode> treeNodes, List<OccurrencePhylogenetic> occurrences) {
    return build(files(treeNodes), occurrences, eachLabel(label -> NO_MATCH));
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
    // tree by tree, as the reader gives them; a stable sort keeps each tree's nodes in order
    files
        .values()
        .forEach(file -> file.getNodes().sort(Comparator.comparingInt(TreeNode::getTreeIndex)));
    return new ArrayList<>(files.values());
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

  private static TestTree tree(List<TestTree> trees, String fileName, String treeName) {
    return trees.stream()
        .filter(t -> t.getFileName().equals(fileName) && t.getTreeName().equals(treeName))
        .findFirst()
        .orElseThrow();
  }

  private static NodeRow row(TestTree tree, String label) {
    return tree.getRows().stream()
        .filter(r -> label.equals(r.node().getLabel()))
        .findFirst()
        .orElseThrow();
  }
}
