package org.gbif.pipelines.core.phylogeny;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.NodeType;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.TreeNode;
import org.junit.Assert;
import org.junit.Test;

public class PhylogeneticTreeReaderTest {

  // same shape as the sample file in the test registry: written by the R package ape (TRANSLATE
  // block, '*' default tree, NaN lengths), then '-' replaced by '_' in some exponents (e_05), which
  // makes it invalid
  private static final String SAMPLE_NEXUS =
      "#NEXUS\n"
          + "[R_package APE, Tue Feb 20 12:16:37 2024]\n"
          + "BEGIN TAXA;\n"
          + "\tDIMENSIONS NTAX = 3;\n"
          + "\tTAXLABELS\n"
          + "\t\tFabales_Fabaceae_Paramacrolobium_coeruleum\n"
          + "\t\tLamiales_Lamiaceae_Lavandula_angustifolia\n"
          + "\t\tEphedrales_Ephedraceae_Ephedra_sinica\n"
          + "\t;\n"
          + "END;\n"
          + "BEGIN TREES;\n"
          + "\tTRANSLATE\n"
          + "\t\t1\tFabales_Fabaceae_Paramacrolobium_coeruleum,\n"
          + "\t\t2\tLamiales_Lamiaceae_Lavandula_angustifolia,\n"
          + "\t\t3\tEphedrales_Ephedraceae_Ephedra_sinica\n"
          + "\t;\n"
          + "\tTREE * UNTITLED = [&U] ((1:NaN,2:1.884795486e_05)1/74:0.9067188153,3:NaN);\n"
          + "END;\n";

  @Test
  public void newickTest() {
    TreeParseResult result =
        PhylogeneticTreeReader.read(
            "tree.nwk", "NEWICK", "((Puma_concolor:0.1,Felis_catus:0.2):0.3,Canis_lupus:0.4);");

    Assert.assertTrue(result.isValid());
    Assert.assertEquals(Collections.singletonList(null), result.getTreeNames());
    Assert.assertEquals(
        set("Puma_concolor", "Felis_catus", "Canis_lupus"), labels(result.getNodes(), null));
    Assert.assertTrue(result.getErrors().isEmpty());
    Assert.assertTrue(result.getWarnings().isEmpty());
    result.getNodes().forEach(t -> Assert.assertEquals("tree.nwk", t.getFileName()));
  }

  @Test
  public void allNodesTest() {
    // Felidae and root are names, 0.95 and 88/0.9 are support values, one tip has no label
    TreeParseResult result =
        PhylogeneticTreeReader.read(
            "tree.nwk",
            "NEWICK",
            "(((Puma_concolor:0.1,Felis_catus:0.2)Felidae:0.3,:0.1)0.95:0.2,"
                + "(Canis_lupus:0.4,Vulpes_vulpes:0.5)88/0.9:0.6)root;");

    Assert.assertTrue(result.isValid());
    // id, parentId, label, type, support, in preorder
    Assert.assertEquals(
        Arrays.asList(
            "0,null,root,INTERNAL,null",
            "1,0,null,INTERNAL,0.95",
            "2,1,Felidae,INTERNAL,null",
            "3,2,Puma_concolor,TIP,null",
            "4,2,Felis_catus,TIP,null",
            "5,1,null,TIP,null",
            "6,0,null,INTERNAL,88/0.9",
            "7,6,Canis_lupus,TIP,null",
            "8,6,Vulpes_vulpes,TIP,null"),
        result.getNodes().stream()
            .map(
                n ->
                    String.join(
                        ",",
                        String.valueOf(n.getId()),
                        String.valueOf(n.getParentId()),
                        n.getLabel(),
                        n.getType().name(),
                        n.getSupport()))
            .collect(Collectors.toList()));
  }

  @Test
  public void treeWithoutLabelledNodesTest() {
    // a labelled tree and one with only unlabelled tips and a support value
    String content =
        "#NEXUS\nBEGIN TREES;\n"
            + "\tTREE tree_a = (A:0.1,B:0.2);\n"
            + "\tTREE tree_b = (:0.1,:0.2)0.95;\n"
            + "END;\n";

    TreeParseResult result = PhylogeneticTreeReader.read("cats.nex", "NEXUS", content);

    Assert.assertTrue(result.isValid());
    Assert.assertEquals(Arrays.asList("tree_a", "tree_b"), result.getTreeNames());
    Assert.assertTrue(labels(result.getNodes(), "tree_b").isEmpty());
    // its nodes are still there
    Assert.assertEquals(3, nodes(result.getNodes(), "tree_b").size());
    Assert.assertEquals("0.95", nodes(result.getNodes(), "tree_b").get(0).getSupport());
    Assert.assertEquals(
        Collections.singletonList(
            "Tree 'tree_b' has no labelled nodes, only unlabelled nodes or support values"),
        result.getWarnings());
  }

  @Test
  public void supportValueTest() {
    Assert.assertTrue(PhylogeneticTreeReader.isSupportValue("95"));
    Assert.assertTrue(PhylogeneticTreeReader.isSupportValue("0.95"));
    Assert.assertTrue(PhylogeneticTreeReader.isSupportValue(".95"));
    Assert.assertTrue(PhylogeneticTreeReader.isSupportValue("1e-3"));
    Assert.assertTrue(PhylogeneticTreeReader.isSupportValue("1/74"));
    Assert.assertTrue(PhylogeneticTreeReader.isSupportValue("0.95|88"));
    // missing values
    Assert.assertTrue(PhylogeneticTreeReader.isSupportValue("NA"));
    Assert.assertTrue(PhylogeneticTreeReader.isSupportValue("NA/NA"));
    Assert.assertTrue(PhylogeneticTreeReader.isSupportValue("0.99/-"));
    Assert.assertTrue(PhylogeneticTreeReader.isSupportValue("?"));
    Assert.assertFalse(PhylogeneticTreeReader.isSupportValue("Felidae"));
    Assert.assertFalse(PhylogeneticTreeReader.isSupportValue("clade_1"));
    Assert.assertFalse(PhylogeneticTreeReader.isSupportValue("1a"));
    Assert.assertFalse(PhylogeneticTreeReader.isSupportValue("NAN"));
    Assert.assertFalse(PhylogeneticTreeReader.isSupportValue("Nauclea"));
  }

  @Test
  public void nhxLabelsAreKeptTest() {
    TreeParseResult result =
        PhylogeneticTreeReader.read(
            "tree.nhx",
            "NEWICK",
            "(Homo_sapiens:0.1[&&NHX:S=Human:T=9606],Pan_troglodytes:0.2[&&NHX:S=Chimpanzee:T=9598]);");

    Assert.assertTrue(result.isValid());
    Assert.assertEquals(set("Homo_sapiens", "Pan_troglodytes"), labels(result.getNodes(), null));
  }

  @Test
  public void nexusWithTranslateAndSeveralTreesTest() {
    String content =
        "#NEXUS\n"
            + "BEGIN TREES;\n"
            + "  TRANSLATE\n"
            + "    1 Puma_concolor,\n"
            + "    2 Felis_catus,\n"
            + "    3 Canis_lupus;\n"
            + "  TREE tree_a = ((1:0.1,2:0.2):0.3,3:0.4);\n"
            + "  TREE tree_b = ((1:0.1,3:0.2):0.3,2:0.4);\n"
            + "END;\n";

    TreeParseResult result = PhylogeneticTreeReader.read("cats.nex", "NEXUS", content);

    Assert.assertTrue(result.isValid());
    Assert.assertEquals(Arrays.asList("tree_a", "tree_b"), result.getTreeNames());
    Set<String> expected = set("Puma_concolor", "Felis_catus", "Canis_lupus");
    Assert.assertEquals(expected, labels(result.getNodes(), "tree_a"));
    Assert.assertEquals(expected, labels(result.getNodes(), "tree_b"));
  }

  @Test
  public void nexusInternalLabelsTest() {
    String content =
        "#NEXUS\n"
            + "BEGIN TREES;\n"
            + "  TRANSLATE\n"
            + "    1 Puma_concolor,\n"
            + "    2 Felis_catus,\n"
            + "    3 Canis_lupus;\n"
            + "  TREE tree_a = ((1:0.1,2:0.2)Felidae:0.3,3:0.4)Carnivora;\n"
            + "END;\n";

    TreeParseResult result = PhylogeneticTreeReader.read("cats.nex", "NEXUS", content);

    Assert.assertTrue(result.isValid());
    Assert.assertEquals("Carnivora", result.getNodes().get(0).getLabel());
    Assert.assertEquals("Felidae", result.getNodes().get(1).getLabel());
    Assert.assertEquals(NodeType.INTERNAL, result.getNodes().get(1).getType());
  }

  @Test
  public void exponentUnderscoreIsInvalidTest() {
    TreeParseResult result =
        PhylogeneticTreeReader.read("global_tree_renamed.nex", "NEXUS", SAMPLE_NEXUS);

    // not repaired, as the registry doesn't either
    Assert.assertFalse(result.isValid());
    Assert.assertEquals(1, result.getErrors().size());
    Assert.assertTrue(result.getErrors().get(0).contains("1.884795486e_05"));
    Assert.assertTrue(result.getTreeNames().isEmpty());
    Assert.assertTrue(result.getNodes().isEmpty());
  }

  @Test
  public void nexusWrittenByApeTest() {
    TreeParseResult result =
        PhylogeneticTreeReader.read(
            "global_tree.nex", "NEXUS", SAMPLE_NEXUS.replace("e_05", "e-05"));

    Assert.assertTrue(result.isValid());
    // as the registry lists it, with the '*' that marks the default tree
    Assert.assertEquals(Collections.singletonList("* UNTITLED"), result.getTreeNames());
    Assert.assertEquals(
        set(
            "Fabales_Fabaceae_Paramacrolobium_coeruleum",
            "Lamiales_Lamiaceae_Lavandula_angustifolia",
            "Ephedrales_Ephedraceae_Ephedra_sinica"),
        labels(result.getNodes(), "* UNTITLED"));
  }

  @Test
  public void repeatedTipLabelsAreReportedTest() {
    String content =
        "#NEXUS\n"
            + "BEGIN TREES;\n"
            + "  TREE tree_a = ((Puma_concolor:0.1,Puma_concolor:0.2):0.3,(Canis_lupus:0.4,"
            + "(Canis_lupus:0.5,Canis_lupus:0.6):0.7):0.8);\n"
            + "  TREE tree_b = ((Puma_concolor:0.1,Felis_catus:0.2):0.3,Canis_lupus:0.4);\n"
            + "END;\n";

    TreeParseResult result = PhylogeneticTreeReader.read("cats.nex", "NEXUS", content);

    Assert.assertTrue(result.isValid());
    // every node is kept
    Assert.assertEquals(
        Arrays.asList(
            "Puma_concolor", "Puma_concolor", "Canis_lupus", "Canis_lupus", "Canis_lupus"),
        nodes(result.getNodes(), "tree_a").stream()
            .map(TreeNode::getLabel)
            .filter(Objects::nonNull)
            .collect(Collectors.toList()));
    // the same label in different trees is fine
    Assert.assertEquals(
        set("Puma_concolor", "Felis_catus", "Canis_lupus"), labels(result.getNodes(), "tree_b"));
    Assert.assertEquals(
        Arrays.asList(
            "Node label 'Puma_concolor' appears 2 times in tree 'tree_a'",
            "Node label 'Canis_lupus' appears 3 times in tree 'tree_a'"),
        result.getWarnings());
  }

  @Test
  public void branchLengthsTest() {
    TreeParseResult result =
        PhylogeneticTreeReader.read(
            "tree.nwk", "NEWICK", "((A:0.1,B:1.884795486e-05):0.3,C:NaN,D:0,E);");

    // preorder: root, clade, A, B, C, D, E
    Assert.assertEquals(
        Arrays.asList(null, 0.3, 0.1, 1.884795486e-05, null, 0.0, null),
        result.getNodes().stream().map(TreeNode::getBranchLength).collect(Collectors.toList()));
  }

  /**
   * Forester takes the branch lengths for bootstrap values when every tip has the same length of 10
   * or more, and moves them all, also the internal ones. They are moved back.
   */
  @Test
  public void branchLengthsTakenForBootstrapValuesTest() {
    Assert.assertEquals(
        Arrays.asList(null, 50.0, 50.0), branchLengths("tree.nwk", "NEWICK", "(A:50,B:50);"));
    // preorder: root, clade, A, B, C
    Assert.assertEquals(
        Arrays.asList(null, 3.0, 10.0, 10.0, 10.0),
        branchLengths("tree.nwk", "NEWICK", "((A:10,B:10):3,C:10);"));
    Assert.assertEquals(
        Arrays.asList(null, 3.0, 10.0, 10.0, 10.0),
        branchLengths(
            "tree.nex", "NEXUS", "#NEXUS\nBEGIN TREES;\n  TREE t = ((A:10,B:10):3,C:10);\nEND;\n"));
    // not guessed: different tip lengths, or lengths under 10
    Assert.assertEquals(
        Arrays.asList(null, 50.0, 40.0), branchLengths("tree.nwk", "NEWICK", "(A:50,B:40);"));
    Assert.assertEquals(
        Arrays.asList(null, 5.0, 5.0), branchLengths("tree.nwk", "NEWICK", "(A:5,B:5);"));
    // an internal node without length keeps it that way
    Assert.assertEquals(
        Arrays.asList(null, null, 10.0, 10.0, 10.0),
        branchLengths("tree.nwk", "NEWICK", "((A:10,B:10),C:10);"));
    // NHX bootstrap tags on the tips look like moved lengths, but the root has no confidence
    Assert.assertEquals(
        Arrays.asList(null, null, null),
        branchLengths("tree.nwk", "NEWICK", "(A[&&NHX:B=50],B[&&NHX:B=50]);"));
    // a tree without lengths stays without them
    Assert.assertEquals(
        Arrays.asList(null, null, null), branchLengths("tree.nwk", "NEWICK", "(A,B);"));
  }

  private static List<Double> branchLengths(String fileName, String format, String content) {
    TreeParseResult result = PhylogeneticTreeReader.read(fileName, format, content);
    Assert.assertTrue(result.getErrors().toString(), result.isValid());
    // the lengths are never taken for support values either
    Assert.assertTrue(result.getNodes().stream().allMatch(n -> n.getSupport() == null));
    return result.getNodes().stream().map(TreeNode::getBranchLength).collect(Collectors.toList());
  }

  @Test
  public void nanBranchLengthsAreValidTest() {
    TreeParseResult result =
        PhylogeneticTreeReader.read("tree.nwk", "NEWICK", "((A:NaN,B:NaN):0.1,C:NaN);");

    Assert.assertTrue(result.isValid());
    Assert.assertEquals(set("A", "B", "C"), labels(result.getNodes(), null));
  }

  @Test
  public void unfixableFileIsInvalidTest() {
    TreeParseResult result =
        PhylogeneticTreeReader.read("broken.nwk", "NEWICK", "((A:0.1,B:0.2):0.3,C:0.4;(((");

    Assert.assertFalse(result.isValid());
    Assert.assertTrue(result.getNodes().isEmpty());
    Assert.assertTrue(result.getTreeNames().isEmpty());
    Assert.assertFalse(result.getErrors().isEmpty());
  }

  @Test
  public void emptyFileIsInvalidTest() {
    TreeParseResult result = PhylogeneticTreeReader.read("empty.nwk", "NEWICK", "  ");

    Assert.assertFalse(result.isValid());
    Assert.assertEquals(Collections.singletonList("Empty file"), result.getErrors());
    // the format is supported, the file is empty
    Assert.assertEquals("NEWICK", result.getFormat());
  }

  @Test
  public void formatIsRecordedTest() {
    Assert.assertEquals(
        "NEXUS", PhylogeneticTreeReader.read("a.nex", "NEXUS", SAMPLE_NEXUS).getFormat());
    // case-insensitive
    Assert.assertEquals(
        "NEWICK", PhylogeneticTreeReader.read("a.nwk", " newick ", "(A:0.1,B:0.2);").getFormat());
  }

  @Test
  public void missingFormatIsInvalidTest() {
    TreeParseResult result = PhylogeneticTreeReader.read("a.nwk", null, "(A:0.1,B:0.2);");

    Assert.assertFalse(result.isValid());
    Assert.assertNull(result.getFormat());
    Assert.assertEquals(Collections.singletonList("Unsupported format: null"), result.getErrors());
  }

  @Test
  public void unsupportedFormatIsInvalidTest() {
    TreeParseResult result =
        PhylogeneticTreeReader.read(
            "tree.xml", "PHYLOXML", "<?xml version=\"1.0\"?><phyloxml><phylogeny/></phyloxml>");

    Assert.assertFalse(result.isValid());
    // kept, so the metadata says which format it was
    Assert.assertEquals("PHYLOXML", result.getFormat());
    Assert.assertTrue(result.getNodes().isEmpty());
    Assert.assertEquals(
        Collections.singletonList("Unsupported format: PHYLOXML"), result.getErrors());
  }

  @Test
  public void supportsTest() {
    Assert.assertTrue(PhylogeneticTreeReader.supports("NEXUS"));
    Assert.assertTrue(PhylogeneticTreeReader.supports(" newick "));
    Assert.assertFalse(PhylogeneticTreeReader.supports("PHYLOXML"));
    Assert.assertFalse(PhylogeneticTreeReader.supports(null));
    Assert.assertFalse(PhylogeneticTreeReader.supports(" "));
  }

  @Test
  public void treeNamesAsInTheRegistryTest() {
    // unnamed trees and a repeated name
    String content =
        "#NEXUS\nBEGIN TREES;\n"
            + "  TREE a = (A:0.1,B:0.2);\n"
            + "  TREE a = (C:0.1,D:0.2);\n"
            + "END;\n";

    TreeParseResult nexus = PhylogeneticTreeReader.read("cats.nex", "NEXUS", content);
    TreeParseResult newick =
        PhylogeneticTreeReader.read("cats.nwk", "NEWICK", "(A:0.1,B:0.2);(C:0.1,D:0.2);");

    // not made unique, told apart by their index
    Assert.assertEquals(Arrays.asList("a", "a"), nexus.getTreeNames());
    Assert.assertEquals(Arrays.asList(null, null), newick.getTreeNames());
    Assert.assertEquals(
        Arrays.asList(0, 0, 0, 1, 1, 1),
        newick.getNodes().stream().map(TreeNode::getTreeIndex).toList());
  }

  /** The nodes of the trees with the name, null for unnamed trees */
  private static List<TreeNode> nodes(List<TreeNode> nodes, String treeName) {
    return nodes.stream().filter(t -> Objects.equals(treeName, t.getTreeName())).toList();
  }

  /** The labels of a tree's nodes, without the unlabelled ones */
  private static Set<String> labels(List<TreeNode> nodes, String treeName) {
    return nodes(nodes, treeName).stream()
        .map(TreeNode::getLabel)
        .filter(Objects::nonNull)
        .collect(Collectors.toSet());
  }

  private static Set<String> set(String... values) {
    return new HashSet<>(Arrays.asList(values));
  }
}
