package org.gbif.pipelines.core.phylogeny;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.forester.io.parsers.PhylogenyParser;
import org.forester.io.parsers.nexus.NexusPhylogeniesParser;
import org.forester.io.parsers.nhx.NHXParser;
import org.forester.phylogeny.Phylogeny;
import org.forester.phylogeny.PhylogenyNode;
import org.forester.phylogeny.data.PhylogenyDataUtil;
import org.forester.phylogeny.iterators.PhylogenyNodeIterator;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.NodeType;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.TreeNode;

/**
 * Reads the nodes, tips and internal nodes, of the trees in a tree file, using BioJava's build of
 * forester. The supported formats are the ones in {@link #createParser}.
 *
 * <p>Files that can't be parsed, or whose format isn't supported, are returned as not valid with
 * their errors; this class never throws for malformed content. Files aren't repaired, so a file is
 * valid here when the registry can parse it too.
 *
 * <p>Trees are named as the registry lists them: the name in the file, e.g. {@code * UNTITLED} for
 * Nexus {@code TREE * UNTITLED}, or no name (Newick files, or Nexus trees without one). Trees are
 * told apart by their index, names can repeat.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class PhylogeneticTreeReader {

  // a number, or NA, - or ? when the value is missing
  private static final String SUPPORT_VALUE = "(?:\\d*\\.?\\d+(?:[eE][-+]?\\d+)?|NA|-|\\?)";

  // one or more values separated by '/' or '|', e.g. "0.95", "95", "1e-3", "0.95/88", "NA/NA".
  // The registry has a copy, in DatasetPhylogenyService (gbif/registry, registry-ws), to count the
  // labelled nodes the balancer routes PHYLOGENY runs by. Change both
  private static final Pattern SUPPORT_VALUE_PATTERN =
      Pattern.compile(SUPPORT_VALUE + "(?:[/|]" + SUPPORT_VALUE + ")*");

  /**
   * @param fileName name of the file, as listed by the registry
   * @param format name of the format as reported by the registry, e.g. NEXUS
   * @param content raw content of the file
   */
  public static TreeParseResult read(String fileName, String format, String content) {
    String treeFormat = normalize(format);
    // the format is kept even when it isn't supported, so the metadata says which one it was
    TreeParseResult result =
        TreeParseResult.builder().fileName(fileName).format(treeFormat).build();

    PhylogenyParser parser = createParser(treeFormat);
    if (parser == null) {
      result.getErrors().add("Unsupported format: " + format);
      return result;
    }

    if (content == null || content.trim().isEmpty()) {
      result.getErrors().add("Empty file");
      return result;
    }

    try {
      fillTrees(result, parse(content, parser));
      result.setValid(true);
    } catch (Exception e) {
      result.getErrors().add(errorMessage(e));
    }
    return result;
  }

  /** Whether the format, named as the registry reports it, e.g. NEXUS or newick, can be read */
  public static boolean supports(String format) {
    return createParser(normalize(format)) != null;
  }

  /** Upper case, e.g. NEXUS, or null if there is none */
  private static String normalize(String format) {
    return format == null || format.isBlank() ? null : format.trim().toUpperCase(Locale.ROOT);
  }

  /**
   * A new parser for the format, named as the registry reports it, or null if the format isn't
   * supported. To support a new format, add a case. Parsers must keep tip labels as they are (no
   * underscore replacement, no taxonomy extraction), since labels are matched against the
   * extension's phylogeneticTreeTipID.
   */
  private static PhylogenyParser createParser(String format) {
    if (format == null) {
      return null;
    }
    switch (format) {
      case "NEXUS":
        NexusPhylogeniesParser nexus = new NexusPhylogeniesParser();
        nexus.setTaxonomyExtraction(NHXParser.TAXONOMY_EXTRACTION.NO);
        nexus.setReplaceUnderscores(false);
        return nexus;
      case "NEWICK":
        NHXParser newick = new NHXParser();
        newick.setTaxonomyExtraction(NHXParser.TAXONOMY_EXTRACTION.NO);
        newick.setReplaceUnderscores(false);
        return newick;
      default:
        return null;
    }
  }

  private static Phylogeny[] parse(String content, PhylogenyParser parser) throws Exception {
    // a String source would be taken as a file path
    parser.setSource(new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)));
    Phylogeny[] trees = parser.parse();
    if (trees == null || trees.length == 0) {
      throw new IllegalArgumentException("No trees found");
    }
    for (Phylogeny tree : trees) {
      restoreBranchLengths(tree);
    }
    return trees;
  }

  /**
   * Undoes forester's guess that the branch lengths of a tree are bootstrap values. Its NHXParser,
   * also used for the trees of Nexus files, guesses so when every tip has the same branch length of
   * 10 or more, e.g. {@code (A:50,B:50);}, and then moves the length of every node to a bootstrap
   * confidence and leaves the node without length. The guess can't be switched off (the constant
   * GUESS_IF_SUPPORT_VALUES), so the lengths are moved back.
   *
   * <p>The registry has a copy of this and {@link #isBranchLengthsMovedToConfidences}, in
   * DatasetPhylogenyService (gbif/registry, registry-ws), so it reads the same trees. Change both,
   * and their tests.
   */
  static void restoreBranchLengths(Phylogeny tree) {
    if (!isBranchLengthsMovedToConfidences(tree)) {
      return;
    }
    for (PhylogenyNodeIterator it = tree.iteratorPreorder(); it.hasNext(); ) {
      PhylogenyNode node = it.next();
      if (node.getBranchData().isHasConfidences()) {
        // the root had no length, it gets a confidence without value
        double length = node.getBranchData().getConfidence(0).getValue();
        if (length != PhylogenyDataUtil.BRANCH_LENGTH_DEFAULT) {
          node.setDistanceToParent(length);
        }
        node.getBranchData().getConfidences().clear();
      }
    }
  }

  /**
   * Whether forester moved the branch lengths to confidences: no node has a length, every node has
   * a confidence, and the tips, at least two, have the same one of 10 or more. NHX bootstrap tags
   * (B=) on the tips alone don't look like that, the root has no confidence then.
   */
  private static boolean isBranchLengthsMovedToConfidences(Phylogeny tree) {
    Double tipValue = null;
    int tips = 0;
    for (PhylogenyNodeIterator it = tree.iteratorPreorder(); it.hasNext(); ) {
      PhylogenyNode node = it.next();
      // forester gives every node a confidence, -1024 to those without length
      if (node.getDistanceToParent() != PhylogenyDataUtil.BRANCH_LENGTH_DEFAULT
          || !node.getBranchData().isHasConfidences()) {
        return false;
      }
      if (!node.isExternal()) {
        continue;
      }
      double value = node.getBranchData().getConfidence(0).getValue();
      if (value < 10 || (tipValue != null && value != tipValue)) {
        return false;
      }
      tipValue = value;
      tips++;
    }
    return tips >= 2;
  }

  private static void fillTrees(TreeParseResult result, Phylogeny[] trees) {
    List<String> treeNames = new ArrayList<>();
    List<TreeNode> nodes = new ArrayList<>();
    List<String> warnings = new ArrayList<>();

    for (int i = 0; i < trees.length; i++) {
      String treeName = treeName(trees[i].getName());
      String tree = TreeParseResult.describeTree(i, treeName);
      treeNames.add(treeName);
      // in tree order, so the warnings are too
      Map<String, Integer> labelCounts = new LinkedHashMap<>();
      for (TreeNode node : nodes(trees[i], labelCounts)) {
        node.setFileName(result.getFileName());
        node.setTreeIndex(i);
        node.setTreeName(treeName);
        nodes.add(node);
      }
      if (labelCounts.isEmpty()) {
        warnings.add(
            String.format(
                "Tree %s has no labelled nodes, only unlabelled nodes or support values", tree));
      }
      labelCounts.forEach(
          (label, count) -> {
            if (count > 1) {
              warnings.add(
                  String.format("Node label '%s' appears %d times in tree %s", label, count, tree));
            }
          });
    }

    result.setTreeNames(treeNames);
    result.setNodes(nodes);
    result.setWarnings(warnings);
  }

  /**
   * All nodes of a tree in preorder, with their parent, without file and tree names. The label of
   * an internal node that is a support value goes to {@link TreeNode#getSupport()}. {@code
   * labelCounts} gets how many times each label appears.
   */
  private static List<TreeNode> nodes(Phylogeny tree, Map<String, Integer> labelCounts) {
    List<TreeNode> nodes = new ArrayList<>();
    Map<PhylogenyNode, Integer> ids = new IdentityHashMap<>();
    for (PhylogenyNodeIterator it = tree.iteratorPreorder(); it.hasNext(); ) {
      PhylogenyNode node = it.next();
      ids.put(node, nodes.size());
      TreeNode treeNode =
          TreeNode.builder()
              .id(nodes.size())
              .parentId(node.getParent() == null ? null : ids.get(node.getParent()))
              .branchLength(branchLength(node))
              .type(node.isExternal() ? NodeType.TIP : NodeType.INTERNAL)
              .build();
      setLabel(treeNode, node.getName() == null ? "" : node.getName().trim());
      if (treeNode.getLabel() != null) {
        labelCounts.merge(treeNode.getLabel(), 1, Integer::sum);
      }
      nodes.add(treeNode);
    }
    return nodes;
  }

  /**
   * Length of the branch to the parent, null if the file has none. Forester uses {@link
   * PhylogenyDataUtil#BRANCH_LENGTH_DEFAULT} for a branch without length, and NaN when it's written
   * as NaN. Negative lengths, e.g. from neighbour joining, are kept, except a length of exactly
   * -1024, which can't be told apart from that default.
   */
  private static Double branchLength(PhylogenyNode node) {
    double length = node.getDistanceToParent();
    return length == PhylogenyDataUtil.BRANCH_LENGTH_DEFAULT || !Double.isFinite(length)
        ? null
        : length;
  }

  /** Sets the label of a node, or its support value. A blank label is no label. */
  private static void setLabel(TreeNode node, String label) {
    if (label.isEmpty()) {
      return;
    }
    if (node.getType() == NodeType.INTERNAL && isSupportValue(label)) {
      node.setSupport(label);
    } else {
      node.setLabel(label);
    }
  }

  /**
   * Whether the label of an internal node is a support value (bootstrap or posterior probability)
   * rather than a name, e.g. {@code 95}, {@code 0.95}, {@code 1e-3}, {@code 0.95/88} or {@code
   * NA/NA} (missing values).
   */
  static boolean isSupportValue(String label) {
    return SUPPORT_VALUE_PATTERN.matcher(label).matches();
  }

  /** The name as in the file, as the registry lists it, or null if it has none */
  private static String treeName(String name) {
    return name == null || name.isBlank() ? null : name.trim();
  }

  private static String errorMessage(Exception e) {
    return e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
  }
}
