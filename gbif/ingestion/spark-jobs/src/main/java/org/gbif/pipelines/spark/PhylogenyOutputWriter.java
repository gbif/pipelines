/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.gbif.pipelines.spark;

import static org.gbif.pipelines.spark.Directories.PHYLOGENETICS;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.GZIPOutputStream;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.LinkedTrees;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.NodeRow;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.PhylogeneticTree;
import org.gbif.pipelines.core.phylogeny.PhylogenyFileMetadata;
import org.gbif.pipelines.core.phylogeny.PhylogenyFileMetadata.TreeSummary;
import org.gbif.pipelines.core.phylogeny.PhylogenyTaxonomy;
import org.gbif.pipelines.core.phylogeny.TreeParseResult;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.TreeNode;
import org.gbif.pipelines.spark.util.MapperUtil;

/**
 * Writes the output of {@link PhylogeneticTreePipeline}, through Hadoop's file system: HDFS in the
 * cluster, where the registry reads it to serve the files, or the local one in tests, see {@link
 * #fileSystem}. One folder per dataset, outside the attempts, so the trees are kept while the
 * attempts come and go, and are replaced by each run, whichever attempt it reads:
 *
 * <pre>
 * {outputPath}/{datasetKey}/
 *   {attempt}/            the interpretation's output, simple_occurrence...
 *   phylogenetics/        complete trees, only ever renamed into place
 *     global_tree.nex/
 *       0.csv.gz          the full CSV of each tree in the file, named by its position, as the registry's index
 *       0_simplified.csv.gz  only the taxonomy of each node
 *       metadata.json     status of the file, warnings and counts, the attempt it was built from
 * </pre>
 *
 * <p>Folder names are file names made safe as path segments, and unique: {@code my tree.nex} and
 * {@code my_tree.nex} would both be {@code my_tree.nex}, so the second one written becomes {@code
 * my_tree.nex_2}. The metadata has the actual name ({@code directory}).
 *
 * <p>The files are written to {@code phylogenetics_tmp} and moved to {@code phylogenetics} when
 * they are all written, see {@link #complete}, so a run doesn't remove the trees being served until
 * the new ones are ready. Runs of the same dataset mustn't overlap: they share {@code
 * phylogenetics_tmp}.
 *
 * <p>The CSVs are gzipped, the registry serves them compressed. The full CSV has one row per node
 * in tree order (preorder), so the tree can be drawn from it with {@code nodeId} and {@code
 * parentId}; a tip is a node that is no other node's parent. {@code branchLength} is the length of
 * the branch to the parent as in the file, empty when the file has none. A support value written as
 * the label of an internal node is in {@code support}, and the node has no taxonomy. The gbifId is
 * the occurrence the taxonomy comes from, empty when it comes from the node label. A node with a
 * label or an occurrence but no taxonKey matched no taxon: TAXON_MATCH_NONE isn't written, as it
 * can be inferred, the other issues are:
 *
 * <pre>
 * nodeId,parentId,label,branchLength,support,gbifId,scientificName,taxonKey,matchIssues
 * 0,,Felidae,,,,Felidae,9703,
 * 1,0,,0.3,95,,,,
 * 2,1,Puma_concolor,0.1,,1001,"Puma concolor (Linnaeus, 1771)",2435099,
 * 3,1,clade_x,0.000018,,,,,
 * 4,0,,0.4,,,,,
 * </pre>
 *
 * <p>The simplified CSV has the same rows with only the taxonomy, for clients that read the
 * structure from the tree file:
 *
 * <pre>
 * nodeId,taxonKey,scientificName,gbifId,matchIssues
 * 0,9703,Felidae,,
 * 1,,,,
 * 2,2435099,"Puma concolor (Linnaeus, 1771)",1001,
 * 3,,,,
 * 4,,,,
 * </pre>
 */
@Slf4j
class PhylogenyOutputWriter {

  static final String METADATA_FILENAME = "metadata.json";

  static final String CSV_HEADER =
      "nodeId,parentId,label,branchLength,support,gbifId,scientificName,taxonKey,matchIssues";

  static final String SIMPLIFIED_CSV_HEADER = "nodeId,taxonKey,scientificName,gbifId,matchIssues";

  /** Not written: a node with a label or an occurrence but no taxonKey matched no taxon */
  static final String NO_MATCH_ISSUE = "TAXON_MATCH_NONE";

  /** Separator of the match issues, as in {@link PhylogenyTaxonomy#getMatchIssues()} */
  private static final String ISSUE_SEPARATOR = "|";

  /** Conflicts listed in the metadata of a file, the count in the tree summaries is always exact */
  static final int MAX_CONFLICTS_LISTED = 100;

  /** Characters that make a CSV value need quotes, see {@link #csvValue} */
  private static final Pattern NEEDS_QUOTES = Pattern.compile("[,\"\r\n]");

  /** Characters not allowed in a folder or CSV name, see {@link #safeName} */
  private static final Pattern UNSAFE_CHARACTERS = Pattern.compile("[^A-Za-z0-9._-]");

  private static final int GZIP_BUFFER_SIZE = 64 * 1024;

  /** Folder the trees are written to before they are complete */
  static final String PHYLOGENETICS_TMP = PHYLOGENETICS + "_tmp";

  /** Previous trees while a run replaces them, see {@link #complete} */
  static final String PHYLOGENETICS_OLD = PHYLOGENETICS + "_old";

  private final FileSystem fs;
  private final Path treesDir;
  private final Path tmpDir;
  private final Path oldDir;
  private final String datasetKey;
  private final int attempt;

  /** Folder names used by the files written so far */
  private final Set<String> directories = new HashSet<>();

  /**
   * Starts in an empty temporary folder, removing what a failed run left.
   *
   * @param fs the file system of the output path, see {@link #fileSystem}
   * @param attempt the attempt the trees are built from, written to the metadata
   */
  PhylogenyOutputWriter(FileSystem fs, String outputPath, String datasetKey, int attempt)
      throws IOException {
    Path datasetDir = datasetDir(outputPath, datasetKey);
    this.fs = fs;
    this.treesDir = new Path(datasetDir, PHYLOGENETICS);
    this.tmpDir = new Path(datasetDir, PHYLOGENETICS_TMP);
    this.oldDir = new Path(datasetDir, PHYLOGENETICS_OLD);
    this.datasetKey = datasetKey;
    this.attempt = attempt;
    fs.delete(tmpDir, true);
  }

  /**
   * The file system of the output path: HDFS for {@code hdfs://...}, the local one for {@code
   * file:///...}, and the default one of the configuration, HDFS in the cluster, for a path without
   * scheme. The local one is used without checksums, so no {@code .crc} file is written next to
   * each CSV.
   */
  static FileSystem fileSystem(String outputPath, Configuration conf) throws IOException {
    FileSystem fs = new Path(outputPath).getFileSystem(conf);
    return fs instanceof LocalFileSystem local ? local.getRawFileSystem() : fs;
  }

  private static Path datasetDir(String outputPath, String datasetKey) {
    return new Path(outputPath, datasetKey);
  }

  /**
   * Writes the CSVs of each tree of a published file, then the file's metadata.
   *
   * @param rows the rows of a tree, read once, in the order of the trees, see {@link
   *     LinkedTrees#rows}: its counts are complete once they are read
   */
  void write(
      TreeParseResult file,
      List<PhylogeneticTree> trees,
      Function<PhylogeneticTree, Iterator<NodeRow>> rows)
      throws IOException {
    String directory = uniqueName(file.getFileName(), directories);
    Path dir = new Path(tmpDir, directory);
    fs.mkdirs(dir);
    PhylogenyFileMetadata metadata =
        PhylogenyFileMetadata.builder()
            .datasetKey(datasetKey)
            .attempt(attempt)
            .fileName(file.getFileName())
            .directory(directory)
            .format(file.getFormat())
            .valid(file.isValid())
            .warnings(fileWarnings(file))
            .created(Instant.now().toString())
            .build();

    List<String> conflicts = new ArrayList<>();
    for (PhylogeneticTree tree : trees) {
      String csv = tree.getIndex() + ".csv.gz";
      String simplifiedCsv = tree.getIndex() + "_simplified.csv.gz";
      writeCsvs(new Path(dir, csv), new Path(dir, simplifiedCsv), rows.apply(tree));
      metadata.getTrees().add(summary(tree, csv, simplifiedCsv));
      conflicts.addAll(tree.getConflicts());
    }
    metadata.getWarnings().addAll(listed(conflicts));

    writeMetadata(dir, metadata);
  }

  /**
   * Replaces the previous trees with the ones written, so a run doesn't leave behind the CSVs of
   * trees that are gone. A folder with content can't be replaced in one rename, so the previous
   * trees are renamed away, the new ones renamed in, and only then the previous deleted: the {@code
   * phylogenetics} folder, when it exists, always has complete trees, so it needs no {@code
   * _SUCCESS} marker.
   */
  void complete() throws IOException {
    fs.mkdirs(tmpDir);
    // a rename onto an existing folder moves the folder inside it, so the target never exists
    fs.delete(oldDir, true);
    if (fs.exists(treesDir)) {
      rename(treesDir, oldDir);
    }
    rename(tmpDir, treesDir);
    fs.delete(oldDir, true);
  }

  /** Hadoop reports a failed rename by returning false, not by throwing */
  private void rename(Path from, Path to) throws IOException {
    if (!fs.rename(from, to)) {
      throw new IOException("Can't rename " + from + " to " + to);
    }
  }

  /** Deletes the trees of a dataset that doesn't publish any anymore, so they can't be served. */
  static void deleteAllTrees(FileSystem fs, String outputPath, String datasetKey)
      throws IOException {
    Path datasetDir = datasetDir(outputPath, datasetKey);
    for (String name : List.of(PHYLOGENETICS, PHYLOGENETICS_TMP, PHYLOGENETICS_OLD)) {
      Path dir = new Path(datasetDir, name);
      if (fs.delete(dir, true)) {
        log.info("Deleted the phylogenetic trees in {}", dir);
      }
    }
  }

  private static List<String> fileWarnings(TreeParseResult file) {
    List<String> warnings = new ArrayList<>();
    if (!file.isValid()) {
      file.getErrors().forEach(error -> warnings.add("File skipped: " + error));
    }
    warnings.addAll(file.getWarnings());
    return warnings;
  }

  /** Conflicts are warnings too, but only the first ones are listed as there can be thousands. */
  private static List<String> listed(List<String> conflicts) {
    List<String> listed =
        new ArrayList<>(conflicts.subList(0, Math.min(conflicts.size(), MAX_CONFLICTS_LISTED)));
    if (conflicts.size() > MAX_CONFLICTS_LISTED) {
      listed.add(
          String.format("... and %d more conflicts", conflicts.size() - MAX_CONFLICTS_LISTED));
    }
    return listed;
  }

  private static TreeSummary summary(PhylogeneticTree tree, String csv, String simplifiedCsv) {
    return TreeSummary.builder()
        .index(tree.getIndex())
        .treeName(tree.getTreeName())
        .csv(csv)
        .simplifiedCsv(simplifiedCsv)
        .tips(tree.getTips())
        .internalNodes(tree.getInternalNodes())
        .matchedByOccurrence(tree.getMatchedByOccurrence())
        .matchedByTaxonomy(tree.getMatchedByTaxonomy())
        .unmatched(tree.getUnmatched())
        .conflicts(tree.getConflicts().size())
        .build();
  }

  /** Writes the full and the simplified gzipped CSVs of a tree, a line per row, in one pass */
  private void writeCsvs(Path csv, Path simplifiedCsv, Iterator<NodeRow> rows) throws IOException {
    try (Writer full = gzipWriter(csv);
        Writer simplified = gzipWriter(simplifiedCsv)) {
      full.write(CSV_HEADER + "\n");
      simplified.write(SIMPLIFIED_CSV_HEADER + "\n");
      while (rows.hasNext()) {
        NodeRow row = rows.next();
        full.write(csvLine(row) + "\n");
        simplified.write(simplifiedCsvLine(row) + "\n");
      }
    }
  }

  private Writer gzipWriter(Path path) throws IOException {
    return new BufferedWriter(
        new OutputStreamWriter(
            new GZIPOutputStream(fs.create(path, false), GZIP_BUFFER_SIZE),
            StandardCharsets.UTF_8));
  }

  /** E.g. {@code 2,1,Puma_concolor,0.1,,1001,"Puma concolor (Linnaeus, 1771)",2435099,} */
  static String csvLine(NodeRow row) {
    TreeNode node = row.node();
    PhylogenyTaxonomy taxonomy = taxonomy(row);
    return csvLine(
        String.valueOf(node.getId()),
        node.getParentId() == null ? null : String.valueOf(node.getParentId()),
        node.getLabel(),
        branchLength(node.getBranchLength()),
        node.getSupport(),
        row.gbifId(),
        taxonomy.getScientificName(),
        taxonomy.getTaxonKey(),
        written(taxonomy.getMatchIssues()));
  }

  /** E.g. {@code 2,2435099,"Puma concolor (Linnaeus, 1771)",1001,} */
  static String simplifiedCsvLine(NodeRow row) {
    PhylogenyTaxonomy taxonomy = taxonomy(row);
    return csvLine(
        String.valueOf(row.node().getId()),
        taxonomy.getTaxonKey(),
        taxonomy.getScientificName(),
        row.gbifId(),
        written(taxonomy.getMatchIssues()));
  }

  private static PhylogenyTaxonomy taxonomy(NodeRow row) {
    return row.taxonomy() == null ? new PhylogenyTaxonomy() : row.taxonomy();
  }

  private static String csvLine(String... values) {
    return String.join(",", Stream.of(values).map(PhylogenyOutputWriter::csvValue).toList());
  }

  /**
   * The match issues as written: without {@link #NO_MATCH_ISSUE}, which can be inferred. Null if
   * there are no others.
   */
  static String written(String issues) {
    if (issues == null) {
      return null;
    }
    String written =
        Stream.of(issues.split(Pattern.quote(ISSUE_SEPARATOR)))
            .filter(issue -> !issue.isBlank() && !issue.equals(NO_MATCH_ISSUE))
            .collect(Collectors.joining(ISSUE_SEPARATOR));
    return written.isEmpty() ? null : written;
  }

  /**
   * A branch length as a plain decimal, without exponent or trailing zeros, e.g. {@code 0.000018}
   * rather than {@code 1.8E-5}, so any CSV reader takes it as a number. Null when there's none.
   */
  static String branchLength(Double length) {
    return length == null ? null : BigDecimal.valueOf(length).stripTrailingZeros().toPlainString();
  }

  /** Writes the metadata and logs its warnings and tree summaries. */
  private void writeMetadata(Path dir, PhylogenyFileMetadata metadata) throws IOException {
    String file = metadata.getFileName();
    metadata.getTrees().forEach(t -> log.info("Phylogeny {} of {}: {}", file, datasetKey, t));
    metadata.getWarnings().forEach(w -> log.warn("Phylogeny {} of {}: {}", file, datasetKey, w));

    try (OutputStream out = fs.create(new Path(dir, METADATA_FILENAME), false)) {
      MapperUtil.MAPPER.writerWithDefaultPrettyPrinter().writeValue(out, metadata);
    }
  }

  /**
   * A CSV value, quoted when needed: {@code Puma concolor (Linnaeus, 1771)} becomes {@code "Puma
   * concolor (Linnaeus, 1771)"} and {@code say "hi"} becomes {@code "say ""hi"""}. Null is empty.
   */
  static String csvValue(String value) {
    if (value == null) {
      return "";
    }
    return NEEDS_QUOTES.matcher(value).find() ? "\"" + value.replace("\"", "\"\"") + "\"" : value;
  }

  /**
   * A file or tree name as a path segment, e.g. {@code my tree/1:} becomes {@code my_tree_1_}. The
   * names {@code .} and {@code ..} are prefixed with {@code _}.
   */
  static String safeName(String name) {
    String safe = UNSAFE_CHARACTERS.matcher(name).replaceAll("_");
    return safe.isEmpty() || safe.equals(".") || safe.equals("..") ? "_" + safe : safe;
  }

  /**
   * {@link #safeName} of a name, made unique among the used ones by adding a number: {@code a b}
   * and {@code a_b} would both be {@code a_b}, so the second one becomes {@code a_b_2}. Adds the
   * result to the used names.
   */
  static String uniqueName(String name, Set<String> usedNames) {
    String safe = safeName(name);
    String unique = safe;
    for (int i = 2; !usedNames.add(unique); i++) {
      unique = safe + "_" + i;
    }
    return unique;
  }
}
