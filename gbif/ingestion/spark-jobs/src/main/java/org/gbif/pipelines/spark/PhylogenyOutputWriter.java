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
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.NodeRow;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.PhylogeneticTree;
import org.gbif.pipelines.core.phylogeny.PhylogenyFileMetadata;
import org.gbif.pipelines.core.phylogeny.PhylogenyFileMetadata.TreeSummary;
import org.gbif.pipelines.core.phylogeny.PhylogenyTaxonomy;
import org.gbif.pipelines.core.phylogeny.TreeParseResult;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.NodeType;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.TreeNode;
import org.gbif.pipelines.spark.util.MapperUtil;

/**
 * Writes the output of {@link PhylogeneticTreePipeline} for one attempt, through Hadoop's file
 * system: HDFS in the cluster, where the registry reads it to serve the files, or the local one in
 * tests, see {@link #fileSystem}. One folder per tree file:
 *
 * <pre>
 * {outputPath}/{datasetKey}/{attempt}/
 *   simple_occurrence/    and the other output of the interpretation
 *   phylogenetics/
 *     _SUCCESS            the trees are complete and can be served
 *     global_tree.nex/
 *       0.csv             one CSV per tree in the file, named by its position, as the registry's index
 *       1.csv
 *       metadata.json     status of the file, warnings and counts, see PhylogenyFileMetadata
 * </pre>
 *
 * <p>The output path is the interpretation's, see {@link PhylogeneticTreePipeline#outputPath}. Only
 * the {@code phylogenetics} folders are written and deleted here, never the attempt folder, which
 * has the rest of the interpretation's output.
 *
 * <p>Folder names are file names made safe as path segments, and unique: {@code my tree.nex} and
 * {@code my_tree.nex} would both be {@code my_tree.nex}, so the second one written becomes {@code
 * my_tree.nex_2}. The metadata has the actual name ({@code directory}).
 *
 * <p>The files are written to {@code phylogenetics_tmp} and moved to {@code phylogenetics} when
 * they are all written, see {@link #complete}, so a rerun of an attempt doesn't remove the trees
 * being served until the new ones are ready.
 *
 * <p>CSV example, one row per node in tree order (preorder), so the tree can be drawn from it with
 * {@code nodeId} and {@code parentId}. A support value written as the label of an internal node is
 * in {@code support}, and the node has no taxonomy. The gbifId is the occurrence the taxonomy comes
 * from, empty when it comes from the node label. When the label doesn't match any taxon, the
 * scientific name and taxonKey are empty and the issues say why:
 *
 * <pre>
 * nodeId,parentId,label,nodeType,support,gbifId,scientificName,taxonKey,matchIssues
 * 0,,Felidae,INTERNAL,,,Felidae,9703,
 * 1,0,,INTERNAL,95,,,,
 * 2,1,Puma_concolor,TIP,,1001,"Puma concolor (Linnaeus, 1771)",2435099,
 * 3,1,clade_x,TIP,,,,,TAXON_MATCH_NONE
 * 4,0,,TIP,,,,,
 * </pre>
 */
@Slf4j
class PhylogenyOutputWriter {

  static final String METADATA_FILENAME = "metadata.json";

  /** Marks an attempt whose files are all written */
  static final String SUCCESS_FILENAME = "_SUCCESS";

  static final String CSV_HEADER =
      "nodeId,parentId,label,nodeType,support,gbifId,scientificName,taxonKey,matchIssues";

  /** Conflicts listed in the metadata of a file, the count in the tree summaries is always exact */
  static final int MAX_CONFLICTS_LISTED = 100;

  /** Characters that make a CSV value need quotes, see {@link #csvValue} */
  private static final Pattern NEEDS_QUOTES = Pattern.compile("[,\"\r\n]");

  /** Characters not allowed in a folder or CSV name, see {@link #safeName} */
  private static final Pattern UNSAFE_CHARACTERS = Pattern.compile("[^A-Za-z0-9._-]");

  /** Folder the trees are written to before they are complete */
  static final String PHYLOGENETICS_TMP = PHYLOGENETICS + "_tmp";

  /** Previous trees of an attempt while a rerun replaces them, see {@link #complete} */
  static final String PHYLOGENETICS_OLD = PHYLOGENETICS + "_old";

  /** Name of an attempt folder */
  private static final Pattern ATTEMPT = Pattern.compile("\\d{1,9}");

  private final FileSystem fs;
  private final Path treesDir;
  private final Path tmpDir;
  private final Path oldDir;
  private final String datasetKey;
  private final int attempt;

  /** Folder names used by the files written so far */
  private final Set<String> directories = new HashSet<>();

  /**
   * Starts the attempt in an empty temporary folder, removing what a failed run left.
   *
   * @param fs the file system of the output path, see {@link #fileSystem}
   */
  PhylogenyOutputWriter(FileSystem fs, String outputPath, String datasetKey, int attempt)
      throws IOException {
    Path attemptDir = new Path(datasetDir(outputPath, datasetKey), String.valueOf(attempt));
    this.fs = fs;
    this.treesDir = new Path(attemptDir, PHYLOGENETICS);
    this.tmpDir = new Path(attemptDir, PHYLOGENETICS_TMP);
    this.oldDir = new Path(attemptDir, PHYLOGENETICS_OLD);
    this.datasetKey = datasetKey;
    this.attempt = attempt;
    delete(fs, tmpDir);
    // complete() must never rename onto a phylogenetics_old left by a stopped run
    recover(fs, outputPath, datasetKey, attempt);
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
   * After a run that stopped while completing, see {@link #complete}: the previous trees are
   * restored if the {@code phylogenetics} folder is missing, so they're served again, or deleted if
   * they were replaced. Run first, before anything that could end the run early.
   */
  static void recover(FileSystem fs, String outputPath, String datasetKey, int attempt)
      throws IOException {
    Path attemptDir = new Path(datasetDir(outputPath, datasetKey), String.valueOf(attempt));
    Path oldDir = new Path(attemptDir, PHYLOGENETICS_OLD);
    if (!fs.exists(oldDir)) {
      return;
    }
    Path treesDir = new Path(attemptDir, PHYLOGENETICS);
    if (fs.exists(treesDir)) {
      delete(fs, oldDir);
    } else {
      rename(fs, oldDir, treesDir);
    }
  }

  /** Writes a CSV per tree of a published file, then the file's metadata. */
  void write(TreeParseResult file, List<PhylogeneticTree> trees) throws IOException {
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
      String csv = tree.getIndex() + ".csv";
      writeCsv(new Path(dir, csv), tree.getRows());
      metadata.getTrees().add(summary(tree, csv));
      conflicts.addAll(tree.getConflicts());
    }
    metadata.getWarnings().addAll(listed(conflicts));

    writeMetadata(dir, metadata);
  }

  /**
   * Marks the attempt as complete and replaces its previous output, so a rerun doesn't leave behind
   * the CSVs of trees that are gone. A folder with content can't be replaced in one rename, so the
   * previous output is renamed away, the new one renamed in, and only then the previous deleted:
   * the {@code phylogenetics} folder is always a complete output, never a half-deleted one.
   */
  void complete() throws IOException {
    fs.mkdirs(tmpDir);
    fs.create(new Path(tmpDir, SUCCESS_FILENAME), false).close();
    // a rename onto an existing folder would move the folder inside it, the target never exists
    if (fs.exists(treesDir)) {
      rename(fs, treesDir, oldDir);
    }
    rename(fs, tmpDir, treesDir);
    delete(fs, oldDir);
  }

  /**
   * Deletes a folder and its content, if it exists. Hadoop can report a failed delete by returning
   * false, as for a folder that doesn't exist, so it fails if the folder is still there.
   *
   * @return whether it was deleted, false if it didn't exist
   */
  private static boolean delete(FileSystem fs, Path dir) throws IOException {
    if (fs.delete(dir, true)) {
      return true;
    }
    if (fs.exists(dir)) {
      throw new IOException("Can't delete " + dir);
    }
    return false;
  }

  /** Hadoop reports a failed rename by returning false, not by throwing */
  private static void rename(FileSystem fs, Path from, Path to) throws IOException {
    if (!fs.rename(from, to)) {
      throw new IOException("Can't rename " + from + " to " + to);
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

  private static TreeSummary summary(PhylogeneticTree tree, String csv) {
    return TreeSummary.builder()
        .index(tree.getIndex())
        .treeName(tree.getTreeName())
        .csv(csv)
        .tips(count(tree, NodeType.TIP))
        .internalNodes(count(tree, NodeType.INTERNAL))
        .matchedByOccurrence(tree.getMatchedByOccurrence())
        .matchedByTaxonomy(tree.getMatchedByTaxonomy())
        .unmatched(tree.getUnmatched())
        .conflicts(tree.getConflicts().size())
        .build();
  }

  private static long count(PhylogeneticTree tree, NodeType type) {
    return tree.getRows().stream().filter(row -> row.node().getType() == type).count();
  }

  private void writeCsv(Path path, List<NodeRow> rows) throws IOException {
    try (BufferedWriter writer =
        new BufferedWriter(
            new OutputStreamWriter(fs.create(path, false), StandardCharsets.UTF_8))) {
      writer.write(CSV_HEADER + "\n");
      for (NodeRow row : rows) {
        writer.write(csvLine(row) + "\n");
      }
    }
  }

  /** E.g. {@code 2,1,Puma_concolor,TIP,,1001,"Puma concolor (Linnaeus, 1771)",2435099,} */
  private static String csvLine(NodeRow row) {
    TreeNode node = row.node();
    PhylogenyTaxonomy taxonomy = row.taxonomy() == null ? new PhylogenyTaxonomy() : row.taxonomy();
    return String.join(
        ",",
        Stream.of(
                String.valueOf(node.getId()),
                node.getParentId() == null ? null : String.valueOf(node.getParentId()),
                node.getLabel(),
                node.getType().name(),
                node.getSupport(),
                row.gbifId(),
                taxonomy.getScientificName(),
                taxonomy.getTaxonKey(),
                taxonomy.getMatchIssues())
            .map(PhylogenyOutputWriter::csvValue)
            .toList());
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
   * Deletes the trees of every attempt of a dataset that doesn't publish any anymore. Otherwise the
   * registry, which serves the latest attempt with trees, would fall back to the trees of an older
   * attempt until the attempt is deleted. Only the {@code phylogenetics} folders, the attempts are
   * kept.
   *
   * <p>The trees of older attempts aren't deleted after a run with trees: the registry serves the
   * newer ones, and the old attempts are deleted with the rest of their output by the coordinator's
   * cleanup.
   */
  static void deleteAllTrees(FileSystem fs, String outputPath, String datasetKey)
      throws IOException {
    for (Path attemptDir : attempts(fs, datasetDir(outputPath, datasetKey))) {
      deleteTrees(fs, attemptDir);
    }
  }

  /** The attempt folders of the dataset, none if it has no folder */
  private static List<Path> attempts(FileSystem fs, Path datasetDir) throws IOException {
    if (!fs.exists(datasetDir)) {
      return List.of();
    }
    return Arrays.stream(fs.listStatus(datasetDir))
        .filter(FileStatus::isDirectory)
        .map(FileStatus::getPath)
        .filter(dir -> ATTEMPT.matcher(dir.getName()).matches())
        .toList();
  }

  /** Deletes the trees of an attempt: complete, being written, or swapped out */
  private static void deleteTrees(FileSystem fs, Path attemptDir) throws IOException {
    for (String name : List.of(PHYLOGENETICS, PHYLOGENETICS_TMP, PHYLOGENETICS_OLD)) {
      Path dir = new Path(attemptDir, name);
      if (delete(fs, dir)) {
        log.info("Deleted the phylogenetic trees in {}", dir);
      }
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
