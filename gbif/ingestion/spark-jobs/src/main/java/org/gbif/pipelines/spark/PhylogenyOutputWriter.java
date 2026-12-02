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

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;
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
 * Writes the output of {@link PhylogeneticTreePipeline} for one attempt to the local file system
 * (e.g. an NFS mount, so a web service can serve the files), one folder per tree file:
 *
 * <pre>
 * {phylogenyConfig.outputPath}/{datasetKey}/{attempt}/
 *   global_tree.nex/
 *     0.csv             one CSV per tree in the file, named by its position, as the registry's index
 *     1.csv
 *     metadata.json     status of the file, warnings and counts, see PhylogenyFileMetadata
 * </pre>
 *
 * <p>Folder names are file names made safe as path segments, and unique: {@code my tree.nex} and
 * {@code my_tree.nex} would both be {@code my_tree.nex}, so the second one written becomes {@code
 * my_tree.nex_2}. The metadata has the actual name ({@code directory}).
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
  static final String CSV_HEADER =
      "nodeId,parentId,label,nodeType,support,gbifId,scientificName,taxonKey,matchIssues";

  /** Conflicts listed in the metadata of a file, the count in the tree summaries is always exact */
  static final int MAX_CONFLICTS_LISTED = 100;

  /** Characters that make a CSV value need quotes, see {@link #csvValue} */
  private static final Pattern NEEDS_QUOTES = Pattern.compile("[,\"\r\n]");

  /** Characters not allowed in a folder or CSV name, see {@link #safeName} */
  private static final Pattern UNSAFE_CHARACTERS = Pattern.compile("[^A-Za-z0-9._-]");

  /** Name of an attempt folder */
  private static final Pattern ATTEMPT = Pattern.compile("\\d{1,9}");

  private final Path attemptDir;
  private final String datasetKey;
  private final int attempt;

  /** Folder names used by the files written so far */
  private final Set<String> directories = new HashSet<>();

  /**
   * Replaces the output of the attempt, so a rerun doesn't leave behind the CSVs of trees that are
   * gone.
   */
  PhylogenyOutputWriter(String outputPath, String datasetKey, int attempt) throws IOException {
    this.attemptDir = Paths.get(outputPath, datasetKey, String.valueOf(attempt));
    this.datasetKey = datasetKey;
    this.attempt = attempt;
    delete(attemptDir);
  }

  /** Writes a CSV per tree of a published file, then the file's metadata. */
  void write(TreeParseResult file, List<PhylogeneticTree> trees) throws IOException {
    String directory = uniqueName(file.getFileName(), directories);
    Path dir = Files.createDirectories(attemptDir.resolve(directory));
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
      writeCsv(dir.resolve(csv), tree.getRows());
      metadata.getTrees().add(summary(tree, csv));
      conflicts.addAll(tree.getConflicts());
    }
    metadata.getWarnings().addAll(listed(conflicts));

    writeMetadata(dir, metadata);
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
    try (BufferedWriter writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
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

    MapperUtil.MAPPER
        .writerWithDefaultPrettyPrinter()
        .writeValue(dir.resolve(METADATA_FILENAME).toFile(), metadata);
  }

  /** Deletes a directory and its content, if it exists. */
  /**
   * Deletes the output of the dataset's attempts except this one and the latest before it, so the
   * previous trees stay while this attempt isn't the one being served yet. Folders that aren't an
   * attempt number are left alone.
   */
  static void deleteOlderAttempts(String outputPath, String datasetKey, int attempt)
      throws IOException {
    Path datasetDir = Paths.get(outputPath, datasetKey);
    // skips the previous one, the first
    for (int older : otherAttempts(datasetDir, attempt).stream().skip(1).toList()) {
      Path dir = datasetDir.resolve(String.valueOf(older));
      delete(dir);
      log.info("Deleted the phylogenetic trees of an older attempt, {}", dir);
    }
  }

  /** Attempts of the dataset other than this one, latest first */
  private static List<Integer> otherAttempts(Path datasetDir, int attempt) throws IOException {
    if (!Files.isDirectory(datasetDir)) {
      return List.of();
    }
    try (Stream<Path> dirs = Files.list(datasetDir)) {
      return dirs.filter(Files::isDirectory)
          .map(dir -> dir.getFileName().toString())
          .filter(name -> ATTEMPT.matcher(name).matches())
          .map(Integer::valueOf)
          .filter(other -> other != attempt)
          .sorted(Comparator.reverseOrder())
          .toList();
    }
  }

  private static void delete(Path dir) throws IOException {
    if (!Files.exists(dir)) {
      return;
    }
    try (Stream<Path> paths = Files.walk(dir)) {
      for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(path);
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
