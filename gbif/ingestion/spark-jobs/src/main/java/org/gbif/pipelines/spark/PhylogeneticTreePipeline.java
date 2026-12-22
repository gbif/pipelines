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

import static org.apache.spark.sql.functions.col;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.EXTENSION_PREFIX;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_CONFLICTS_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_FILES_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_INVALID_FILES_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_NODES_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_NODES_MATCHED_BY_OCCURRENCE_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_NODES_MATCHED_BY_TAXONOMY_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_NODES_UNMATCHED_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_TREES_COUNT;
import static org.gbif.pipelines.core.utils.MetricsUtil.writeMetricsYaml;
import static org.gbif.pipelines.spark.Directories.SIMPLE_OCCURRENCE;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.gbif.api.vocabulary.Extension;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.phylogeny.OccurrencePhylogenetic;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.LabelMatch;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.LinkedTrees;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.NodeLabel;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.NodeToMatch;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.PhylogeneticTree;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeReader;
import org.gbif.pipelines.core.phylogeny.PhylogenyTaxonomy;
import org.gbif.pipelines.core.phylogeny.TreeParseResult;
import org.gbif.pipelines.core.utils.MetricsUtil;
import org.gbif.pipelines.core.ws.metadata.MetadataServiceClient;
import org.gbif.pipelines.core.ws.metadata.response.PhylogenyFile;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.IdentifierRecord;
import org.gbif.pipelines.io.avro.MultiTaxonRecord;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.gbif.pipelines.spark.util.MapperUtil;
import org.gbif.pipelines.transform.MultiTaxonomyTransform;
import scala.Tuple2;

/**
 * Builds the phylogenetic trees published with a dataset with the taxonomy of each labelled node,
 * tips and internal nodes: the taxonomy of the occurrence referencing the node through the
 * Phylogenetic Material Citation extension or, if none does, the one of the node label. The rules
 * are in {@link PhylogeneticTreeBuilder} and the output, plain files in {@code
 * phylogenyConfig.outputPath}, is described in {@link PhylogenyOutputWriter}.
 *
 * <p>The data comes from two sources:
 *
 * <ul>
 *   <li><b>tree side</b>, the registry: the tree files published with the dataset ({@code files}),
 *       parsed into their trees and labelled nodes ({@link TreeParseResult});
 *   <li><b>occurrence side</b>, the interpreted occurrences: the node each occurrence says it is
 *       ({@link OccurrencePhylogenetic}, {@code occurrencesWithPhylogeneticExtension}), with its
 *       taxonomy. The referenced file, tree and label may not exist in the trees.
 * </ul>
 *
 * <p>The trees are downloaded, parsed and written on the driver. Spark finds the occurrences
 * referencing a node label and matches the other labels, whose taxonomy is read back in node order
 * as the CSVs are written, so the driver never holds the taxonomy of every node of a big tree.
 * Occurrence records are not modified.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class PhylogeneticTreePipeline {

  /** Counts of the step, in the attempt directory like the metrics of the other steps */
  public static final String METRICS_FILENAME = "phylogeny.yml";

  /** Records per DwC-A extension of the archive, written by the conversion to verbatim */
  static final String ARCHIVE_TO_VERBATIM_FILENAME = "archive-to-verbatim.yml";

  /**
   * The extension's count in {@value #ARCHIVE_TO_VERBATIM_FILENAME}, named after its row type as
   * the conversion names it (ConverterToVerbatim.toNamespacedYamlKey)
   */
  static final String EXTENSION_METRIC = EXTENSION_PREFIX + "rs_PhylogeneticMaterialCitation";

  /** Warning of a file the registry lists as valid but can't be parsed here */
  static final String VALID_IN_REGISTRY = "The registry reads the file as valid";

  private static final Encoder<OccurrencePhylogenetic> PHYLOGENETIC_MATCH =
      Encoders.bean(OccurrencePhylogenetic.class);

  /**
   * Builds the trees of the dataset with the interpreted occurrences of the attempt, read from
   * disk, and writes the counts to {@value #METRICS_FILENAME}.
   */
  public static void run(
      SparkSession spark, FileSystem fs, PipelinesConfig config, String datasetKey, int attempt)
      throws IOException {
    if (config.isBypassRegistry()) {
      log.info("Registry bypassed, skip phylogenetic trees for {}", datasetKey);
      return;
    }
    run(
        spark,
        fs,
        config,
        datasetKey,
        attempt,
        MetadataServiceClient.create(config.getGbifApi()),
        labelMatcher(MultiTaxonomyTransform.create(config)));
  }

  /**
   * As {@link #run(SparkSession, FileSystem, PipelinesConfig, String, int)}, with the caller's
   * registry client and label matcher, e.g. created once for many datasets.
   */
  static void run(
      SparkSession spark,
      FileSystem fs,
      PipelinesConfig config,
      String datasetKey,
      int attempt,
      MetadataServiceClient registry,
      MapFunction<String, PhylogenyTaxonomy> matchLabel)
      throws IOException {
    Supplier<Dataset<Occurrence>> occurrences =
        () -> readOccurrences(spark, config, datasetKey, attempt);
    String archiveMetrics =
        String.format(
            "%s/%s/%d/%s",
            config.getInputPath(), datasetKey, attempt, ARCHIVE_TO_VERBATIM_FILENAME);
    if (!mayUseExtension(fs, archiveMetrics)) {
      // no record can reference a node, the labels are all matched by name
      log.info(
          "No record of {} uses {}, its occurrences aren't read", datasetKey, EXTENSION_METRIC);
      occurrences = () -> spark.emptyDataset(Encoders.bean(Occurrence.class));
    }
    Map<String, Long> metrics =
        run(spark, config.getOutputPath(), datasetKey, attempt, occurrences, registry, matchLabel);

    writeMetricsYaml(
        fs,
        metrics,
        String.format(
            "%s/%s/%d/%s", config.getOutputPath(), datasetKey, attempt, METRICS_FILENAME));
  }

  /**
   * @param outputPath the interpretation's, the trees are written to the dataset folder, next to
   *     its attempts, see {@link PhylogenyOutputWriter}
   * @param occurrences only read if the dataset has trees: reading a path checks it exists, and a
   *     dataset without trees needs no occurrences
   * @param matchLabel taxonomy of a node label, run on the executors, see {@link #matchLabels}
   * @return the counts of the step, see {@link #metrics}
   */
  static Map<String, Long> run(
      SparkSession spark,
      String outputPath,
      String datasetKey,
      int attempt,
      Supplier<Dataset<Occurrence>> occurrences,
      MetadataServiceClient registry,
      MapFunction<String, PhylogenyTaxonomy> matchLabel)
      throws IOException {

    FileSystem outputFs =
        PhylogenyOutputWriter.fileSystem(outputPath, spark.sparkContext().hadoopConfiguration());

    // 1. Tree side: the labeled nodes of every file published with the dataset
    Optional<List<PhylogenyFile>> published = registry.getPhylogenyFiles(datasetKey);
    if (published.isEmpty()) {
      // e.g. the registry can't read the archive, the trees of earlier attempts may still be valid
      log.warn("The registry has no archive of {}, its phylogenetic trees are kept", datasetKey);
      return metrics(List.of(), List.of());
    }
    List<TreeParseResult> files = downloadAll(registry, datasetKey, published.get());
    if (files.isEmpty()) {
      log.info("No phylogenetic trees published with {}", datasetKey);
      PhylogenyOutputWriter.deleteAllTrees(outputFs, outputPath, datasetKey);
      return metrics(files, List.of());
    }

    // 2. Link each node to an occurrence referencing its label, or match its label against the
    // matching service, and write
    List<PhylogeneticTree> trees;
    try (PhylogenyLabelFiles labelFiles =
        new PhylogenyLabelFiles(spark, outputFs, outputPath, datasetKey)) {
      LinkedTrees linked =
          PhylogeneticTreeBuilder.link(
              files,
              nodeLabels -> matchOccurrencesWithTreeLabels(labelFiles, occurrences, nodeLabels),
              nodes -> matchLabels(spark, labelFiles, matchLabel, nodes));
      write(new PhylogenyOutputWriter(outputFs, outputPath, datasetKey, attempt), files, linked);
      trees = linked.getTrees();
    }
    Map<String, Long> metrics = metrics(files, trees);
    log.info("Phylogenetic trees of {} done: {}", datasetKey, metrics);
    return metrics;
  }

  /** The published files, sorted by name so the folder names are the same on every run */
  private static List<TreeParseResult> downloadAll(
      MetadataServiceClient registry, String datasetKey, List<PhylogenyFile> published) {
    log.info("The registry lists {} phylogeny files of {}", published.size(), datasetKey);
    return published.stream()
        // see PhylogenyOutputWriter
        .sorted(Comparator.comparing(PhylogenyFile::getFileName))
        .map(file -> download(registry, datasetKey, file))
        .toList();
  }

  /** Writes the trees of each file, reading the linked rows in file order */
  private static void write(
      PhylogenyOutputWriter writer, List<TreeParseResult> files, LinkedTrees linked)
      throws IOException {
    for (TreeParseResult file : files) {
      long start = System.currentTimeMillis();
      List<PhylogeneticTree> fileTrees = selectFileTrees(file, linked.getTrees());
      writer.write(file, fileTrees, linked::rows);
      log.info(
          "Wrote {} trees of {} in {} ms",
          fileTrees.size(),
          file.getFileName(),
          System.currentTimeMillis() - start);
    }
    writer.complete();
  }

  /**
   * Whether the records of the attempt may use the extension, from the record counts per extension
   * of the archive. If they can't be read, e.g. the dataset isn't a DwC-A, they may, so the
   * occurrences are read: skipping them would lose the links to the occurrences.
   *
   * @param archiveMetrics path of the attempt's {@value #ARCHIVE_TO_VERBATIM_FILENAME}
   */
  static boolean mayUseExtension(FileSystem fs, String archiveMetrics) throws IOException {
    if (!fs.exists(new Path(archiveMetrics))) {
      return true;
    }
    Map<String, Long> metrics = MetricsUtil.readMetricsYaml(fs, archiveMetrics);
    // empty if it can't be read
    return metrics.isEmpty() || metrics.getOrDefault(EXTENSION_METRIC, 0L) > 0;
  }

  /** Counts of the files and the nodes of their trees, all 0 for a dataset without trees. */
  static Map<String, Long> metrics(List<TreeParseResult> files, List<PhylogeneticTree> trees) {
    Map<String, Long> metrics = new LinkedHashMap<>();
    metrics.put(PHYLOGENY_FILES_COUNT, (long) files.size());
    metrics.put(PHYLOGENY_INVALID_FILES_COUNT, countInvalid(files));
    metrics.put(PHYLOGENY_TREES_COUNT, (long) trees.size());
    metrics.put(PHYLOGENY_NODES_COUNT, sum(trees, PhylogeneticTree::getNodes));
    metrics.put(
        PHYLOGENY_NODES_MATCHED_BY_OCCURRENCE_COUNT,
        sum(trees, PhylogeneticTree::getMatchedByOccurrence));
    metrics.put(
        PHYLOGENY_NODES_MATCHED_BY_TAXONOMY_COUNT,
        sum(trees, PhylogeneticTree::getMatchedByTaxonomy));
    metrics.put(PHYLOGENY_NODES_UNMATCHED_COUNT, sum(trees, PhylogeneticTree::getUnmatched));
    metrics.put(PHYLOGENY_CONFLICTS_COUNT, sum(trees, tree -> tree.getConflicts().size()));
    return metrics;
  }

  private static long countInvalid(List<TreeParseResult> files) {
    return files.stream().filter(file -> !file.isValid()).count();
  }

  private static long sum(List<PhylogeneticTree> trees, ToLongFunction<PhylogeneticTree> count) {
    return trees.stream().mapToLong(count).sum();
  }

  /**
   * The occurrences referencing any of the given node labels: same tip id and file, and same tree
   * or no tree, as {@link PhylogeneticTreeBuilder#references}. Only those can be linked, so only
   * those are collected to the driver. left_semi keeps them, once, without adding any column.
   */
  static List<OccurrencePhylogenetic> matchOccurrencesWithTreeLabels(
      PhylogenyLabelFiles labelFiles,
      Supplier<Dataset<Occurrence>> occurrences,
      Set<NodeLabel> nodeLabels) {
    log.info("Linking {} node labels to the occurrences referencing them", nodeLabels.size());
    long start = System.currentTimeMillis();
    Dataset<OccurrencePhylogenetic> occurrence =
        mergeOccurrenceWithPhylogeneticExtension(occurrences.get());
    Dataset<Row> nodeLabelsFromTempFile = nodeLabelsThroughTempFile(labelFiles, nodeLabels);
    // a null tree name, of an unnamed tree, equals nothing: only occurrences without tree match it
    Column sameTree =
        occurrence
            .col("treeName")
            .isNull()
            .or(occurrence.col("treeName").equalTo(nodeLabelsFromTempFile.col("treeName")));
    Column references =
        occurrence
            .col("tipId")
            .equalTo(nodeLabelsFromTempFile.col("label"))
            .and(occurrence.col("fileName").equalTo(nodeLabelsFromTempFile.col("fileName")))
            .and(sameTree);
    List<OccurrencePhylogenetic> matches =
        occurrence
            .join(nodeLabelsFromTempFile, references, "left_semi")
            .as(PHYLOGENETIC_MATCH)
            .collectAsList();
    log.info(
        "{} occurrences reference the node labels, found in {} ms",
        matches.size(),
        System.currentTimeMillis() - start);
    return matches;
  }

  /** The node labels as rows, handed to Spark through a file, see {@link PhylogenyLabelFiles} */
  private static Dataset<Row> nodeLabelsThroughTempFile(
      PhylogenyLabelFiles labelFiles, Set<NodeLabel> nodeLabels) {
    StructType schema =
        new StructType()
            .add("fileName", DataTypes.StringType)
            .add("treeName", DataTypes.StringType)
            .add("label", DataTypes.StringType);
    return throughTempFile(labelFiles, "node_labels", nodeLabels, schema);
  }

  /**
   * Writes the rows to a temporary JSON file and reads it back with Spark, see {@link
   * PhylogenyLabelFiles}: the dataset reads the file, so it must be used before the run ends.
   */
  private static Dataset<Row> throughTempFile(
      PhylogenyLabelFiles labelFiles, String name, Iterable<?> rows, StructType schema) {
    try {
      return labelFiles.writeAndRead(name, rows, schema);
    } catch (IOException e) {
      throw new UncheckedIOException("Can't write the node labels for Spark", e);
    }
  }

  /**
   * The taxonomy of the label of each node, in the order of the nodes. A tree can have millions of
   * labels no occurrence references, each one a call to the matching service, so they are matched
   * on the executors, each distinct label once, and read back a partition at a time, not collected:
   * the driver never holds them all. The matches are cached until the run ends, so sorting them
   * doesn't call the matching service again.
   */
  private static Iterator<LabelMatch> matchLabels(
      SparkSession spark,
      PhylogenyLabelFiles labelFiles,
      MapFunction<String, PhylogenyTaxonomy> matchLabel,
      List<NodeToMatch> nodes) {
    log.info("Matching {} node labels against the name matching service", nodes.size());
    StructType schema =
        new StructType().add("position", DataTypes.IntegerType).add("label", DataTypes.StringType);
    // through a file, see PhylogenyLabelFiles
    Dataset<Row> labelsToMatchFromTempFile =
        throughTempFile(labelFiles, "labels_to_match", nodes, schema);
    Dataset<Row> taxonomies =
        labelFiles.persist(
            labelsToMatchFromTempFile
                .select("label")
                .distinct()
                // spread the calls over the executors, a distinct can leave few partitions
                .repartition(spark.sparkContext().defaultParallelism())
                .map(
                    (MapFunction<Row, Tuple2<String, PhylogenyTaxonomy>>)
                        row -> new Tuple2<>(row.getString(0), matchLabel.call(row.getString(0))),
                    Encoders.tuple(Encoders.STRING(), Encoders.bean(PhylogenyTaxonomy.class)))
                .toDF("label", "taxonomy"));
    Iterator<Row> rows =
        labelsToMatchFromTempFile
            .join(taxonomies, "label")
            .select(
                col("position"),
                col("taxonomy.scientificName"),
                col("taxonomy.taxonKey"),
                col("taxonomy.matchIssues"))
            .orderBy("position")
            .toLocalIterator();
    return new Iterator<>() {
      @Override
      public boolean hasNext() {
        return rows.hasNext();
      }

      @Override
      public LabelMatch next() {
        Row row = rows.next();
        return new LabelMatch(
            row.getInt(0),
            new PhylogenyTaxonomy(row.getString(1), row.getString(2), row.getString(3)));
      }
    };
  }

  /**
   * Taxonomy of a node label, matched as the scientific name of an occurrence with the same
   * transform as the interpretation. The label is sent as it is, e.g. {@code Puma_concolor}: the
   * matching service cleans it. With no match the issues say why, e.g. {@code TAXON_MATCH_NONE}.
   */
  static MapFunction<String, PhylogenyTaxonomy> labelMatcher(MultiTaxonomyTransform transform) {
    return label ->
        PhylogenyTaxonomy.of(
            transform.convert(
                ExtendedRecord.newBuilder()
                    .setId(label)
                    .setCoreTerms(Map.of(DwcTerm.scientificName.qualifiedName(), label))
                    .build()));
  }

  private static Dataset<Occurrence> readOccurrences(
      SparkSession spark, PipelinesConfig config, String datasetKey, int attempt) {
    String path =
        String.format(
            "%s/%s/%d/%s", config.getOutputPath(), datasetKey, attempt, SIMPLE_OCCURRENCE);
    Encoder<Occurrence> encoder = Encoders.bean(Occurrence.class);
    return spark.read().schema(encoder.schema()).parquet(path).as(encoder);
  }

  /**
   * One per Phylogenetic Material Citation row of each occurrence, see {@link
   * OccurrencePhylogenetic#from}. Occurrences without one are dropped.
   *
   * <p>Only the 3 columns needed are read, and an occurrence's raw record is only parsed when its
   * text has the extension's row type, so most occurrences of a dataset are skipped cheaply.
   */
  static Dataset<OccurrencePhylogenetic> mergeOccurrenceWithPhylogeneticExtension(
      Dataset<Occurrence> occurrences) {
    return occurrences
        // internalId isn't set in simple_occurrence, the gbifID is in the identifier
        .select(col("identifier"), col("verbatim"), col("taxon"))
        .where(col("verbatim").contains(Extension.PHYLOGENETIC_MATERIAL_CITATION.getRowType()))
        // one per extension row
        .flatMap(
            (FlatMapFunction<Row, OccurrencePhylogenetic>)
                row ->
                    OccurrencePhylogenetic.from(
                            read(row.getString(1), ExtendedRecord.class),
                            gbifId(row.getString(0)),
                            read(row.getString(2), MultiTaxonRecord.class))
                        .iterator(),
            PHYLOGENETIC_MATCH);
  }

  /** The gbifID in an identifier JSON, null if there is none. */
  private static String gbifId(String identifierJson) throws IOException {
    IdentifierRecord identifier = read(identifierJson, IdentifierRecord.class);
    return identifier == null ? null : identifier.getInternalId();
  }

  /** Null for a null JSON. */
  private static <T> T read(String json, Class<T> type) throws IOException {
    return json == null ? null : MapperUtil.MAPPER.readValue(json, type);
  }

  /**
   * Downloads and parses a file the registry lists as valid. Transient errors are retried by the
   * client, see {@link MetadataServiceClient#isTransient}, a download that still fails fails the
   * run, so an outage doesn't replace the trees of the previous attempt.
   */
  private static TreeParseResult download(
      MetadataServiceClient registry, String datasetKey, PhylogenyFile file) {
    if (!file.isValid()) {
      return notValidInRegistry(file);
    }
    log.info(
        "Downloading {} of {}, {}",
        file.getFileName(),
        datasetKey,
        file.getSize() == null ? "size unknown" : file.getSize() + " bytes");
    long start = System.currentTimeMillis();
    String content = registry.getPhylogenyFileContent(datasetKey, file.getFileName());
    log.info(
        "Downloaded {} of {} in {} ms, parsing it",
        file.getFileName(),
        datasetKey,
        System.currentTimeMillis() - start);
    start = System.currentTimeMillis();
    TreeParseResult result =
        PhylogeneticTreeReader.read(file.getFileName(), file.getFormat(), content);
    log.info(
        "Parsed {} of {} in {} ms: {} trees, {} nodes",
        file.getFileName(),
        datasetKey,
        System.currentTimeMillis() - start,
        result.getTreeNames().size(),
        result.getNodes().size());
    // both use forester, so they should agree. A format pipelines doesn't support, e.g. phyloXML,
    // isn't a disagreement
    if (PhylogeneticTreeReader.supports(file.getFormat()) && !result.isValid()) {
      log.warn("{} of {}: {}", file.getFileName(), datasetKey, VALID_IN_REGISTRY);
      result.getWarnings().add(VALID_IN_REGISTRY);
    }
    return result;
  }

  /**
   * A file the registry can't parse, not downloaded: it parses with the same forester, so it
   * couldn't be parsed here either. Its error is the registry's.
   */
  static TreeParseResult notValidInRegistry(PhylogenyFile file) {
    TreeParseResult result =
        TreeParseResult.builder().fileName(file.getFileName()).format(file.getFormat()).build();
    result.getErrors().add(file.getError() != null ? file.getError() : "Not valid in the registry");
    return result;
  }

  private static List<PhylogeneticTree> selectFileTrees(
      TreeParseResult file, List<PhylogeneticTree> trees) {
    return trees.stream().filter(tree -> tree.getFileName().equals(file.getFileName())).toList();
  }
}
