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

import static org.gbif.pipelines.spark.Directories.SIMPLE_OCCURRENCE;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.api.java.function.FilterFunction;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.gbif.api.vocabulary.Extension;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.phylogeny.OccurrencePhylogenetic;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.TaxonomicTree;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeReader;
import org.gbif.pipelines.core.phylogeny.PhylogenyTaxonomy;
import org.gbif.pipelines.core.phylogeny.TreeParseResult;
import org.gbif.pipelines.core.phylogeny.TreeParseResult.TreeNode;
import org.gbif.pipelines.core.utils.ModelUtils;
import org.gbif.pipelines.core.ws.metadata.MetadataServiceClient;
import org.gbif.pipelines.core.ws.metadata.response.PhylogenyFile;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.IdentifierRecord;
import org.gbif.pipelines.io.avro.MultiTaxonRecord;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.gbif.pipelines.spark.util.MapperUtil;
import org.gbif.pipelines.transform.MultiTaxonomyTransform;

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
 *       parsed into their labelled nodes ({@link TreeNode}, {@code nodes});
 *   <li><b>occurrence side</b>, the interpreted occurrences: the node each occurrence says it is
 *       ({@link OccurrencePhylogenetic}, {@code occurrencesWithPhylogeneticExtension}), with its
 *       taxonomy. The referenced file, tree and label may not exist in the trees.
 * </ul>
 *
 * <p>Trees are small, so they are downloaded, parsed and built on the driver. Spark is only used to
 * find the occurrences referencing a node label. Occurrence records are not modified.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class PhylogeneticTreePipeline {

  private static final Encoder<OccurrencePhylogenetic> PHYLOGENETIC_MATCH =
      Encoders.bean(OccurrencePhylogenetic.class);

  /** Links the tree nodes to the interpreted occurrences of the attempt, read from disk. */
  public static void run(SparkSession spark, PipelinesConfig config, String datasetKey, int attempt)
      throws IOException {
    if (config.isBypassRegistry()) {
      log.info("Registry bypassed, skip phylogenetic trees for {}", datasetKey);
      return;
    }
    String outputPath = config.getPhylogenyConfig().getOutputPath();
    if (outputPath == null || outputPath.isBlank()) {
      throw new IllegalArgumentException("phylogenyConfig.outputPath is required");
    }

    run(
        spark,
        outputPath,
        datasetKey,
        attempt,
        () -> readOccurrences(spark, config, datasetKey, attempt),
        MetadataServiceClient.create(config.getGbifApi()),
        labelMatcher(MultiTaxonomyTransform.create(config)));
  }

  /**
   * @param occurrences only read if the dataset has trees: reading a path checks it exists, and a
   *     dataset without trees needs no occurrences
   */
  static void run(
      SparkSession spark,
      String outputPath,
      String datasetKey,
      int attempt,
      Supplier<Dataset<Occurrence>> occurrences,
      MetadataServiceClient registry,
      Function<String, PhylogenyTaxonomy> matchLabel)
      throws IOException {

    // 1. Tree side: the labeled nodes of every file published with the dataset
    List<TreeParseResult> files =
        registry.getPhylogenyFiles(datasetKey).stream()
            // by name, so the folder names are the same on every run, see PhylogenyOutputWriter
            .sorted(Comparator.comparing(PhylogenyFile::getFileName))
            .map(file -> download(registry, datasetKey, file))
            .toList();
    if (files.isEmpty()) {
      log.info("No phylogenetic trees published with {}", datasetKey);
      return;
    }
    List<TreeNode> nodes = files.stream().flatMap(file -> file.getNodes().stream()).toList();

    // 2. Link each node to an occurrence referencing its label, or match its label against the
    // matching service, and write
    Dataset<OccurrencePhylogenetic> occurrencesWithPhylogeneticExtension =
        linkOccurrenceWithPhylogeneticExtension(occurrences.get());
    List<TaxonomicTree> trees =
        PhylogeneticTreeBuilder.build(
            nodes,
            labels ->
                matchOccurrencesWithTreeLabels(spark, occurrencesWithPhylogeneticExtension, labels),
            matchLabel);
    PhylogenyOutputWriter writer = new PhylogenyOutputWriter(outputPath, datasetKey, attempt);
    for (TreeParseResult file : files) {
      writer.write(file, treesOf(file, trees));
    }
  }

  /**
   * The occurrences referencing any of the given labels. Only those can be linked, so only those
   * are collected to the driver. left_semi keeps them without adding any column.
   */
  private static List<OccurrencePhylogenetic> matchOccurrencesWithTreeLabels(
      SparkSession spark,
      Dataset<OccurrencePhylogenetic> occurrencesWithPhylogeneticExtension,
      Set<String> labels) {
    Dataset<Row> labelRows =
        spark.createDataset(new ArrayList<>(labels), Encoders.STRING()).toDF("label");
    return occurrencesWithPhylogeneticExtension
        .join(
            labelRows,
            occurrencesWithPhylogeneticExtension.col("tipId").equalTo(labelRows.col("label")),
            "left_semi")
        .as(PHYLOGENETIC_MATCH)
        .collectAsList();
  }

  /**
   * Taxonomy of a node label, matched as the scientific name of an occurrence with the same
   * transform as the interpretation. The label is sent as it is, e.g. {@code Puma_concolor}: the
   * matching service cleans it. With no match the issues say why, e.g. {@code TAXON_MATCH_NONE}.
   */
  static Function<String, PhylogenyTaxonomy> labelMatcher(MultiTaxonomyTransform transform) {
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
    return spark.read().parquet(path).as(Encoders.bean(Occurrence.class));
  }

  /**
   * Each occurrence with a Phylogenetic Material Citation row, see {@link
   * OccurrencePhylogenetic#from}. Occurrences without one are dropped.
   */
  static Dataset<OccurrencePhylogenetic> linkOccurrenceWithPhylogeneticExtension(
      Dataset<Occurrence> occurrences) {
    return occurrences
        .filter((FilterFunction<Occurrence>) o -> o.getVerbatim() != null)
        // flatMap to drop the occurrences without the extension: each returns zero or one
        .flatMap(
            (FlatMapFunction<Occurrence, OccurrencePhylogenetic>)
                o -> {
                  OccurrencePhylogenetic occurrence = toOccurrencePhylogenetic(o);
                  return occurrence != null
                      ? Collections.singletonList(occurrence).iterator()
                      : Collections.emptyIterator();
                },
            PHYLOGENETIC_MATCH);
  }

  /** Null if the occurrence doesn't reference a node. */
  private static OccurrencePhylogenetic toOccurrencePhylogenetic(Occurrence occurrence)
      throws IOException {
    ExtendedRecord verbatim = read(occurrence.getVerbatim(), ExtendedRecord.class);
    if (!ModelUtils.hasExtension(verbatim, Extension.PHYLOGENETIC_MATERIAL_CITATION)) {
      return null;
    }
    return OccurrencePhylogenetic.from(
        verbatim,
        read(occurrence.getIdentifier(), IdentifierRecord.class),
        read(occurrence.getTaxon(), MultiTaxonRecord.class));
  }

  /** Null for a null JSON. */
  private static <T> T read(String json, Class<T> type) throws IOException {
    return json == null ? null : MapperUtil.MAPPER.readValue(json, type);
  }

  /** Downloads and parses a file. A file that can't be downloaded is returned as invalid. */
  private static TreeParseResult download(
      MetadataServiceClient registry, String datasetKey, PhylogenyFile file) {
    try {
      String content = registry.getPhylogenyFileContent(datasetKey, file.getFileName());
      return PhylogeneticTreeReader.read(file.getFileName(), file.getFormat(), content);
    } catch (Exception e) {
      TreeParseResult failed =
          TreeParseResult.builder()
              .fileName(file.getFileName())
              .status(TreeParseResult.Status.INVALID)
              .build();
      failed.getErrors().add("Download failed: " + e.getMessage());
      return failed;
    }
  }

  private static List<TaxonomicTree> treesOf(TreeParseResult file, List<TaxonomicTree> trees) {
    return trees.stream().filter(tree -> tree.getFileName().equals(file.getFileName())).toList();
  }
}
