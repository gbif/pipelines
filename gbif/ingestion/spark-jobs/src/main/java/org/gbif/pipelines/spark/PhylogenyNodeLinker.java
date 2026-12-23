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
import static org.apache.spark.sql.functions.lit;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.function.Supplier;
import org.apache.hadoop.fs.FileSystem;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.api.java.function.MapGroupsFunction;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.gbif.api.vocabulary.Extension;
import org.gbif.pipelines.core.phylogeny.OccurrencePhylogenetic;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.LabelledNode;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.NodeLink;
import org.gbif.pipelines.core.phylogeny.PhylogenyTaxonomy;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.IdentifierRecord;
import org.gbif.pipelines.io.avro.MultiTaxonRecord;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.gbif.pipelines.spark.util.MapperUtil;
import scala.Tuple2;
import scala.Tuple4;

/**
 * Works out on Spark where the taxonomy of each labelled node comes from, see {@link
 * PhylogeneticTreeBuilder} for the rules. {@link #link} does it in four steps:
 *
 * <ol>
 *   <li>The labelled nodes are written to a file that Spark reads, see {@link PhylogenyLabelFiles}.
 *   <li><b>Link to occurrences</b>: the nodes are joined with the extension rows of the
 *       occurrences. For each node with matching rows, {@link
 *       PhylogeneticTreeBuilder#chooseOccurrence} picks one.
 *   <li><b>Link by label</b>: the other nodes get the taxonomy of their label from the matching
 *       service, called once per distinct label.
 *   <li>The two sets of links are sorted by position and read back one partition at a time.
 * </ol>
 *
 * <p>The driver never holds all the links: a dataset can have millions of occurrences referencing
 * its nodes, and a tree millions of labels. Both sets of links are cached until this is closed,
 * because sorting reads its input twice: without the cache, the occurrences would be read and the
 * matching service called twice.
 */
final class PhylogenyNodeLinker implements AutoCloseable {

  /** The columns of a {@link LabelledNode}, as written to the file */
  private static final StructType LABELLED_NODE =
      new StructType()
          .add("position", DataTypes.IntegerType)
          .add("fileName", DataTypes.StringType)
          .add("treeIndex", DataTypes.IntegerType)
          .add("treeName", DataTypes.StringType)
          .add("label", DataTypes.StringType);

  /**
   * A {@link NodeLink} as a Spark tuple: (position, gbifId, taxonomy, conflict). Spark 3.5 can't
   * encode records, so the link is a tuple until it's back on the driver.
   */
  private static final Encoder<Tuple4<Integer, String, PhylogenyTaxonomy, String>> NODE_LINK =
      Encoders.tuple(
          Encoders.INT(),
          Encoders.STRING(),
          Encoders.bean(PhylogenyTaxonomy.class),
          Encoders.STRING());

  private static final Encoder<OccurrencePhylogenetic> EXTENSION_ROW =
      Encoders.bean(OccurrencePhylogenetic.class);

  private final SparkSession spark;
  private final PhylogenyLabelFiles labelFiles;
  private final Supplier<Dataset<Occurrence>> occurrences;
  private final MapFunction<String, PhylogenyTaxonomy> matchLabel;

  /**
   * @param outputPath with the dataset key, where the file of labelled nodes is written, see {@link
   *     PhylogenyLabelFiles}
   * @param occurrences the interpreted occurrences of the dataset, read only by {@link #link}
   * @param matchLabel the taxonomy of a label, run on the executors
   */
  PhylogenyNodeLinker(
      SparkSession spark,
      FileSystem fs,
      String outputPath,
      String datasetKey,
      Supplier<Dataset<Occurrence>> occurrences,
      MapFunction<String, PhylogenyTaxonomy> matchLabel)
      throws IOException {
    this.spark = spark;
    this.labelFiles = new PhylogenyLabelFiles(spark, fs, outputPath, datasetKey);
    this.occurrences = occurrences;
    this.matchLabel = matchLabel;
  }

  /**
   * The link of each labelled node, sorted by position. The links are read from Spark as the
   * iterator is read, so it must be read before this is closed.
   *
   * @param nodes the labelled nodes, sorted by position
   */
  Iterator<NodeLink> link(Iterable<LabelledNode> nodes) {
    Dataset<Row> labelled = writeForSpark(nodes);

    Dataset<Row> linkedToOccurrences = labelFiles.persist(linkToOccurrences(labelled));
    Dataset<Row> notReferenced = labelled.join(linkedToOccurrences, "position", "left_anti");
    Dataset<Row> linkedByLabel = linkByLabel(notReferenced);

    Iterator<Row> rows =
        linkedToOccurrences.unionByName(linkedByLabel).orderBy("position").toLocalIterator();
    return new Iterator<>() {
      @Override
      public boolean hasNext() {
        return rows.hasNext();
      }

      @Override
      public NodeLink next() {
        return toNodeLink(rows.next());
      }
    };
  }

  /** Deletes the file of labelled nodes and drops the cached links */
  @Override
  public void close() throws IOException {
    labelFiles.close();
  }

  private Dataset<Row> writeForSpark(Iterable<LabelledNode> nodes) {
    try {
      return labelFiles.writeAndRead("labelled_nodes", nodes, LABELLED_NODE);
    } catch (IOException e) {
      throw new UncheckedIOException("Can't write the labelled nodes for Spark", e);
    }
  }

  /**
   * Step 2: a link for each node referenced by at least one occurrence. The join condition is the
   * one of {@link PhylogeneticTreeBuilder#references}: same tip id and file, and same tree or no
   * tree. The join gives one row per (node, referencing occurrence); the rows are grouped by node
   * and {@link #chooseOccurrence} turns each group into one link.
   */
  private Dataset<Row> linkToOccurrences(Dataset<Row> labelled) {
    Dataset<OccurrencePhylogenetic> rows = extensionRows(occurrences.get());
    // a row without tree name references every tree of the file; an unnamed tree (null name) is
    // only referenced by those, since null equals nothing
    Column sameTree =
        rows.col("treeName").isNull().or(rows.col("treeName").equalTo(labelled.col("treeName")));
    Column references =
        rows.col("tipId")
            .equalTo(labelled.col("label"))
            .and(rows.col("fileName").equalTo(labelled.col("fileName")))
            .and(sameTree);

    return labelled
        .join(rows, references)
        .select(
            labelled.col("position"),
            labelled.col("fileName"),
            labelled.col("treeIndex"),
            labelled.col("treeName"),
            labelled.col("label"),
            rows.col("gbifId"),
            rows.col("taxonomy"))
        .groupByKey((MapFunction<Row, Integer>) row -> row.getAs("position"), Encoders.INT())
        .mapGroups(
            (MapGroupsFunction<Integer, Row, Tuple4<Integer, String, PhylogenyTaxonomy, String>>)
                PhylogenyNodeLinker::chooseOccurrence,
            NODE_LINK)
        // the same columns as the links by label
        .toDF("position", "gbifId", "taxonomy", "conflict");
  }

  /**
   * The link of one node to the occurrences referencing it, run on the executors.
   *
   * @param rows the rows of the join for the node, one per referencing occurrence, not empty. They
   *     all have the same node columns.
   */
  private static Tuple4<Integer, String, PhylogenyTaxonomy, String> chooseOccurrence(
      int position, Iterator<Row> rows) {
    Row first = rows.next();
    LabelledNode node =
        new LabelledNode(
            position,
            first.getAs("fileName"),
            first.getAs("treeIndex"),
            first.getAs("treeName"),
            first.getAs("label"));

    List<OccurrencePhylogenetic> referencing = new ArrayList<>();
    referencing.add(toOccurrence(first));
    rows.forEachRemaining(row -> referencing.add(toOccurrence(row)));

    NodeLink link = PhylogeneticTreeBuilder.chooseOccurrence(node, referencing);
    return new Tuple4<>(position, link.gbifId(), link.taxonomy(), link.conflict());
  }

  /**
   * Step 3: a link for each of the given nodes whose label matches, with the label's taxonomy and
   * no occurrence. Each distinct label is sent to the matching service once.
   */
  private Dataset<Row> linkByLabel(Dataset<Row> nodes) {
    // a local copy: a lambda using the field would serialize this linker, with its SparkSession
    MapFunction<String, PhylogenyTaxonomy> match = matchLabel;
    Dataset<Row> taxonomyByLabel =
        labelFiles.persist(
            nodes
                .select("label")
                .distinct()
                // a distinct can leave few partitions: spread the calls over the executors
                .repartition(spark.sparkContext().defaultParallelism())
                .map(
                    (MapFunction<Row, Tuple2<String, PhylogenyTaxonomy>>)
                        row -> new Tuple2<>(row.getString(0), match.call(row.getString(0))),
                    Encoders.tuple(Encoders.STRING(), Encoders.bean(PhylogenyTaxonomy.class)))
                .toDF("label", "taxonomy"));

    return nodes
        .join(taxonomyByLabel, "label")
        .select(
            col("position"),
            lit(null).cast(DataTypes.StringType).as("gbifId"),
            col("taxonomy"),
            lit(null).cast(DataTypes.StringType).as("conflict"));
  }

  /**
   * One row per Phylogenetic Material Citation row of each occurrence, see {@link
   * OccurrencePhylogenetic#from}. Occurrences without the extension are dropped.
   *
   * <p>Only the 3 columns needed are read, and an occurrence's raw record is only parsed when its
   * text has the extension's row type, so most occurrences of a dataset are skipped cheaply.
   */
  static Dataset<OccurrencePhylogenetic> extensionRows(Dataset<Occurrence> occurrences) {
    return occurrences
        // internalId isn't set in simple_occurrence, the gbifID is in the identifier
        .select(col("identifier"), col("verbatim"), col("taxon"))
        .where(col("verbatim").contains(Extension.PHYLOGENETIC_MATERIAL_CITATION.getRowType()))
        .flatMap(
            (FlatMapFunction<Row, OccurrencePhylogenetic>)
                row ->
                    OccurrencePhylogenetic.from(
                            fromJson(row.getString(1), ExtendedRecord.class),
                            gbifId(row.getString(0)),
                            fromJson(row.getString(2), MultiTaxonRecord.class))
                        .iterator(),
            EXTENSION_ROW);
  }

  /** A link, from a row with the columns position, gbifId, taxonomy and conflict */
  private static NodeLink toNodeLink(Row row) {
    return new NodeLink(
        row.getAs("position"),
        row.getAs("gbifId"),
        toTaxonomy(row.getAs("taxonomy")),
        row.getAs("conflict"));
  }

  /** An occurrence, with only what a link needs, from a row of the join with the extension rows */
  private static OccurrencePhylogenetic toOccurrence(Row row) {
    return OccurrencePhylogenetic.builder()
        .gbifId(row.getAs("gbifId"))
        .taxonomy(toTaxonomy(row.getAs("taxonomy")))
        .build();
  }

  /** A taxonomy, from a struct made by {@code Encoders.bean(PhylogenyTaxonomy.class)} */
  private static PhylogenyTaxonomy toTaxonomy(Row struct) {
    return new PhylogenyTaxonomy(
        struct.getAs("scientificName"), struct.getAs("taxonKey"), struct.getAs("matchIssues"));
  }

  /** The gbifID in an identifier JSON, null if there is none */
  private static String gbifId(String identifierJson) throws IOException {
    IdentifierRecord identifier = fromJson(identifierJson, IdentifierRecord.class);
    return identifier == null ? null : identifier.getInternalId();
  }

  /** Null for a null JSON */
  private static <T> T fromJson(String json, Class<T> type) throws IOException {
    return json == null ? null : MapperUtil.MAPPER.readValue(json, type);
  }
}
