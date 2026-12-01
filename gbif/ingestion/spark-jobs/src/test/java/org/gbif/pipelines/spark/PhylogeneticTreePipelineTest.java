package org.gbif.pipelines.spark;

import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_CONFLICTS_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_FILES_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_INVALID_FILES_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_NODES_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_NODES_MATCHED_BY_OCCURRENCE_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_NODES_MATCHED_BY_TAXONOMY_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_NODES_UNMATCHED_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_REPAIRED_FILES_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_TREES_COUNT;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_FILE_NAME;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_TIP_LABEL;
import static org.gbif.pipelines.spark.util.MapperUtil.MAPPER;
import static org.gbif.pipelines.spark.util.MapperUtil.MAPPER_NON_EMPTY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.SneakyThrows;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SparkSession;
import org.gbif.api.vocabulary.Extension;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.converters.OccurrenceJsonConverter;
import org.gbif.pipelines.core.phylogeny.PhylogenyFileMetadata;
import org.gbif.pipelines.core.phylogeny.PhylogenyFileMetadata.Status;
import org.gbif.pipelines.core.phylogeny.PhylogenyFileMetadata.TreeSummary;
import org.gbif.pipelines.core.phylogeny.PhylogenyTaxonomy;
import org.gbif.pipelines.core.ws.metadata.MetadataServiceClient;
import org.gbif.pipelines.core.ws.metadata.response.PhylogenyFile;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.IdentifierRecord;
import org.gbif.pipelines.io.avro.IssueRecord;
import org.gbif.pipelines.io.avro.MultiTaxonRecord;
import org.gbif.pipelines.io.avro.RankedNameWithAuthorship;
import org.gbif.pipelines.io.avro.TaxonRecord;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.gbif.pipelines.spark.util.SparkTestSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PhylogeneticTreePipelineTest {

  private static final String DATASET_KEY = "3a1ca64a-e5bd-49a1-abe1-9af509c1143d";
  private static final int ATTEMPT = 12;

  /** The dataset in test/resources/phylogenetics */
  private static final String REAL_DATASET_KEY = "93c64cf4-7ee1-4d7e-97cc-aab0c2d1bf64";

  private static final String NEXUS_FILE = "global_tree_renamed.nex";
  // the exponent of a branch length needs a repair
  private static final String NEXUS =
      "#NEXUS\n"
          + "BEGIN TREES;\n"
          + "\tTRANSLATE\n"
          + "\t\t1\tPuma_concolor,\n"
          + "\t\t2\tFelis_catus,\n"
          + "\t\t3\tCanis_lupus\n"
          + "\t;\n"
          + "\tTREE * UNTITLED = [&U] ((1:NaN,2:1.884795486e_05):0.9,3:NaN);\n"
          + "END;\n";

  private static final String NEWICK_FILE = "other.nwk";
  private static final String NEWICK = "(Canis_lupus:0.1,Vulpes_vulpes:0.2)Canidae;";

  private static SparkSession spark;

  @BeforeAll
  static void setUp() {
    spark = SparkTestSession.createBuilder().appName("test").getOrCreate();
  }

  @AfterAll
  static void tearDown() {
    if (spark != null) {
      spark.close();
    }
  }

  @Test
  void linkNodesTest(@TempDir Path dir) throws Exception {
    Supplier<Dataset<Occurrence>> occurrences =
        occurrences(
            occurrence("1001", "Puma_concolor", NEXUS_FILE, "2435099", "Puma concolor (L., 1771)"),
            // wrong file name, not linked: the label is matched instead
            occurrence("1002", "Felis_catus", "renamed.nex", "2435035", "Felis catus L."),
            // the label isn't in any tree
            occurrence("1003", "Lynx_lynx", NEXUS_FILE, "2435240", "Lynx lynx"),
            occurrence("1004", "Canis_lupus", NEXUS_FILE, "5219173", "Canis lupus"),
            // no extension
            occurrence("1005", null, null, "1", "Animalia"));

    Map<String, Long> metrics =
        PhylogeneticTreePipeline.run(
            spark,
            dir.toString(),
            DATASET_KEY,
            ATTEMPT,
            occurrences,
            registry(Map.of(NEXUS_FILE, NEXUS, NEWICK_FILE, NEWICK)),
            PhylogeneticTreePipelineTest::matchLabel);

    Path base = dir.resolve(DATASET_KEY + "/" + ATTEMPT);
    // exactly one CSV per tree and a metadata.json per published file
    assertEquals(
        List.of(
            NEXUS_FILE + "/UNTITLED.csv",
            NEXUS_FILE + "/metadata.json",
            NEWICK_FILE + "/metadata.json",
            NEWICK_FILE + "/tree1.csv"),
        files(base));

    // the Nexus file
    assertEquals(
        List.of(
            "label,nodeType,gbifId,scientificName,taxonKey,matchIssues",
            "Puma_concolor,TIP,1001,\"Puma concolor (L., 1771)\",2435099,",
            "Felis_catus,TIP,,,,TAXON_MATCH_NONE",
            "Canis_lupus,TIP,1004,Canis lupus,5219173,"),
        Files.readAllLines(base.resolve(NEXUS_FILE + "/UNTITLED.csv")));

    PhylogenyFileMetadata nexus = metadata(base.resolve(NEXUS_FILE));
    assertEquals(DATASET_KEY, nexus.getDatasetKey());
    assertEquals(ATTEMPT, nexus.getAttempt());
    assertEquals("NEXUS", nexus.getFormat());
    assertEquals(Status.REPAIRED, nexus.getStatus());
    assertEquals(List.of("EXPONENT_UNDERSCORE"), nexus.getRepairsApplied());
    assertTrue(nexus.getWarnings().get(0).startsWith("File was invalid and had to be repaired"));
    assertEquals(
        List.of(
            TreeSummary.builder()
                .treeName("UNTITLED")
                .csv("UNTITLED.csv")
                .tips(3)
                .internalNodes(0)
                .matchedByOccurrence(2)
                .matchedByTaxonomy(0)
                .unmatched(1)
                .conflicts(0)
                .build()),
        nexus.getTrees());

    // no occurrence references the Newick file (1004 names the Nexus one), so every node gets the
    // taxonomy of its label: Canidae (the root, an internal node) matches, the tips don't
    assertEquals(
        List.of(
            "label,nodeType,gbifId,scientificName,taxonKey,matchIssues",
            "Canidae,INTERNAL,,Canidae,9701,",
            "Canis_lupus,TIP,,,,TAXON_MATCH_NONE",
            "Vulpes_vulpes,TIP,,,,TAXON_MATCH_NONE"),
        Files.readAllLines(base.resolve(NEWICK_FILE + "/tree1.csv")));
    PhylogenyFileMetadata newick = metadata(base.resolve(NEWICK_FILE));
    assertEquals(Status.VALID, newick.getStatus());
    assertEquals(2, newick.getTrees().get(0).getTips());
    assertEquals(1, newick.getTrees().get(0).getInternalNodes());
    assertEquals(0, newick.getTrees().get(0).getMatchedByOccurrence());
    assertEquals(1, newick.getTrees().get(0).getMatchedByTaxonomy());
    assertEquals(2, newick.getTrees().get(0).getUnmatched());

    // the counts of phylogeny.yml
    Map<String, Long> expected = new LinkedHashMap<>();
    expected.put(PHYLOGENY_FILES_COUNT, 2L);
    expected.put(PHYLOGENY_REPAIRED_FILES_COUNT, 1L);
    expected.put(PHYLOGENY_INVALID_FILES_COUNT, 0L);
    expected.put(PHYLOGENY_TREES_COUNT, 2L);
    expected.put(PHYLOGENY_NODES_COUNT, 6L);
    expected.put(PHYLOGENY_NODES_MATCHED_BY_OCCURRENCE_COUNT, 2L);
    expected.put(PHYLOGENY_NODES_MATCHED_BY_TAXONOMY_COUNT, 1L);
    expected.put(PHYLOGENY_NODES_UNMATCHED_COUNT, 3L);
    expected.put(PHYLOGENY_CONFLICTS_COUNT, 0L);
    assertEquals(expected, metrics);
  }

  @Test
  void invalidFileTest(@TempDir Path dir) throws Exception {
    PhylogeneticTreePipeline.run(
        spark,
        dir.toString(),
        DATASET_KEY,
        ATTEMPT,
        // no labelled nodes, so the occurrences aren't read
        PhylogeneticTreePipelineTest::notRead,
        registry(Map.of("broken.nwk", "((A:0.1,B:0.2):0.3,C:0.4;(((")),
        PhylogeneticTreePipelineTest::matchLabel);

    Path base = dir.resolve(DATASET_KEY + "/" + ATTEMPT);
    // no CSV, only the metadata
    assertEquals(List.of("broken.nwk/metadata.json"), files(base));
    PhylogenyFileMetadata broken = metadata(base.resolve("broken.nwk"));
    assertEquals(Status.INVALID, broken.getStatus());
    assertTrue(broken.getWarnings().get(0).startsWith("File skipped: "));
  }

  @Test
  void noLinkedOccurrencesTest(@TempDir Path dir) throws Exception {
    PhylogeneticTreePipeline.run(
        spark,
        dir.toString(),
        DATASET_KEY,
        ATTEMPT,
        occurrences(occurrence("1005", null, null, "1", "Animalia")),
        registry(Map.of(NEWICK_FILE, NEWICK)),
        PhylogeneticTreePipelineTest::matchLabel);

    // the tree is still written, every node gets the taxonomy of its label
    Path csv = dir.resolve(DATASET_KEY + "/" + ATTEMPT + "/" + NEWICK_FILE + "/tree1.csv");
    assertEquals(
        List.of(
            "label,nodeType,gbifId,scientificName,taxonKey,matchIssues",
            "Canidae,INTERNAL,,Canidae,9701,",
            "Canis_lupus,TIP,,,,TAXON_MATCH_NONE",
            "Vulpes_vulpes,TIP,,,,TAXON_MATCH_NONE"),
        Files.readAllLines(csv));
  }

  @Test
  void sameSafeFileNameTest(@TempDir Path dir) throws Exception {
    PhylogeneticTreePipeline.run(
        spark,
        dir.toString(),
        DATASET_KEY,
        ATTEMPT,
        occurrences(occurrence("1005", null, null, "1", "Animalia")),
        // both are my_tree.nwk as a path segment
        registry(Map.of("my tree.nwk", "(A,B);", "my_tree.nwk", "(C,D);")),
        PhylogeneticTreePipelineTest::matchLabel);

    // written in name order, so "my tree.nwk" gets the folder name first
    Path base = dir.resolve(DATASET_KEY + "/" + ATTEMPT);
    assertEquals(
        List.of(
            "my_tree.nwk/metadata.json",
            "my_tree.nwk/tree1.csv",
            "my_tree.nwk_2/metadata.json",
            "my_tree.nwk_2/tree1.csv"),
        files(base));
    PhylogenyFileMetadata first = metadata(base.resolve("my_tree.nwk"));
    assertEquals("my tree.nwk", first.getFileName());
    assertEquals("my_tree.nwk", first.getDirectory());
    PhylogenyFileMetadata second = metadata(base.resolve("my_tree.nwk_2"));
    assertEquals("my_tree.nwk", second.getFileName());
    assertEquals("my_tree.nwk_2", second.getDirectory());
    assertTrue(Files.readAllLines(base.resolve("my_tree.nwk_2/tree1.csv")).get(1).startsWith("C,"));
  }

  @Test
  void treeWithoutLabelledNodesTest(@TempDir Path dir) throws Exception {
    String nexus =
        "#NEXUS\nBEGIN TREES;\n"
            + "\tTREE tree_a = (A:0.1,B:0.2);\n"
            + "\tTREE tree_b = (:0.1,:0.2)0.95;\n"
            + "END;\n";

    Map<String, Long> metrics =
        PhylogeneticTreePipeline.run(
            spark,
            dir.toString(),
            DATASET_KEY,
            ATTEMPT,
            occurrences(occurrence("1005", null, null, "1", "Animalia")),
            registry(Map.of("cats.nex", nexus)),
            PhylogeneticTreePipelineTest::matchLabel);

    // the tree without labelled nodes is still listed, with a CSV with only the header
    Path base = dir.resolve(DATASET_KEY + "/" + ATTEMPT + "/cats.nex");
    assertEquals(
        List.of("label,nodeType,gbifId,scientificName,taxonKey,matchIssues"),
        Files.readAllLines(base.resolve("tree_b.csv")));
    PhylogenyFileMetadata metadata = metadata(base);
    assertEquals(
        TreeSummary.builder().treeName("tree_b").csv("tree_b.csv").build(),
        metadata.getTrees().get(1));
    assertTrue(metadata.getWarnings().get(0).startsWith("Tree 'tree_b' has no labelled nodes"));
    assertEquals(2L, metrics.get(PHYLOGENY_TREES_COUNT));
  }

  @Test
  void noTreesTest(@TempDir Path dir) throws Exception {
    Map<String, Long> metrics =
        PhylogeneticTreePipeline.run(
            spark,
            dir.toString(),
            DATASET_KEY,
            ATTEMPT,
            PhylogeneticTreePipelineTest::notRead,
            registry(Map.of()),
            PhylogeneticTreePipelineTest::matchLabel);

    assertFalse(Files.exists(dir.resolve(DATASET_KEY)));
    assertEquals(0L, metrics.get(PHYLOGENY_FILES_COUNT));
    assertTrue(metrics.values().stream().allMatch(count -> count == 0));
  }

  @Test
  void validateConfigTest() {
    PipelinesConfig config = new PipelinesConfig();
    assertThrows(
        IllegalStateException.class, () -> PhylogeneticTreePipeline.validateConfig(config));
    config.getPhylogenyConfig().setOutputPath("/mnt/phylogeny");
    PhylogeneticTreePipeline.validateConfig(config);
  }

  @Test
  void csvValueTest() {
    assertEquals("", PhylogenyOutputWriter.csvValue(null));
    assertEquals("Puma", PhylogenyOutputWriter.csvValue("Puma"));
    assertEquals("\"Puma, L.\"", PhylogenyOutputWriter.csvValue("Puma, L."));
    assertEquals("\"say \"\"hi\"\"\"", PhylogenyOutputWriter.csvValue("say \"hi\""));
  }

  @Test
  void safeNameTest() {
    assertEquals("global_tree.nex", PhylogenyOutputWriter.safeName("global_tree.nex"));
    assertEquals("my_tree_1_", PhylogenyOutputWriter.safeName("my tree/1:"));
    assertEquals("_..", PhylogenyOutputWriter.safeName(".."));
  }

  /**
   * A real dataset of the test environment: its simple_occurrence Parquet, as the interpretation
   * writes it, and its tree file.
   */
  @Test
  void simpleOccurrenceTest(@TempDir Path dir) throws Exception {
    Path dataset = Path.of(getClass().getResource("/phylogenetics/" + REAL_DATASET_KEY).toURI());
    String file = "example_tree.nex";

    Map<String, Long> metrics =
        PhylogeneticTreePipeline.run(
            spark,
            dir.toString(),
            REAL_DATASET_KEY,
            ATTEMPT,
            () ->
                PhylogeneticTreePipeline.readOccurrences(
                    spark, dataset.resolve("simple_occurrence").toString()),
            registry(Map.of(file, Files.readString(dataset.resolve(file)))),
            PhylogeneticTreePipelineTest::matchLabel);

    Path base = dir.resolve(REAL_DATASET_KEY + "/" + ATTEMPT);
    assertEquals(
        List.of(
            "label,nodeType,gbifId,scientificName,taxonKey,matchIssues",
            // also referenced by 1199933003, same taxon
            "Human,TIP,1199933001,\"Homo sapiens Linnaeus, 1758\",6MB3T,",
            "Chimpanzee,TIP,1199933004,\"Pan troglodytes (Blumenbach, 1775)\",4C92G,",
            "Gorilla,TIP,1199933005,\"Gorilla gorilla (Savage & Wyman, 1847)\",3H3C9,",
            "Orangutan,TIP,1199933006,\"Pongo pygmaeus (Linnaeus, 1760)\",4LTT2,",
            "Gibbon,TIP,1199933007,\"Hylobates lar (Linnaeus, 1771)\",3NFRS,",
            "Mouse,TIP,1199933008,\"Mus (Mus) musculus Linnaeus, 1758\",44NK3,",
            "Rat,TIP,1199933009,\"Rattus norvegicus (Berkenhout, 1769)\",4RM67,",
            "Chicken,TIP,1199933010,\"Gallus gallus (Linnaeus, 1758)\",3F72J,",
            // no occurrence references it
            "Lizard,TIP,,,,TAXON_MATCH_NONE"),
        Files.readAllLines(base.resolve(file + "/example_tree.csv")));

    assertEquals(Status.VALID, metadata(base.resolve(file)).getStatus());
    assertEquals(8L, metrics.get(PHYLOGENY_NODES_MATCHED_BY_OCCURRENCE_COUNT));
    assertEquals(1L, metrics.get(PHYLOGENY_NODES_UNMATCHED_COUNT));
    assertEquals(0L, metrics.get(PHYLOGENY_CONFLICTS_COUNT));
  }

  /** Occurrences for a run that must not read them */
  private static Dataset<Occurrence> notRead() {
    throw new AssertionError("Occurrences must not be read without labelled nodes");
  }

  /** Only Canidae matches a taxon */
  private static PhylogenyTaxonomy matchLabel(String label) {
    return label.equals("Canidae")
        ? new PhylogenyTaxonomy("Canidae", "9701", null)
        : new PhylogenyTaxonomy(null, null, "TAXON_MATCH_NONE");
  }

  private static MetadataServiceClient registry(Map<String, String> files) {
    return new MetadataServiceClient() {
      @Override
      public List<PhylogenyFile> getPhylogenyFiles(String datasetKey) {
        return files.keySet().stream()
            .sorted()
            .map(
                f ->
                    PhylogenyFile.builder()
                        .fileName(f)
                        .format(f.endsWith(".nex") ? "NEXUS" : "NEWICK")
                        .build())
            .collect(Collectors.toList());
      }

      @Override
      public String getPhylogenyFileContent(String datasetKey, String fileName) {
        return files.get(fileName);
      }
    };
  }

  private static Supplier<Dataset<Occurrence>> occurrences(Occurrence... occurrences) {
    return () -> spark.createDataset(Arrays.asList(occurrences), Encoders.bean(Occurrence.class));
  }

  @SneakyThrows
  private static Occurrence occurrence(
      String gbifId, String tipId, String fileName, String taxonKey, String scientificName) {
    Map<String, List<Map<String, String>>> extensions = new HashMap<>();
    if (tipId != null) {
      Map<String, String> row = new HashMap<>();
      row.put(PHYLOGENETIC_TREE_TIP_LABEL, tipId);
      row.put(PHYLOGENETIC_TREE_FILE_NAME, fileName);
      extensions.put(
          Extension.PHYLOGENETIC_MATERIAL_CITATION.getRowType(), Collections.singletonList(row));
    }
    ExtendedRecord verbatim =
        ExtendedRecord.newBuilder()
            .setId(gbifId)
            .setCoreTerms(Map.of("http://rs.tdwg.org/dwc/terms/occurrenceID", gbifId))
            .setExtensions(extensions)
            .build();
    IdentifierRecord identifier =
        IdentifierRecord.newBuilder().setId(gbifId).setInternalId(gbifId).build();
    MultiTaxonRecord taxon =
        MultiTaxonRecord.newBuilder()
            .setId(gbifId)
            .setTaxonRecords(
                new ArrayList<>(
                    List.of(
                        TaxonRecord.newBuilder()
                            .setId(gbifId)
                            .setDatasetKey(OccurrenceJsonConverter.DEFAULT_TAXONOMY_KEY)
                            .setUsage(
                                RankedNameWithAuthorship.newBuilder()
                                    .setKey(taxonKey)
                                    .setName(scientificName)
                                    .build())
                            .setIssues(IssueRecord.newBuilder().build())
                            .build())))
            .build();

    // as in simple_occurrence: no internalId, the gbifID is in the identifier
    return Occurrence.builder()
        .id(gbifId)
        .verbatim(MAPPER_NON_EMPTY.writeValueAsString(verbatim))
        .identifier(MAPPER_NON_EMPTY.writeValueAsString(identifier))
        .taxon(MAPPER_NON_EMPTY.writeValueAsString(taxon))
        .build();
  }

  /** Files under the directory, relative to it, sorted. */
  private static List<String> files(Path base) throws Exception {
    try (Stream<Path> paths = Files.walk(base)) {
      return paths
          .filter(Files::isRegularFile)
          .map(p -> base.relativize(p).toString())
          .sorted()
          .collect(Collectors.toList());
    }
  }

  private static PhylogenyFileMetadata metadata(Path dir) throws Exception {
    return MAPPER.readValue(dir.resolve("metadata.json").toFile(), PhylogenyFileMetadata.class);
  }
}
