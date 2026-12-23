package org.gbif.pipelines.spark;

import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_CONFLICTS_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_FILES_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_INVALID_FILES_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_NODES_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_NODES_MATCHED_BY_OCCURRENCE_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_NODES_MATCHED_BY_TAXONOMY_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_NODES_UNMATCHED_COUNT;
import static org.gbif.pipelines.common.PipelinesVariables.Metrics.PHYLOGENY_TREES_COUNT;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_FILE_NAME;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_NAME;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_TIP_ID;
import static org.gbif.pipelines.spark.Directories.PHYLOGENETICS;
import static org.gbif.pipelines.spark.Directories.SIMPLE_OCCURRENCE;
import static org.gbif.pipelines.spark.util.MapperUtil.MAPPER;
import static org.gbif.pipelines.spark.util.MapperUtil.MAPPER_NON_EMPTY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;
import lombok.SneakyThrows;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SparkSession;
import org.gbif.api.vocabulary.Extension;
import org.gbif.pipelines.core.converters.OccurrenceJsonConverter;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.LabelledNode;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.NodeLink;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.NodeRow;
import org.gbif.pipelines.core.phylogeny.PhylogeneticTreeBuilder.PhylogeneticTree;
import org.gbif.pipelines.core.phylogeny.PhylogenyFileMetadata;
import org.gbif.pipelines.core.phylogeny.PhylogenyFileMetadata.TreeSummary;
import org.gbif.pipelines.core.phylogeny.PhylogenyTaxonomy;
import org.gbif.pipelines.core.phylogeny.TreeParseResult;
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

  /** Rows of a file without trees, never read */
  private static final Function<PhylogeneticTree, Iterator<NodeRow>> NO_ROWS =
      tree -> Collections.emptyIterator();

  private static final String NEXUS_FILE = "global_tree_renamed.nex";
  private static final String NEXUS =
      "#NEXUS\n"
          + "BEGIN TREES;\n"
          + "\tTRANSLATE\n"
          + "\t\t1\tPuma_concolor,\n"
          + "\t\t2\tFelis_catus,\n"
          + "\t\t3\tCanis_lupus\n"
          + "\t;\n"
          + "\tTREE * UNTITLED = [&U] ((1:NaN,2:1.884795486e-05):0.9,3:NaN);\n"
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

    Path base = dir.resolve(DATASET_KEY + "/" + PHYLOGENETICS);
    // exactly a full and a simplified CSV per tree and a metadata.json per published file, and the
    // attempt complete
    assertEquals(
        List.of(
            NEXUS_FILE + "/0.csv.gz",
            NEXUS_FILE + "/0_simplified.csv.gz",
            NEXUS_FILE + "/metadata.json",
            NEWICK_FILE + "/0.csv.gz",
            NEWICK_FILE + "/0_simplified.csv.gz",
            NEWICK_FILE + "/metadata.json"),
        files(base));

    // the Nexus file, every node, also the unlabelled root and clade
    assertEquals(
        List.of(
            "nodeId,parentId,label,branchLength,support,gbifId,scientificName,taxonKey,"
                + "matchIssues",
            "0,,,,,,,,",
            "1,0,,0.9,,,,,",
            "2,1,Puma_concolor,,,1001,\"Puma concolor (L., 1771)\",2435099,",
            "3,1,Felis_catus,0.00001884795486,,,,,",
            "4,0,Canis_lupus,,,1004,Canis lupus,5219173,"),
        gzipLines(base.resolve(NEXUS_FILE + "/0.csv.gz")));

    // the same rows with only the taxonomy
    assertEquals(
        List.of(
            "nodeId,taxonKey,scientificName,gbifId,matchIssues",
            "0,,,,",
            "1,,,,",
            "2,2435099,\"Puma concolor (L., 1771)\",1001,",
            "3,,,,",
            "4,5219173,Canis lupus,1004,"),
        gzipLines(base.resolve(NEXUS_FILE + "/0_simplified.csv.gz")));

    PhylogenyFileMetadata nexus = metadata(base.resolve(NEXUS_FILE));
    assertEquals(DATASET_KEY, nexus.getDatasetKey());
    assertEquals(ATTEMPT, nexus.getAttempt());
    assertEquals("NEXUS", nexus.getFormat());
    assertTrue(nexus.isValid());
    assertTrue(nexus.getWarnings().isEmpty());
    assertEquals(
        List.of(
            TreeSummary.builder()
                .index(0)
                .treeName("* UNTITLED")
                .csv("0.csv.gz")
                .simplifiedCsv("0_simplified.csv.gz")
                .tips(3)
                .internalNodes(2)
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
            "nodeId,parentId,label,branchLength,support,gbifId,scientificName,taxonKey,"
                + "matchIssues",
            "0,,Canidae,,,,Canidae,9701,",
            "1,0,Canis_lupus,0.1,,,,,",
            "2,0,Vulpes_vulpes,0.2,,,,,"),
        gzipLines(base.resolve(NEWICK_FILE + "/0.csv.gz")));
    assertEquals(
        List.of(
            "nodeId,taxonKey,scientificName,gbifId,matchIssues",
            "0,9701,Canidae,,",
            "1,,,,",
            "2,,,,"),
        gzipLines(base.resolve(NEWICK_FILE + "/0_simplified.csv.gz")));
    PhylogenyFileMetadata newick = metadata(base.resolve(NEWICK_FILE));
    assertTrue(newick.isValid());
    assertEquals(2, newick.getTrees().get(0).getTips());
    assertEquals(1, newick.getTrees().get(0).getInternalNodes());
    assertEquals(0, newick.getTrees().get(0).getMatchedByOccurrence());
    assertEquals(1, newick.getTrees().get(0).getMatchedByTaxonomy());
    assertEquals(2, newick.getTrees().get(0).getUnmatched());

    // the counts of phylogeny.yml
    Map<String, Long> expected = new LinkedHashMap<>();
    expected.put(PHYLOGENY_FILES_COUNT, 2L);
    expected.put(PHYLOGENY_INVALID_FILES_COUNT, 0L);
    expected.put(PHYLOGENY_TREES_COUNT, 2L);
    // all nodes, labelled or not
    expected.put(PHYLOGENY_NODES_COUNT, 8L);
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

    Path base = dir.resolve(DATASET_KEY + "/" + PHYLOGENETICS);
    // no CSV, only the metadata
    assertEquals(List.of("broken.nwk/metadata.json"), files(base));
    PhylogenyFileMetadata broken = metadata(base.resolve("broken.nwk"));
    assertFalse(broken.isValid());
    assertTrue(broken.getWarnings().get(0).startsWith("File skipped: "));
    // the test registry reads every file as valid
    assertEquals("The registry reads the file as valid", broken.getWarnings().get(1));
  }

  @Test
  void unsupportedFormatIsNotADisagreementTest(@TempDir Path dir) throws Exception {
    PhylogeneticTreePipeline.run(
        spark,
        dir.toString(),
        DATASET_KEY,
        ATTEMPT,
        PhylogeneticTreePipelineTest::notRead,
        // valid for the registry, not supported here
        registry(Map.of("tree.xml", "<phyloxml><phylogeny/></phyloxml>")),
        PhylogeneticTreePipelineTest::matchLabel);

    PhylogenyFileMetadata xml =
        metadata(dir.resolve(DATASET_KEY + "/" + PHYLOGENETICS + "/tree.xml"));
    assertFalse(xml.isValid());
    assertEquals(List.of("File skipped: Unsupported format: PHYLOXML"), xml.getWarnings());
    assertEquals("PHYLOXML", xml.getFormat());
  }

  @Test
  void notValidInRegistryIsNotDownloadedTest(@TempDir Path dir) throws Exception {
    MetadataServiceClient registry =
        new MetadataServiceClient() {
          @Override
          public Optional<List<PhylogenyFile>> getPhylogenyFiles(String datasetKey) {
            PhylogenyFile file =
                PhylogenyFile.builder()
                    .fileName("global_tree.nex")
                    .format("NEXUS")
                    .valid(false)
                    .error("failed to parse number from \"1.88e_05\"")
                    .build();
            return Optional.of(List.of(file));
          }

          @Override
          public String getPhylogenyFileContent(String datasetKey, String fileName) {
            throw new AssertionError("A file not valid in the registry must not be downloaded");
          }
        };

    Map<String, Long> metrics =
        PhylogeneticTreePipeline.run(
            spark,
            dir.toString(),
            DATASET_KEY,
            ATTEMPT,
            PhylogeneticTreePipelineTest::notRead,
            registry,
            PhylogeneticTreePipelineTest::matchLabel);

    // as if it had been parsed here: skipped with the registry's error
    PhylogenyFileMetadata metadata =
        metadata(dir.resolve(DATASET_KEY + "/" + PHYLOGENETICS + "/global_tree.nex"));
    assertFalse(metadata.isValid());
    assertEquals("NEXUS", metadata.getFormat());
    assertEquals(
        List.of("File skipped: failed to parse number from \"1.88e_05\""), metadata.getWarnings());
    assertEquals(1L, metrics.get(PHYLOGENY_INVALID_FILES_COUNT));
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
    Path csv = dir.resolve(DATASET_KEY + "/" + PHYLOGENETICS + "/" + NEWICK_FILE + "/0.csv.gz");
    assertEquals(
        List.of(
            "nodeId,parentId,label,branchLength,support,gbifId,scientificName,taxonKey,"
                + "matchIssues",
            "0,,Canidae,,,,Canidae,9701,",
            "1,0,Canis_lupus,0.1,,,,,",
            "2,0,Vulpes_vulpes,0.2,,,,,"),
        gzipLines(csv));
  }

  @Test
  void fullAndSimplifiedCsvsTest(@TempDir Path dir) throws Exception {
    PhylogeneticTreePipeline.run(
        spark,
        dir.toString(),
        DATASET_KEY,
        ATTEMPT,
        occurrences(occurrence("1005", null, null, "1", "Animalia")),
        // an unlabelled root, a support value, a higher rank match, no match and a match
        registry(
            Map.of("issues.nwk", "((Ephedra_sinica:0.1,Ambiguous_name:0.2)95:0.3,Canidae:0.4);")),
        PhylogeneticTreePipelineTest::matchLabel);

    Path base = dir.resolve(DATASET_KEY + "/" + PHYLOGENETICS + "/issues.nwk");
    // TAXON_MATCH_NONE isn't written, the other issues are
    assertEquals(
        List.of(
            "nodeId,parentId,label,branchLength,support,gbifId,scientificName,taxonKey,"
                + "matchIssues",
            "0,,,,,,,,",
            "1,0,,0.3,95,,,,",
            "2,1,Ephedra_sinica,0.1,,,Ephedrales,C6XMM,TAXON_MATCH_HIGHERRANK",
            "3,1,Ambiguous_name,0.2,,,,,TAXON_MATCH_AMBIGUOUS",
            "4,0,Canidae,0.4,,,Canidae,9701,"),
        gzipLines(base.resolve("0.csv.gz")));
    // the same rows, only the taxonomy
    assertEquals(
        List.of(
            "nodeId,taxonKey,scientificName,gbifId,matchIssues",
            "0,,,,",
            "1,,,,",
            "2,C6XMM,Ephedrales,,TAXON_MATCH_HIGHERRANK",
            "3,,,,TAXON_MATCH_AMBIGUOUS",
            "4,9701,Canidae,,"),
        gzipLines(base.resolve("0_simplified.csv.gz")));

    // the counts still say which nodes matched nothing
    TreeSummary tree = metadata(base).getTrees().get(0);
    assertEquals(2, tree.getMatchedByTaxonomy());
    assertEquals(1, tree.getUnmatched());
  }

  @Test
  void branchLengthsCsvTest(@TempDir Path dir) throws Exception {
    PhylogeneticTreePipeline.run(
        spark,
        dir.toString(),
        DATASET_KEY,
        ATTEMPT,
        occurrences(occurrence("1005", null, null, "1", "Animalia")),
        // a root with a length, a zero length, an exponent and a tip without length
        registry(Map.of("lengths.nwk", "(A:0,B:1.8e-5,C)R:0.5;")),
        PhylogeneticTreePipelineTest::matchLabel);

    Path csv = dir.resolve(DATASET_KEY + "/" + PHYLOGENETICS + "/lengths.nwk/0.csv.gz");
    // nodeId,parentId,label,branchLength
    assertEquals(
        List.of("0,,R,0.5", "1,0,A,0", "2,0,B,0.000018", "3,0,C,"),
        gzipLines(csv).stream()
            .skip(1)
            .map(line -> String.join(",", List.of(line.split(",", -1)).subList(0, 4)))
            .toList());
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
    Path base = dir.resolve(DATASET_KEY + "/" + PHYLOGENETICS);
    assertEquals(
        List.of(
            "my_tree.nwk/0.csv.gz",
            "my_tree.nwk/0_simplified.csv.gz",
            "my_tree.nwk/metadata.json",
            "my_tree.nwk_2/0.csv.gz",
            "my_tree.nwk_2/0_simplified.csv.gz",
            "my_tree.nwk_2/metadata.json"),
        files(base));
    PhylogenyFileMetadata first = metadata(base.resolve("my_tree.nwk"));
    assertEquals("my tree.nwk", first.getFileName());
    assertEquals("my_tree.nwk", first.getDirectory());
    PhylogenyFileMetadata second = metadata(base.resolve("my_tree.nwk_2"));
    assertEquals("my_tree.nwk", second.getFileName());
    assertEquals("my_tree.nwk_2", second.getDirectory());
    // the first tip, after the unlabelled root
    assertTrue(gzipLines(base.resolve("my_tree.nwk_2/0.csv.gz")).get(2).startsWith("1,0,C,"));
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

    // the tree without labelled nodes is still listed, with its nodes and no taxonomy
    Path base = dir.resolve(DATASET_KEY + "/" + PHYLOGENETICS + "/cats.nex");
    assertEquals(
        List.of(
            "nodeId,parentId,label,branchLength,support,gbifId,scientificName,taxonKey,"
                + "matchIssues",
            "0,,,,0.95,,,,",
            "1,0,,0.1,,,,,",
            "2,0,,0.2,,,,,"),
        gzipLines(base.resolve("1.csv.gz")));
    // no taxonomy, the support value is only in the full CSV
    assertEquals(
        List.of("nodeId,taxonKey,scientificName,gbifId,matchIssues", "0,,,,", "1,,,,", "2,,,,"),
        gzipLines(base.resolve("1_simplified.csv.gz")));
    PhylogenyFileMetadata metadata = metadata(base);
    assertEquals(
        TreeSummary.builder()
            .index(1)
            .treeName("tree_b")
            .csv("1.csv.gz")
            .simplifiedCsv("1_simplified.csv.gz")
            .tips(2)
            .internalNodes(1)
            .build(),
        metadata.getTrees().get(1));
    assertTrue(metadata.getWarnings().get(0).startsWith("Tree 'tree_b' has no labelled nodes"));
    assertEquals(2L, metrics.get(PHYLOGENY_TREES_COUNT));
  }

  @Test
  void noTreesTest(@TempDir Path dir) throws Exception {
    // trees from when the dataset published them, and what a failed run left
    Path datasetDir = attempts(dir, "1", String.valueOf(ATTEMPT));
    Files.createDirectories(datasetDir.resolve(PhylogenyOutputWriter.PHYLOGENETICS_TMP));

    Map<String, Long> metrics =
        PhylogeneticTreePipeline.run(
            spark,
            dir.toString(),
            DATASET_KEY,
            ATTEMPT,
            PhylogeneticTreePipelineTest::notRead,
            registry(Map.of()),
            PhylogeneticTreePipelineTest::matchLabel);

    // only the trees are deleted, the attempts are kept
    assertEquals(List.of("1", String.valueOf(ATTEMPT)), names(datasetDir));
    assertEquals(List.of(SIMPLE_OCCURRENCE), names(datasetDir.resolve("1")));
    assertEquals(0L, metrics.get(PHYLOGENY_FILES_COUNT));
    assertTrue(metrics.values().stream().allMatch(count -> count == 0));
  }

  @Test
  void noArchiveKeepsTreesTest(@TempDir Path dir) throws Exception {
    Path datasetDir = attempts(dir, "1");

    Map<String, Long> metrics =
        PhylogeneticTreePipeline.run(
            spark,
            dir.toString(),
            DATASET_KEY,
            ATTEMPT,
            PhylogeneticTreePipelineTest::notRead,
            // the registry answers 404
            new MetadataServiceClient() {
              @Override
              public Optional<List<PhylogenyFile>> getPhylogenyFiles(String datasetKey) {
                return Optional.empty();
              }
            },
            PhylogeneticTreePipelineTest::matchLabel);

    assertEquals(List.of("1", PHYLOGENETICS), names(datasetDir));
    assertTrue(metrics.values().stream().allMatch(count -> count == 0));
  }

  @Test
  void failedDownloadKeepsTreesTest(@TempDir Path dir) throws Exception {
    Path datasetDir = attempts(dir, "1");
    // listed, but the download fails after the retries
    MetadataServiceClient registry =
        new MetadataServiceClient() {
          @Override
          public Optional<List<PhylogenyFile>> getPhylogenyFiles(String datasetKey) {
            return Optional.of(
                List.of(PhylogenyFile.builder().fileName(NEWICK_FILE).valid(true).build()));
          }

          @Override
          public String getPhylogenyFileContent(String datasetKey, String fileName) {
            throw new IllegalStateException("registry down");
          }
        };

    assertThrows(
        IllegalStateException.class,
        () ->
            PhylogeneticTreePipeline.run(
                spark,
                dir.toString(),
                DATASET_KEY,
                ATTEMPT,
                PhylogeneticTreePipelineTest::notRead,
                registry,
                PhylogeneticTreePipelineTest::matchLabel));

    assertEquals(List.of("1", PHYLOGENETICS), names(datasetDir));
  }

  @Test
  void linksToOccurrencesOrLabelsTest(@TempDir Path dir) throws IOException {
    Supplier<Dataset<Occurrence>> occurrences =
        occurrences(
            occurrence("1", "Puma", "cats.nex", "tree_a", "10", "Puma"),
            // no tree: every tree of the file
            occurrence("2", "Puma", "cats.nex", null, "10", "Puma"),
            occurrence("3", "Puma", "cats.nex", "tree_b", "10", "Puma"),
            occurrence("4", "Puma", "dogs.nex", null, "10", "Puma"),
            // an unnamed tree is only referenced without tree name
            occurrence("5", "Canis", "dogs.nwk", "tree1", "20", "Canis"),
            occurrence("6", "Canis", "dogs.nwk", null, "20", "Canis"),
            // different taxonKeys: a conflict
            occurrence("8", "Lynx", "cats.nex", null, "31", "Lynx"),
            occurrence("7", "Lynx", "cats.nex", null, "30", "Lynx"));

    List<NodeLink> links = new ArrayList<>();
    try (PhylogenyNodeLinker linker =
        new PhylogenyNodeLinker(
            spark,
            local(dir),
            dir.toString(),
            DATASET_KEY,
            occurrences,
            PhylogeneticTreePipelineTest::matchLabel)) {
      linker
          .link(
              List.of(
                  new LabelledNode(0, "cats.nex", 0, "tree_a", "Puma"),
                  new LabelledNode(2, "cats.nex", 0, "tree_a", "Lynx"),
                  new LabelledNode(5, "dogs.nwk", 0, null, "Canis"),
                  // no occurrence references them, their labels are matched
                  new LabelledNode(7, "cats.nex", 0, "tree_a", "Canidae"),
                  new LabelledNode(9, "cats.nex", 0, "tree_a", "Felis")))
          .forEachRemaining(links::add);
    }
    // the label files are deleted
    assertFalse(
        Files.exists(dir.resolve(DATASET_KEY).resolve(PhylogenyLabelFiles.PHYLOGENETICS_LABELS)));

    // in the order of the positions
    assertEquals(List.of(0, 2, 5, 7, 9), links.stream().map(NodeLink::position).toList());
    // the lowest gbifID of 1 and 2: 3 names another tree, 4 another file
    NodeLink puma = links.get(0);
    assertEquals("1", puma.gbifId());
    assertEquals("10", puma.taxonomy().getTaxonKey());
    assertNull(puma.conflict());
    NodeLink lynx = links.get(1);
    assertEquals("7", lynx.gbifId());
    assertEquals(
        "Node 'Lynx' in tree 'tree_a' is referenced by occurrences with different taxonKeys: "
            + "7 (taxonKey 30), 8 (taxonKey 31); using 7",
        lynx.conflict());
    assertEquals("6", links.get(2).gbifId());
    assertEquals(new NodeLink(7, null, matchLabel("Canidae"), null), links.get(3));
    assertEquals(new NodeLink(9, null, matchLabel("Felis"), null), links.get(4));
  }

  @Test
  void mayUseExtensionTest(@TempDir Path dir) throws IOException {
    Path metrics = dir.resolve("archive-to-verbatim.yml");
    // not a DwC-A, or an attempt without the file: the occurrences are read
    assertTrue(PhylogeneticTreePipeline.mayUseExtension(local(dir), metrics.toString()));

    Files.writeString(
        metrics,
        "archiveToErCount: 10\nextension_rs_PhylogeneticMaterialCitation: 3\n"
            + "extension_rs_Multimedia: 5\n");
    assertTrue(PhylogeneticTreePipeline.mayUseExtension(local(dir), metrics.toString()));

    // other extensions only, or none of the records
    Files.writeString(metrics, "archiveToErCount: 10\nextension_rs_Multimedia: 5\n");
    assertFalse(PhylogeneticTreePipeline.mayUseExtension(local(dir), metrics.toString()));
    Files.writeString(
        metrics, "archiveToErCount: 10\nextension_rs_PhylogeneticMaterialCitation: 0\n");
    assertFalse(PhylogeneticTreePipeline.mayUseExtension(local(dir), metrics.toString()));

    // can't be read
    Files.writeString(metrics, "");
    assertTrue(PhylogeneticTreePipeline.mayUseExtension(local(dir), metrics.toString()));
  }

  @Test
  void csvValueTest() {
    assertEquals("", PhylogenyOutputWriter.csvValue(null));
    assertEquals("Puma", PhylogenyOutputWriter.csvValue("Puma"));
    assertEquals("\"Puma, L.\"", PhylogenyOutputWriter.csvValue("Puma, L."));
    assertEquals("\"say \"\"hi\"\"\"", PhylogenyOutputWriter.csvValue("say \"hi\""));
  }

  @Test
  void rerunKeepsAttemptUntilCompleteTest(@TempDir Path dir) throws Exception {
    Path attemptDir = dir.resolve(DATASET_KEY + "/" + PHYLOGENETICS);
    TreeParseResult file = TreeParseResult.builder().fileName("tree.nex").valid(true).build();
    PhylogenyOutputWriter first =
        new PhylogenyOutputWriter(local(dir), dir.toString(), DATASET_KEY, ATTEMPT);
    first.write(file, List.of(), NO_ROWS);
    first.complete();

    // a rerun that fails before completing
    PhylogenyOutputWriter rerun =
        new PhylogenyOutputWriter(local(dir), dir.toString(), DATASET_KEY, ATTEMPT);
    rerun.write(
        TreeParseResult.builder().fileName("new.nex").valid(true).build(), List.of(), NO_ROWS);

    // the complete attempt is still there
    assertEquals(List.of("tree.nex/metadata.json"), files(attemptDir));

    // and is replaced by the next run that completes
    PhylogenyOutputWriter next =
        new PhylogenyOutputWriter(local(dir), dir.toString(), DATASET_KEY, ATTEMPT);
    next.write(
        TreeParseResult.builder().fileName("new.nex").valid(true).build(), List.of(), NO_ROWS);
    next.complete();
    assertEquals(List.of("new.nex/metadata.json"), files(attemptDir));
    // no phylogenetics_tmp or phylogenetics_old left
    assertEquals(List.of(PHYLOGENETICS), names(dir.resolve(DATASET_KEY)));
  }

  /**
   * Attempt folders of the dataset, each with the interpretation's simple_occurrence, and the trees
   * of a file in the dataset folder
   */
  private static Path attempts(Path dir, String... names) throws IOException {
    Path datasetDir = dir.resolve(DATASET_KEY);
    for (String name : names) {
      Files.createDirectories(datasetDir.resolve(name).resolve(SIMPLE_OCCURRENCE));
    }
    Files.createDirectories(datasetDir.resolve(PHYLOGENETICS).resolve("tree.nex"));
    return datasetDir;
  }

  private static List<String> names(Path dir) throws IOException {
    try (Stream<Path> paths = Files.list(dir)) {
      return paths.map(p -> p.getFileName().toString()).sorted().toList();
    }
  }

  /** The lines of a gzipped CSV */
  private static List<String> gzipLines(Path file) throws IOException {
    try (BufferedReader reader =
        new BufferedReader(
            new InputStreamReader(
                new GZIPInputStream(Files.newInputStream(file)), StandardCharsets.UTF_8))) {
      return reader.lines().toList();
    }
  }

  /** The local file system, as the writer gets it for a path without scheme in tests */
  private static FileSystem local(Path dir) throws IOException {
    return PhylogenyOutputWriter.fileSystem(dir.toString(), new Configuration());
  }

  @Test
  void safeNameTest() {
    assertEquals("global_tree.nex", PhylogenyOutputWriter.safeName("global_tree.nex"));
    assertEquals("my_tree_1_", PhylogenyOutputWriter.safeName("my tree/1:"));
    assertEquals("_..", PhylogenyOutputWriter.safeName(".."));
  }

  /** Occurrences for a run that must not read them */
  private static Dataset<Occurrence> notRead() {
    throw new AssertionError("Occurrences must not be read without labelled nodes");
  }

  /** Only Canidae matches a taxon */
  private static PhylogenyTaxonomy matchLabel(String label) {
    return switch (label) {
      case "Canidae" -> new PhylogenyTaxonomy("Canidae", "9701", null);
        // only the order of the species matches
      case "Ephedra_sinica" -> new PhylogenyTaxonomy(
          "Ephedrales", "C6XMM", "TAXON_MATCH_HIGHERRANK");
        // no match, with another issue saying why
      case "Ambiguous_name" -> new PhylogenyTaxonomy(
          null, null, "TAXON_MATCH_NONE|TAXON_MATCH_AMBIGUOUS");
      default -> new PhylogenyTaxonomy(null, null, "TAXON_MATCH_NONE");
    };
  }

  /** The format the registry lists for the file */
  private static String format(String fileName) {
    if (fileName.endsWith(".xml")) {
      return "PHYLOXML";
    }
    return fileName.endsWith(".nex") ? "NEXUS" : "NEWICK";
  }

  private static MetadataServiceClient registry(Map<String, String> files) {
    return new MetadataServiceClient() {
      @Override
      public Optional<List<PhylogenyFile>> getPhylogenyFiles(String datasetKey) {
        return Optional.of(
            files.keySet().stream()
                .sorted()
                .map(
                    f ->
                        PhylogenyFile.builder()
                            .fileName(f)
                            .format(format(f))
                            // the registry can read every file
                            .valid(true)
                            .build())
                .collect(Collectors.toList()));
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

  private static Occurrence occurrence(
      String gbifId, String tipId, String fileName, String taxonKey, String scientificName) {
    return occurrence(gbifId, tipId, fileName, null, taxonKey, scientificName);
  }

  @SneakyThrows
  private static Occurrence occurrence(
      String gbifId,
      String tipId,
      String fileName,
      String treeName,
      String taxonKey,
      String scientificName) {
    Map<String, List<Map<String, String>>> extensions = new HashMap<>();
    if (tipId != null) {
      Map<String, String> row = new HashMap<>();
      row.put(PHYLOGENETIC_TREE_TIP_ID, tipId);
      row.put(PHYLOGENETIC_TREE_FILE_NAME, fileName);
      if (treeName != null) {
        row.put(PHYLOGENETIC_TREE_NAME, treeName);
      }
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
