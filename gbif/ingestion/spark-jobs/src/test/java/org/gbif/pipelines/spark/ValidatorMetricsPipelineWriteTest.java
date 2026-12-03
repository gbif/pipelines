package org.gbif.pipelines.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.File;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Optional;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ValidatorMetricsPipelineWriteTest {

  @Rule public TemporaryFolder folder = new TemporaryFolder();

  /** The coordinator reads the file as UTF-8 JSON: names outside ASCII must survive. */
  @Test
  public void writesUtf8ReadableJson() throws Exception {
    FileSystem fs = FileSystem.getLocal(new Configuration());
    String path = new File(folder.getRoot(), "collect-metrics.json").getAbsolutePath();
    String json = "{\"fileInfos\":[{\"fileName\":\"søer.csv\",\"rowType\":\"Ærø – 中文\"}]}";

    ValidatorMetricsPipeline.writeMetricsJson(fs, path, json);

    JsonNode node;
    try (InputStream in = fs.open(new Path(path))) {
      node = new ObjectMapper().readTree(in);
    }
    assertEquals("søer.csv", node.at("/fileInfos/0/fileName").asText());
    assertEquals("Ærø – 中文", node.at("/fileInfos/0/rowType").asText());
  }

  /** The terms the DwC-A to verbatim step wrote are used, so declared empty columns count as 0. */
  @Test
  public void readsTheArchiveTermsWrittenByTheConversion() throws Exception {
    FileSystem fs = FileSystem.getLocal(new Configuration());
    PipelinesConfig config = new PipelinesConfig();
    config.setInputPath(folder.getRoot().getAbsolutePath());
    File dir = folder.newFolder("key", "1");
    Files.writeString(
        new File(dir, "occurrence-terms.json").toPath(),
        "[\"http://rs.tdwg.org/dwc/terms/sex\",\"http://rs.tdwg.org/dwc/terms/country\"]",
        StandardCharsets.UTF_8);

    Optional<List<String>> terms =
        ValidatorMetricsPipeline.suppliedTermsFromArchive(fs, config, "key", 1);

    assertEquals(
        Optional.of(
            List.of("http://rs.tdwg.org/dwc/terms/sex", "http://rs.tdwg.org/dwc/terms/country")),
        terms);
  }

  /** Without the file (DwC-DP, or an older conversion) the terms come from the data. */
  @Test
  public void noArchiveTermsWithoutTheFile() throws Exception {
    FileSystem fs = FileSystem.getLocal(new Configuration());
    PipelinesConfig config = new PipelinesConfig();
    config.setInputPath(folder.getRoot().getAbsolutePath());

    assertFalse(
        ValidatorMetricsPipeline.suppliedTermsFromArchive(fs, config, "key", 1).isPresent());
  }
}
