package org.gbif.pipelines.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CleanupUtilTest {

  private static final String DATASET_KEY = "3a1ca64a-e5bd-49a1-abe1-9af509c1143d";

  @Test
  void phylogeneticsAreKeptTest(@TempDir Path dir) throws IOException {
    Path datasetDir = dir.resolve(DATASET_KEY);
    // old attempts, the current one, and the dataset's trees with what a swap leaves
    for (String name :
        List.of("1", "2", "3", "phylogenetics", "phylogenetics_tmp", "phylogenetics_old")) {
      Files.createDirectories(datasetDir.resolve(name));
      old(datasetDir.resolve(name));
    }

    PipelinesConfig config = new PipelinesConfig();
    config.setInputPath(dir.toString());
    config.setDeleteAfterDays(7);
    CleanupUtil.cleanupPreviousOnSuccess(
        config, FileSystem.getLocal(new Configuration()), DATASET_KEY, Set.of("3"));

    try (Stream<Path> left = Files.list(datasetDir)) {
      assertEquals(
          List.of("3", "phylogenetics", "phylogenetics_old", "phylogenetics_tmp"),
          left.map(p -> p.getFileName().toString()).sorted().toList());
    }
  }

  /** Modified 30 days ago, older than deleteAfterDays */
  private static void old(Path path) throws IOException {
    Files.setLastModifiedTime(path, FileTime.from(Instant.now().minus(Duration.ofDays(30))));
  }
}
