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

import com.fasterxml.jackson.databind.ObjectWriter;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.storage.StorageLevel;
import org.gbif.pipelines.spark.util.MapperUtil;

/**
 * Hands the labelled nodes of the trees from the driver to Spark through files, a JSON object per
 * line, in {@code {outputPath}/{datasetKey}/phylogenetics_labels}. A tree can have millions of
 * labels: a dataset made from a list on the driver keeps them in the query plan and copies them
 * into every task, so the driver holds them several times and runs out of memory. Written line by
 * line, they aren't held again, and the executors read them in parallel.
 *
 * <p>The folder is the run's: emptied when created and deleted when closed. Its name starts with
 * {@code phylogenetics}, so the cleanup of old attempts leaves it alone. Datasets cached for the
 * run, see {@link #persist}, are unpersisted when closed too.
 */
@Slf4j
class PhylogenyLabelFiles implements AutoCloseable {

  static final String PHYLOGENETICS_LABELS = PHYLOGENETICS + "_labels";

  private static final ObjectWriter JSON = MapperUtil.MAPPER.writer();

  private final SparkSession spark;
  private final FileSystem fs;
  private final Path dir;
  private final List<Dataset<?>> persisted = new ArrayList<>();

  PhylogenyLabelFiles(SparkSession spark, FileSystem fs, String outputPath, String datasetKey)
      throws IOException {
    this.spark = spark;
    this.fs = fs;
    this.dir = new Path(new Path(outputPath, datasetKey), PHYLOGENETICS_LABELS);
    fs.delete(dir, true);
  }

  /**
   * Writes the rows to a file of the folder and reads it with Spark.
   *
   * @param rows written as JSON objects, e.g. records, with the fields of the schema
   */
  Dataset<Row> writeAndRead(String name, Iterable<?> rows, StructType schema) throws IOException {
    Path file = fs.makeQualified(new Path(dir, name + ".json"));
    long start = System.currentTimeMillis();
    long written = 0;
    try (Writer writer =
        new BufferedWriter(new OutputStreamWriter(fs.create(file, true), StandardCharsets.UTF_8))) {
      for (Object row : rows) {
        writer.write(JSON.writeValueAsString(row));
        writer.write('\n');
        written++;
      }
    }
    log.info("Wrote {} {} for Spark in {} ms", written, name, System.currentTimeMillis() - start);
    return spark.read().schema(schema).json(file.toString());
  }

  /** Caches the dataset until the run ends, when this is closed */
  <T> Dataset<T> persist(Dataset<T> dataset) {
    persisted.add(dataset.persist(StorageLevel.MEMORY_AND_DISK()));
    return dataset;
  }

  @Override
  public void close() throws IOException {
    persisted.forEach(Dataset::unpersist);
    fs.delete(dir, true);
  }
}
