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

import static org.gbif.pipelines.core.utils.MetricsUtil.writeMetricsYaml;
import static org.gbif.pipelines.spark.Directories.*;
import static org.gbif.pipelines.spark.util.SparkUtil.readParquetAs;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Iterators;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.ThreadContext;
import org.apache.spark.SparkContext;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.util.LongAccumulator;
import org.apache.spark.util.TaskCompletionListener;
import org.gbif.dna.lookup.LookupResponse;
import org.gbif.dna.lookup.SequenceHits;
import org.gbif.dna.lookup.SequenceLookupService;
import org.gbif.pipelines.common.PipelinesVariables;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.converters.OccurrenceJsonConverter;
import org.gbif.pipelines.core.pojo.DnaClassification;
import org.gbif.pipelines.io.avro.*;
import org.gbif.pipelines.spark.dna.DnaClassifier;
import org.gbif.pipelines.spark.dna.DnaOccurrence;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.gbif.pipelines.spark.util.MapperUtil;
import org.gbif.pipelines.transform.factory.MultiTaxonomyKVSFactory;
import org.gbif.pipelines.transform.factory.VsearchHitsLookupFactory;

/**
 * The DNA taxonomy interpretation, run by {@link OccurrenceInterpretationPipeline}, also to rerun
 * it for a dataset with the DNA_TAXONOMY interpret type, and by {@link
 * FullDnaTaxonomyRefreshPipeline} for all the datasets with DNA derived data.
 *
 * <p>For each occurrence with valid sequences, it reads the vsearch hits of its sequences from
 * HBase with gbif-dna-lookup, classifies the occurrence from them with the {@link DnaClassifier}
 * and matches the classification against the DNA checklists.
 */
@Slf4j
public class TaxonomyDnaPipeline {

  // same as the other fields of the occurrence, written by OccurrenceInterpretationPipeline
  static final ObjectMapper MAPPER = MapperUtil.MAPPER_NON_EMPTY;

  public static final String METRICS_FILENAME = "dna-taxonomy.yml";

  /** The remarks when the classifier returns no classification, as it doesn't say why. */
  static final String NO_CLASSIFICATION_REMARKS = "No classification from the vsearch hits";

  /** The context given to the classifier; its fields are still to be decided. */
  static final Map<String, Object> CLASSIFIER_CONTEXT = Map.of();

  /**
   * Checks the configuration needed by the DNA taxonomy on the driver, so a missing setting or a
   * broken classifier fails before running any Spark task, with a clear message.
   */
  static void validateDnaConfig(PipelinesConfig config) {
    VsearchHitsLookupFactory.validate(config);
    DnaClassifier.create().close();
  }

  public static Dataset<Occurrence> runDnaTaxonomy(
      SparkSession spark, FileSystem fs, PipelinesConfig config, String datasetId, int attempt)
      throws Exception {

    validateDnaConfig(config);

    long start = System.currentTimeMillis();

    ThreadContext.put("datasetKey", datasetId);
    log.info("Starting DNA taxonomy interpretation");

    String outputPath = String.format("%s/%s/%d", config.getOutputPath(), datasetId, attempt);

    Dataset<Occurrence> simpleRecords = loadSimpleRecords(spark, outputPath);

    Counters counters = Counters.register(spark.sparkContext());

    runDnaTaxonomyTransform(config, simpleRecords, outputPath, datasetId, counters);

    writeMetricsYaml(fs, counters.toMetrics(), outputPath + "/" + METRICS_FILENAME);
    if (counters.failed().value() > 0) {
      log.warn(
          "The DNA classification failed for {} occurrences, they are kept without it",
          counters.failed().value());
    }
    if (counters.missing().value() > 0) {
      log.warn(
          "The vsearch hits table has none of the sequences of {} occurrences",
          counters.missing().value());
    }

    // replace directories. delete and rename return false instead of throwing, so the run must fail
    // explicitly, otherwise the attempt is left without simple occurrences and reported as done
    Path simpleOccurrencePath = new Path(outputPath + "/" + SIMPLE_OCCURRENCE);
    Path dnaTaxonTempPath = new Path(outputPath + "/" + DNA_TAXON_TEMP);
    if (!fs.delete(simpleOccurrencePath, true)) {
      throw new IOException("Failed to delete " + simpleOccurrencePath);
    }
    if (!fs.rename(dnaTaxonTempPath, simpleOccurrencePath)) {
      throw new IOException("Failed to rename " + dnaTaxonTempPath + " to " + simpleOccurrencePath);
    }

    log.info(
        "Finished DNA taxonomy interpretation in {} secs, classified occurrences: {}",
        (System.currentTimeMillis() - start) / 1000,
        counters.classified().value());

    return spark
        .read()
        .parquet(outputPath + "/" + SIMPLE_OCCURRENCE)
        .as(Encoders.bean(Occurrence.class));
  }

  private static Dataset<Occurrence> loadSimpleRecords(SparkSession spark, String outputPath) {
    // the simple records can be from an older version, e.g. without the DNA taxonomy
    return readParquetAs(spark, outputPath + "/" + SIMPLE_OCCURRENCE, Occurrence.class);
  }

  /**
   * Classifies the occurrences that have DNA sequences, looking up their vsearch hits in batches,
   * and adds the result to the existing {@link Occurrence} record.
   */
  private static void runDnaTaxonomyTransform(
      PipelinesConfig config,
      Dataset<Occurrence> input,
      String outputPath,
      String datasetKey,
      Counters counters) {

    Dataset<Occurrence> output =
        input.mapPartitions(
            (MapPartitionsFunction<Occurrence, Occurrence>)
                occurrenceIterator -> {
                  // one lookup per JVM, its HBase connection is thread-safe
                  SequenceLookupService sequenceLookupService =
                      VsearchHitsLookupFactory.getService(config);

                  // created here because they are not serializable. The classifier doesn't
                  // need to be thread-safe either, so each partition has its own
                  DnaClassifier classifier = DnaClassifier.create();
                  closeWhenTheTaskEnds(classifier);

                  // one interpreter per checklist to match the DNA-assisted classifications against
                  List<BiConsumer<DnaClassification, TaxonRecord>> taxonomyInterpreters =
                      new ArrayList<>();
                  for (String checklistKey : getDnaChecklistKeys(config)) {
                    taxonomyInterpreters.add(
                        org.gbif.pipelines.core.interpreters.core.DnaTaxonomyInterpreter
                            .dnaTaxonomyInterpreter(
                                MultiTaxonomyKVSFactory.getKvStore(config), checklistKey));
                  }

                  int batchSize = config.getDnaConfig().getBatchSizeSequenceClassifier();

                  return Iterators.concat(
                      Iterators.transform(
                          Iterators.partition(occurrenceIterator, batchSize),
                          partition ->
                              interpretOccurrenceDnaTaxon(
                                      partition,
                                      sequenceLookupService,
                                      classifier,
                                      taxonomyInterpreters,
                                      datasetKey,
                                      counters)
                                  .iterator()));
                },
            Encoders.bean(Occurrence.class));

    output.write().mode(SaveMode.Overwrite).parquet(outputPath + "/" + DNA_TAXON_TEMP);
  }

  /**
   * The partition iterator is consumed after mapPartitions returns, so the classifier is closed
   * when the task ends, not before.
   */
  private static void closeWhenTheTaskEnds(DnaClassifier classifier) {
    TaskContext taskContext = TaskContext.get();
    if (taskContext != null) {
      taskContext.addTaskCompletionListener((TaskCompletionListener) context -> classifier.close());
    }
  }

  /** The configured DNA checklists, or the default taxonomy if none is configured. */
  static List<String> getDnaChecklistKeys(PipelinesConfig config) {
    List<String> checklistKeys = config.getDnaConfig().getChecklistKeys();
    return checklistKeys == null || checklistKeys.isEmpty()
        ? List.of(OccurrenceJsonConverter.DEFAULT_TAXONOMY_KEY)
        : checklistKeys;
  }

  /**
   * Sets dnaTaxon on the occurrences of the group that have sequences. The dnaTaxon of a previous
   * run is always replaced, so the occurrences without a result in this run end up without it.
   *
   * <p>The vsearch hits of the whole group are read with one lookup. The DNA classification is an
   * enrichment, like the name matching: if the lookup fails, the error is logged, the whole group
   * is counted as failed and kept without it; if the classifier or the matching fails for an
   * occurrence, only that occurrence is. The occurrences whose sequences are all missing from the
   * vsearch hits table are counted as missing, as they haven't been searched yet. The ones the
   * classifier returns no classification for are counted apart, as they are also counted as
   * classified.
   */
  @SneakyThrows
  static List<Occurrence> interpretOccurrenceDnaTaxon(
      List<Occurrence> occurrencePartition,
      SequenceLookupService sequenceLookupService,
      DnaClassifier classifier,
      List<BiConsumer<DnaClassification, TaxonRecord>> taxonomyInterpreters,
      String datasetKey,
      Counters counters) {

    // the occurrences to classify, by gbifID, which links them to their DnaOccurrence
    Map<String, Occurrence> occurrencesById = new HashMap<>();
    List<DnaOccurrence> dnaOccurrences = new ArrayList<>();
    Set<String> sequenceIds = new LinkedHashSet<>();
    for (Occurrence occurrence : occurrencePartition) {
      // a rerun replaces the classification of a previous run, also when it gets none now
      occurrence.setDnaTaxon(null);
      DnaOccurrence dnaOccurrence = toDnaOccurrence(occurrence);
      if (dnaOccurrence != null) { // nothing to classify: don't look it up
        occurrencesById.put(dnaOccurrence.getGbifID(), occurrence);
        dnaOccurrences.add(dnaOccurrence);
        dnaOccurrence
            .getNucleotideSequence()
            .forEach(s -> sequenceIds.add(s.getNucleotideSequenceID()));
      }
    }

    if (dnaOccurrences.isEmpty()) {
      return occurrencePartition;
    }

    Map<String, SequenceHits> hitsById;
    try {
      hitsById = lookupHits(sequenceLookupService, sequenceIds);
    } catch (Exception ex) {
      log.error(
          "The vsearch hits lookup failed for {} occurrences of dataset {}, kept without the DNA"
              + " classification",
          dnaOccurrences.size(),
          datasetKey,
          ex);
      counters.failed().add(dnaOccurrences.size());
      return occurrencePartition;
    }

    for (DnaOccurrence dnaOccurrence : dnaOccurrences) {
      Occurrence occurrence = occurrencesById.get(dnaOccurrence.getGbifID());

      List<SequenceHits> vsearchHits =
          dnaOccurrence.getNucleotideSequence().stream()
              .map(s -> hitsById.get(s.getNucleotideSequenceID()))
              .filter(Objects::nonNull)
              .distinct()
              .toList();
      if (vsearchHits.isEmpty()) {
        counters.missing().add(1);
        continue;
      }

      try {
        DnaClassification classification =
            classifier.classify(dnaOccurrence, CLASSIFIER_CONTEXT, vsearchHits);
        occurrence.setDnaTaxon(
            MAPPER.writeValueAsString(
                toDnaTaxonRecord(occurrence.getId(), classification, taxonomyInterpreters)));
        counters.classified().add(1);
        if (classification == null) {
          counters.noClassification().add(1);
        }
      } catch (Exception ex) {
        log.error(
            "DNA classification failed for occurrence {} of dataset {}, kept without it",
            occurrence.getId(),
            datasetKey,
            ex);
        counters.failed().add(1);
      }
    }
    return occurrencePartition;
  }

  /** The hits of the sequences found in the vsearch hits table, by nucleotideSequenceID. */
  private static Map<String, SequenceHits> lookupHits(
      SequenceLookupService sequenceLookupService, Set<String> sequenceIds) {
    Map<String, SequenceHits> hitsById = new HashMap<>(sequenceIds.size());
    for (LookupResponse response : sequenceLookupService.byIds(List.copyOf(sequenceIds))) {
      if (response.found() && response.hits() != null) {
        hitsById.put(response.nucleotideSequenceID(), response.hits());
      }
    }
    return hitsById;
  }

  /**
   * Returns null if the occurrence has no valid nucleotide sequences: a non-empty sequence, not
   * flagged as invalid, with the nucleotideSequenceID its vsearch hits are stored under.
   */
  @SneakyThrows
  static DnaOccurrence toDnaOccurrence(Occurrence record) {
    if (record.getDnaDerivedData() == null) {
      return null;
    }
    DnaDerivedDataRecord dna =
        MAPPER.readValue(record.getDnaDerivedData(), DnaDerivedDataRecord.class);
    if (dna == null || dna.getDnaDerivedDataItems() == null) {
      return null;
    }

    List<DnaOccurrence.NucleotideSequence> sequences = new ArrayList<>();
    for (DnaDerivedData item : dna.getDnaDerivedDataItems()) {
      boolean hasSequence = item.getSequence() != null && !item.getSequence().isEmpty();
      boolean hasId =
          item.getNucleotideSequenceID() != null && !item.getNucleotideSequenceID().isEmpty();
      if (hasSequence && hasId && !Boolean.TRUE.equals(item.getInvalid())) {
        sequences.add(
            new DnaOccurrence.NucleotideSequence(
                item.getNucleotideSequenceID(), item.getSequence(), item.getInvalid()));
      }
    }
    if (sequences.isEmpty()) {
      return null;
    }

    DnaOccurrence occurrence = new DnaOccurrence();
    occurrence.setGbifID(record.getId());
    occurrence.setNucleotideSequence(sequences);

    LocationRecord location =
        record.getLocation() != null
            ? MAPPER.readValue(record.getLocation(), LocationRecord.class)
            : null;
    if (location != null) {
      occurrence.setDecimalLatitude(location.getDecimalLatitude());
      occurrence.setDecimalLongitude(location.getDecimalLongitude());
    }

    return occurrence;
  }

  /**
   * Matches the classification against every DNA checklist. The remarks of the classifier are
   * common to all the checklists.
   */
  private static DnaTaxonRecord toDnaTaxonRecord(
      String occurrenceId,
      DnaClassification classification,
      List<BiConsumer<DnaClassification, TaxonRecord>> taxonomyInterpreters) {
    long created = System.currentTimeMillis();
    List<TaxonRecord> taxonRecords = new ArrayList<>(taxonomyInterpreters.size());
    for (BiConsumer<DnaClassification, TaxonRecord> taxonomyInterpreter : taxonomyInterpreters) {
      TaxonRecord tr = TaxonRecord.newBuilder().setId(occurrenceId).setCreated(created).build();
      taxonomyInterpreter.accept(classification, tr);
      taxonRecords.add(tr);
    }

    return DnaTaxonRecord.newBuilder()
        .setId(occurrenceId)
        .setCreated(created)
        .setRemarks(
            classification != null ? classification.getRemarks() : NO_CLASSIFICATION_REMARKS)
        .setTaxonRecords(taxonRecords)
        .build();
  }

  /**
   * The counts of a run, written to the metrics. Task retries can count a partition more than once,
   * so they are approximate on failures. The occurrences without classification are also counted as
   * classified.
   */
  record Counters(
      LongAccumulator classified,
      LongAccumulator failed,
      LongAccumulator missing,
      LongAccumulator noClassification)
      implements Serializable {

    static Counters register(SparkContext sparkContext) {
      return new Counters(
          sparkContext.longAccumulator("dnaTaxonRecords"),
          sparkContext.longAccumulator("dnaTaxonFailedRecords"),
          sparkContext.longAccumulator("dnaTaxonMissingRecords"),
          sparkContext.longAccumulator("dnaTaxonNoClassificationRecords"));
    }

    Map<String, Long> toMetrics() {
      return Map.of(
          PipelinesVariables.Metrics.DNA_TAXON_RECORDS_COUNT,
          classified.value(),
          PipelinesVariables.Metrics.DNA_TAXON_FAILED_RECORDS_COUNT,
          failed.value(),
          PipelinesVariables.Metrics.DNA_TAXON_MISSING_RECORDS_COUNT,
          missing.value(),
          PipelinesVariables.Metrics.DNA_TAXON_NO_CLASSIFICATION_RECORDS_COUNT,
          noClassification.value());
    }
  }
}
