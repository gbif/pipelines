package org.gbif.pipelines.connect;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.gbif.common.parsers.date.DateComponentOrdering;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.converters.ConverterUtils;
import org.gbif.pipelines.core.converters.MultimediaConverter;
import org.gbif.pipelines.core.interpreters.extension.AudubonInterpreter;
import org.gbif.pipelines.core.interpreters.extension.DnaDerivedDataInterpreter;
import org.gbif.pipelines.core.interpreters.extension.ImageInterpreter;
import org.gbif.pipelines.core.interpreters.extension.MultimediaInterpreter;
import org.gbif.pipelines.core.parsers.vocabulary.VocabularyService;
import org.gbif.pipelines.io.avro.AudubonRecord;
import org.gbif.pipelines.io.avro.DnaDerivedDataRecord;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.ImageRecord;
import org.gbif.pipelines.io.avro.MultimediaRecord;

/** Interprets the extensions that the existing pipeline interprets for occurrences. */
class Extensions {

  /** The extensions that are kept, as in the configuration of the existing pipeline. */
  static final Set<String> KEPT =
      Set.of(
          "http://rs.tdwg.org/dwc/terms/Occurrence",
          "http://rs.tdwg.org/ac/terms/Multimedia",
          "http://data.ggbn.org/schemas/ggbn/terms/Amplification",
          "http://data.ggbn.org/schemas/ggbn/terms/Cloning",
          "http://data.ggbn.org/schemas/ggbn/terms/GelImage",
          "http://data.ggbn.org/schemas/ggbn/terms/Loan",
          "http://data.ggbn.org/schemas/ggbn/terms/MaterialSample",
          "http://data.ggbn.org/schemas/ggbn/terms/Permit",
          "http://data.ggbn.org/schemas/ggbn/terms/Preparation",
          "http://data.ggbn.org/schemas/ggbn/terms/Preservation",
          "http://rs.iobis.org/obis/terms/ExtendedMeasurementOrFact",
          "http://rs.tdwg.org/chrono/terms/ChronometricAge",
          "http://purl.org/germplasm/germplasmTerm#GermplasmAccession",
          "http://purl.org/germplasm/germplasmTerm#MeasurementScore",
          "http://purl.org/germplasm/germplasmTerm#MeasurementTrait",
          "http://purl.org/germplasm/germplasmTerm#MeasurementTrial",
          "http://rs.tdwg.org/dwc/terms/Identification",
          "http://rs.gbif.org/terms/1.0/Identifier",
          "http://rs.gbif.org/terms/1.0/Image",
          "http://rs.tdwg.org/dwc/terms/MeasurementOrFact",
          "http://rs.gbif.org/terms/1.0/Multimedia",
          "http://rs.gbif.org/terms/1.0/Reference",
          "http://rs.tdwg.org/dwc/terms/ResourceRelationship",
          "http://rs.gbif.org/terms/1.0/DNADerivedData",
          "https://tdwg.github.io/attribution/people/dwc/AgentActions",
          "http://rs.gbif.org/terms/1.0/PhylogeneticMaterialCitation",
          "http://rs.tdwg.org/eco/terms/Event");

  private static final List<DateComponentOrdering> DATES =
      new PipelinesConfig().getDefaultDateFormat();
  private static final MultimediaInterpreter MULTIMEDIA =
      MultimediaInterpreter.builder().ordering(DATES).create();
  private static final ImageInterpreter IMAGE =
      ImageInterpreter.builder().orderings(DATES).create();
  private static final AudubonInterpreter AUDUBON =
      AudubonInterpreter.builder().orderings(DATES).create();

  /** Only the extensions that are kept, with clean values. */
  static Map<String, List<Map<String, String>>> clean(ExtendedRecord er) {
    Map<String, List<Map<String, String>>> kept = new HashMap<>();
    er.getExtensions()
        .forEach(
            (rowType, rows) -> {
              if (KEPT.contains(rowType) && !rows.isEmpty()) {
                kept.put(
                    rowType,
                    rows.stream()
                        .map(r -> Terms.withoutEmpty(r, ConverterUtils::cleanVerbatim))
                        .toList());
              }
            });
    return kept;
  }

  /** The media of the multimedia, image and audubon extensions, and of dwc:associatedMedia. */
  static MultimediaRecord multimedia(ExtendedRecord er) {
    MultimediaRecord multimedia =
        MultimediaRecord.newBuilder()
            .setId(er.getId())
            .setCreated(Instant.now().toEpochMilli())
            .build();
    MULTIMEDIA.interpret(er, multimedia);
    MultimediaInterpreter.interpretAssociatedMedia(er, multimedia);

    ImageRecord image = ImageRecord.newBuilder().setId(er.getId()).build();
    IMAGE.interpret(er, image);

    AudubonRecord audubon = AudubonRecord.newBuilder().setId(er.getId()).build();
    AUDUBON.interpret(er, audubon);

    return MultimediaConverter.merge(multimedia, image, audubon);
  }

  static DnaDerivedDataRecord dna(ExtendedRecord er, VocabularyService vocabularies) {
    DnaDerivedDataRecord dna =
        DnaDerivedDataRecord.newBuilder()
            .setId(er.getId())
            .setCreated(Instant.now().toEpochMilli())
            .build();
    DnaDerivedDataInterpreter.builder().vocabularyService(vocabularies).create().interpret(er, dna);
    return dna;
  }
}
