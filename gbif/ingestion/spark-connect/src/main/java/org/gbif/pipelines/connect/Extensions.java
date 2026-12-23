package org.gbif.pipelines.connect;

import java.time.Instant;
import java.util.List;
import org.gbif.common.parsers.date.DateComponentOrdering;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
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

  private static final List<DateComponentOrdering> DATES =
      new PipelinesConfig().getDefaultDateFormat();
  private static final MultimediaInterpreter MULTIMEDIA =
      MultimediaInterpreter.builder().ordering(DATES).create();
  private static final ImageInterpreter IMAGE =
      ImageInterpreter.builder().orderings(DATES).create();
  private static final AudubonInterpreter AUDUBON =
      AudubonInterpreter.builder().orderings(DATES).create();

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
