package org.gbif.pipelines.core.interpreters.core;

import com.google.common.base.Strings;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.gbif.api.vocabulary.TagNamespace;
import org.gbif.dwc.terms.Term;
import org.gbif.dwc.terms.TermFactory;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;

/** Fills in missing verbatim values with the defaults set in the dataset's machine tags. */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class DefaultValuesInterpreter {

  private static final TermFactory TERM_FACTORY = TermFactory.instance();
  private static final String DEFAULT_TERM_NAMESPACE =
      TagNamespace.GBIF_DEFAULT_TERM.getNamespace();

  public static ExtendedRecord interpret(ExtendedRecord source, MetadataRecord metadata) {
    if (metadata.getMachineTags() == null || metadata.getMachineTags().isEmpty()) {
      return source;
    }

    // Only machine tags in the default-term namespace define verbatim default values. Other
    // registry tags (crawler, orphan, etc.) must not leak into the verbatim record.
    metadata.getMachineTags().stream()
        .filter(tag -> DEFAULT_TERM_NAMESPACE.equalsIgnoreCase(tag.getNamespace()))
        .forEach(
            tag -> {
              try {
                Term term = TERM_FACTORY.findPropertyTerm(tag.getName());
                String defaultValue = tag.getValue();
                if (term != null && !Strings.isNullOrEmpty(defaultValue)) {
                  source.getCoreTerms().putIfAbsent(term.qualifiedName(), tag.getValue());
                }
              } catch (Exception ex) {
                log.warn(
                    "Failed to apply default value for tag: {} with value: {}. Error: {}",
                    tag.getName(),
                    tag.getValue(),
                    ex.getMessage());
              }
            });

    return source;
  }
}
