package org.gbif.pipelines.core.converters;

import static org.gbif.dwc.terms.DwcTerm.Occurrence;

import com.google.common.base.Strings;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.stream.Collectors;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.pipelines.io.avro.ExtendedRecord;

/**
 * In case of sampling event occurrence records stored in extensions, this converter extracts
 * occurrence records {@link DwcTerm#Occurrence} from extension and returns them as list of {@link
 * ExtendedRecord}
 *
 * @see <a href="https://github.com/gbif/ipt/wiki/BestPracticesSamplingEventData>Sampling event</a>
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class OccurrenceExtensionConverter {

  /**
   * The occurrences of a record: those in its occurrence extension if it has one, or the record
   * itself if it is an occurrence.
   */
  public static List<ExtendedRecord> toOccurrences(ExtendedRecord er) {
    Map<String, List<Map<String, String>>> extensions = er.getExtensions();
    List<Map<String, String>> occurrences =
        extensions != null ? extensions.get(Occurrence.qualifiedName()) : null;

    if (occurrences != null) {
      // Empty extensions are expected for some archives (see issue #471)
      return occurrences.isEmpty() ? Collections.emptyList() : convert(er);
    }
    if (Occurrence.qualifiedName().equals(er.getCoreRowType())) {
      return Collections.singletonList(er);
    }
    log.warn(
        "Record [{}] has no occurrence extensions and is not an Occurrence core. Possible data inconsistency.",
        er.getId());
    return Collections.emptyList();
  }

  public static List<ExtendedRecord> convert(ExtendedRecord er) {

    Map<String, String> coreTerms = er.getCoreTerms();
    Map<String, Map<String, List<Map<String, String>>>> occIdExtMap = collectExtensions(er);
    List<Map<String, String>> occurrenceExtension =
        er.getExtensions().get(DwcTerm.Occurrence.qualifiedName());

    return occurrenceExtension.stream()
        .map(occExt -> merge(er.getId(), coreTerms, occExt, occIdExtMap))
        .filter(Optional::isPresent)
        .map(Optional::get)
        .collect(Collectors.toList());
  }

  /** Merge all maps into ExtendedRecord object */
  private static Optional<ExtendedRecord> merge(
      String coreId,
      Map<String, String> coreMap,
      Map<String, String> extCoreMap,
      Map<String, Map<String, List<Map<String, String>>>> occIdExtMap) {
    String id = extCoreMap.get(DwcTerm.occurrenceID.qualifiedName());
    if (!Strings.isNullOrEmpty(id)) {
      ExtendedRecord extendedRecord = ExtendedRecord.newBuilder().setId(id).build();
      extendedRecord.getCoreTerms().putAll(coreMap);
      extendedRecord.getCoreTerms().putAll(extCoreMap);
      extendedRecord.setCoreId(coreId);
      Optional.ofNullable(occIdExtMap.get(id)).ifPresent(extendedRecord::setExtensions);
      return Optional.of(extendedRecord);
    }
    return Optional.empty();
  }

  /** Extract all extension and map to occurrenceID */
  private static Map<String, Map<String, List<Map<String, String>>>> collectExtensions(
      ExtendedRecord er) {

    Map<String, Map<String, List<Map<String, String>>>> result = new LinkedHashMap<>();

    // Go through all extensions lists
    for (Entry<String, List<Map<String, String>>> entry : er.getExtensions().entrySet()) {
      String extensionName = entry.getKey();

      // Skip occurrence extension
      if (extensionName.equals(Occurrence.qualifiedName())) {
        continue;
      }

      // Final extension
      for (Map<String, String> rawExtensionData : entry.getValue()) {

        // Extract occurrenceID and use it as map key
        String occurrenceId = rawExtensionData.get(DwcTerm.occurrenceID.qualifiedName());

        // If no occurrenceId found, use id from the "parent" extended record
        if (occurrenceId == null) {
          occurrenceId = er.getCoreTerms().get(DwcTerm.occurrenceID.qualifiedName());
        }

        Map<String, List<Map<String, String>>> parsedExtensions = result.get(occurrenceId);

        // If the map is null we create new map for the extension
        if (parsedExtensions == null) {
          Map<String, List<Map<String, String>>> m =
              new LinkedHashMap<>(er.getExtensions().size() - 1);
          m.put(extensionName, createList(rawExtensionData));
          result.put(occurrenceId, m);

          // Or we take existing extension list and new extension
        } else {
          List<Map<String, String>> listOfParsedExtension = parsedExtensions.get(extensionName);
          if (listOfParsedExtension == null) {
            // Avoid
            parsedExtensions.put(extensionName, createList(rawExtensionData));
          } else {
            listOfParsedExtension.add(rawExtensionData);
          }
        }
      }
    }

    return result.isEmpty() ? Collections.emptyMap() : result;
  }

  private static List<Map<String, String>> createList(Map<String, String> extensionData) {
    List<Map<String, String>> list = new ArrayList<>();
    list.add(extensionData);
    return list;
  }
}
