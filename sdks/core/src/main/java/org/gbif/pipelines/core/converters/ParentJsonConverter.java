package org.gbif.pipelines.core.converters;

import static org.gbif.pipelines.core.utils.EventsUtils.*;
import static org.gbif.pipelines.core.utils.ExtensionUtils.convertMoFFromVerbatim;
import static org.gbif.pipelines.core.utils.ModelUtils.extractLengthAwareOptValue;
import static org.gbif.pipelines.core.utils.ModelUtils.extractOptValue;

import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.Builder;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.gbif.api.vocabulary.DurationUnit;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.pipelines.core.factory.SerDeFactory;
import org.gbif.pipelines.core.pojo.MoFData;
import org.gbif.pipelines.core.utils.SortUtils;
import org.gbif.pipelines.io.avro.*;
import org.gbif.pipelines.io.avro.grscicoll.GrscicollRecord;
import org.gbif.pipelines.io.avro.json.*;
import org.gbif.pipelines.io.avro.json.Humboldt;
import org.gbif.pipelines.io.avro.json.Parent;
import org.gbif.pipelines.io.avro.json.VocabularyConcept;

@Slf4j
@Builder
public class ParentJsonConverter {

  protected final MetadataRecord metadata;
  protected final IdentifierRecord identifier;
  protected final EventCoreRecord eventCore;
  protected final TemporalRecord temporal;
  protected final LocationRecord location;
  protected final GrscicollRecord grscicoll;
  protected final MultimediaRecord multimedia;
  protected final ExtendedRecord verbatim;
  protected final DerivedMetadataRecord derivedMetadata;
  protected final LocationInheritedRecord locationInheritedRecord;
  protected final TemporalInheritedRecord temporalInheritedRecord;
  protected final EventInheritedRecord eventInheritedRecord;
  protected final HumboldtRecord humboldtRecord;

  @SneakyThrows
  public String toJson() {
    return SerDeFactory.avroEventsMapperNonNulls().writeValueAsString(convertToParent());
  }

  /** Converts to parent record based on an event record. */
  public ParentJsonRecord convertToParent() {
    ParentJsonRecord.Builder builder =
        convertToParentRecord()
            .setId(verbatim.getId())
            .setInternalId(identifier.getInternalId())
            .setDatasetKey(metadata.getDatasetKey())
            .setUniqueKey(identifier.getUniqueKey())
            .setType(ConverterConstants.EVENT)
            .setEvent(convertToEvent())
            .setAll(JsonConverter.convertFieldAll(verbatim, false))
            .setVerbatim(JsonConverter.convertVerbatimEventRecord(verbatim));

    mapCreated(builder);
    mapDerivedMetadata(builder);
    mapLocationInheritedFields(builder);
    mapTemporalInheritedFields(builder);
    mapEventInheritedFields(builder);

    JsonConverter.convertToDate(identifier.getFirstLoaded()).ifPresent(builder::setFirstLoaded);

    return builder.build();
  }

  /** Converts to a parent record */
  private ParentJsonRecord.Builder convertToParentRecord() {
    ParentJsonRecord.Builder builder =
        ParentJsonRecord.newBuilder()
            .setCrawlId(metadata.getCrawlId())
            .setMetadata(mapMetadataJsonRecord());

    JsonConverter.convertToDate(metadata.getLastCrawled()).ifPresent(builder::setLastCrawled);

    return builder;
  }

  private EventJsonRecord convertToEvent() {

    EventJsonRecord.Builder builder = EventJsonRecord.newBuilder();

    builder.setId(verbatim.getId());
    mapIssues(builder);

    mapExtendedRecord(builder);
    mapEventCoreRecord(builder);
    mapTemporalRecord(builder);
    mapLocationRecord(builder);
    mapMultimediaRecord(builder);
    mapHumboldtRecord(builder);
    mapSortField(builder);
    mapProjectIds(builder);
    mapMoFFromVerbatim(builder);

    return builder.build();
  }

  private MetadataJsonRecord mapMetadataJsonRecord() {
    return MetadataJsonRecord.newBuilder()
        .setDatasetKey(metadata.getDatasetKey())
        .setDatasetTitle(metadata.getDatasetTitle())
        .setDatasetPublishingCountry(metadata.getDatasetPublishingCountry())
        .setEndorsingNodeKey(metadata.getEndorsingNodeKey())
        .setInstallationKey(metadata.getInstallationKey())
        .setHostingOrganizationKey(metadata.getHostingOrganizationKey())
        .setNetworkKeys(metadata.getNetworkKeys())
        .setDatasetCategory(metadata.getDatasetCategory())
        .setProgrammeAcronym(metadata.getProgrammeAcronym())
        .setProtocol(metadata.getProtocol())
        .setPublisherTitle(metadata.getPublisherTitle())
        .setPublishingOrganizationKey(metadata.getPublishingOrganizationKey())
        .build();
  }

  private void mapEventCoreRecord(EventJsonRecord.Builder builder) {

    String eventID = extractOptValue(verbatim, DwcTerm.eventID).orElse(null);

    if (eventCore.getEventType() != null
        && eventCore.getEventType().getConcept().equalsIgnoreCase(ConverterConstants.SURVEY)) {
      builder.setSurveyID(eventID);
    }

    // Simple
    builder
        .setSampleSizeValue(eventCore.getSampleSizeValue())
        .setSampleSizeUnit(eventCore.getSampleSizeUnit())
        .setReferences(eventCore.getReferences())
        .setDatasetID(eventCore.getDatasetID())
        .setDatasetName(eventCore.getDatasetName())
        .setSamplingProtocol(eventCore.getSamplingProtocol())
        .setParentsLineage(convertParents(eventCore.getParentsLineage()))
        .setParentEventID(eventCore.getParentEventID())
        .setLocationID(eventCore.getLocationID())
        .setProjectTitle(eventCore.getProjectTitle())
        .setFundingAttribution(eventCore.getFundingAttribution())
        .setFundingAttributionID(eventCore.getFundingAttributionID());

    // Vocabulary
    JsonConverter.convertVocabularyConcept(eventCore.getEventType())
        .ifPresent(builder::setEventType);

    String verbatimEventType =
        extractOptValue(verbatim, DwcTerm.eventType).orElse(DEFAULT_EVENT_TYPE);

    builder.setVerbatimEventType(verbatimEventType);

    if (eventCore.getParentsLineage() != null && !eventCore.getParentsLineage().isEmpty()) {
      List<String> eventTypes = getParentsLineageEventTypes();
      if (eventCore.getEventType() != null && eventCore.getEventType().getConcept() != null) {
        eventTypes.add(eventCore.getEventType().getConcept());
      }
      List<String> verbatimEventTypes = getParentsLineageVerbatimEventTypes();
      verbatimEventTypes.add(verbatimEventType);
      List<String> eventIDs = getLineageEventIDs();
      if (eventID != null) {
        eventIDs.add(eventID);
      }

      builder
          .setEventTypeHierarchy(eventTypes)
          .setEventTypeHierarchyJoined(String.join(ConverterConstants.DELIMITER, eventTypes))
          .setVerbatimEventTypeHierarchy(verbatimEventTypes)
          .setVerbatimEventTypeHierarchyJoined(
              String.join(ConverterConstants.DELIMITER, verbatimEventTypes))
          .setEventHierarchy(eventIDs)
          .setEventHierarchyJoined(String.join(ConverterConstants.DELIMITER, eventIDs))
          .setEventHierarchyLevels(eventIDs.size());

    } else {
      // add the eventID and parentEventID to hierarchy for consistency
      List<String> eventHierarchy = new ArrayList<>();
      Optional.ofNullable(eventCore.getParentEventID()).ifPresent(eventHierarchy::add);
      Optional.ofNullable(eventID).ifPresent(eventHierarchy::add);

      builder
          .setEventHierarchy(eventHierarchy)
          .setEventHierarchyJoined(String.join(ConverterConstants.DELIMITER, eventHierarchy))
          .setEventHierarchyLevels(eventHierarchy.size());

      // add the single type to hierarchy for consistency
      List<String> eventTypeHierarchy = new ArrayList<>();
      if (eventCore.getEventType() != null && eventCore.getEventType().getConcept() != null) {
        eventTypeHierarchy.add(eventCore.getEventType().getConcept());
      }

      builder
          .setEventTypeHierarchy(eventTypeHierarchy)
          .setEventTypeHierarchyJoined(
              String.join(ConverterConstants.DELIMITER, eventTypeHierarchy));

      List<String> verbatimEventTypeHierarchy = new ArrayList<>();
      verbatimEventTypeHierarchy.add(verbatimEventType);

      builder
          .setVerbatimEventTypeHierarchy(verbatimEventTypeHierarchy)
          .setVerbatimEventTypeHierarchyJoined(
              String.join(ConverterConstants.DELIMITER, verbatimEventTypeHierarchy));
    }

    // License
    JsonConverter.convertLicense(eventCore.getLicense()).ifPresent(builder::setLicense);

    // Multivalue fields
    JsonConverter.convertToMultivalue(eventCore.getSamplingProtocol())
        .ifPresent(builder::setSamplingProtocolJoined);
  }

  private void mapProjectIds(EventJsonRecord.Builder builder) {
    Set<String> projectIdsSet = new LinkedHashSet<>();

    if (metadata.getProjectId() != null) {
      projectIdsSet.add(metadata.getProjectId());
    }

    if (eventCore.getProjectID() != null && !eventCore.getProjectID().isEmpty()) {
      projectIdsSet.addAll(eventCore.getProjectID());
    }

    if (!projectIdsSet.isEmpty()) {
      List<String> projectIDsAsList = new ArrayList<>(projectIdsSet);
      builder.setProjectID(projectIDsAsList);
      JsonConverter.convertToMultivalue(projectIDsAsList).ifPresent(builder::setProjectIDJoined);
    }
  }

  private void mapTemporalRecord(EventJsonRecord.Builder builder) {

    builder
        .setYear(temporal.getYear())
        .setMonth(temporal.getMonth())
        .setDay(temporal.getDay())
        .setStartDayOfYear(temporal.getStartDayOfYear())
        .setEndDayOfYear(temporal.getEndDayOfYear())
        .setModified(temporal.getModified());

    JsonConverter.convertEventDate(temporal.getEventDate()).ifPresent(builder::setEventDate);
    JsonConverter.convertEventDateSingle(temporal).ifPresent(builder::setEventDateSingle);
    JsonConverter.convertEventDateInterval(temporal).ifPresent(builder::setEventDateInterval);
  }

  private void mapLocationRecord(EventJsonRecord.Builder builder) {

    builder
        .setContinent(location.getContinent())
        .setWaterBody(location.getWaterBody())
        .setCountry(location.getCountry())
        .setCountryCode(location.getCountryCode())
        .setPublishingCountry(location.getPublishingCountry())
        .setStateProvince(location.getStateProvince())
        .setMinimumElevationInMeters(location.getMinimumElevationInMeters())
        .setMaximumElevationInMeters(location.getMaximumElevationInMeters())
        .setElevation(location.getElevation())
        .setElevationAccuracy(location.getElevationAccuracy())
        .setMinimumDepthInMeters(location.getMinimumDepthInMeters())
        .setMaximumDepthInMeters(location.getMaximumDepthInMeters())
        .setDepth(location.getDepth())
        .setDepthAccuracy(location.getDepthAccuracy())
        .setMaximumDistanceAboveSurfaceInMeters(location.getMaximumDistanceAboveSurfaceInMeters())
        .setMinimumDistanceAboveSurfaceInMeters(location.getMinimumDistanceAboveSurfaceInMeters())
        .setCoordinateUncertaintyInMeters(location.getCoordinateUncertaintyInMeters())
        .setCoordinatePrecision(location.getCoordinatePrecision())
        .setHasCoordinate(location.getHasCoordinate())
        .setRepatriated(location.getRepatriated())
        .setHasGeospatialIssue(location.getHasGeospatialIssue())
        .setLocality(location.getLocality())
        .setFootprintWKT(location.getFootprintWKT())
        .setGeoreferencedBy(location.getGeoreferencedBy())
        .setHigherGeography(location.getHigherGeography())
        .setMarineRegionID(location.getMarineRegionID())
        .setKbaSiteID(location.getKbaSiteID())
        .setGbifRegion(location.getGbifRegion())
        .setPublishedByGbifRegion(location.getPublishedByGbifRegion());

    // Coordinates
    Double decimalLongitude = location.getDecimalLongitude();
    Double decimalLatitude = location.getDecimalLatitude();
    if (decimalLongitude != null && decimalLatitude != null) {
      builder
          .setDecimalLatitude(decimalLatitude)
          .setDecimalLongitude(decimalLongitude)
          // geo_point
          .setCoordinates(JsonConverter.convertCoordinates(decimalLongitude, decimalLatitude))
          // geo_shape
          .setScoordinates(JsonConverter.convertScoordinates(decimalLongitude, decimalLatitude));
    }

    JsonConverter.convertGadm(location.getGadm()).ifPresent(builder::setGadm);
  }

  private List<String> getParentsLineageEventTypes() {

    return eventCore.getParentsLineage().stream()
        .sorted(Comparator.comparingInt(org.gbif.pipelines.io.avro.Parent::getOrder))
        .map(org.gbif.pipelines.io.avro.Parent::getEventType)
        .filter(Objects::nonNull)
        .collect(Collectors.toList());
  }

  private List<String> getParentsLineageVerbatimEventTypes() {
    return eventCore.getParentsLineage().stream()
        .sorted(Comparator.comparingInt(org.gbif.pipelines.io.avro.Parent::getOrder))
        .map(org.gbif.pipelines.io.avro.Parent::getVerbatimEventType)
        .filter(Objects::nonNull)
        .collect(Collectors.toList());
  }

  private List<String> getLineageEventIDs() {
    return eventCore.getParentsLineage().stream()
        .sorted(Comparator.comparingInt(org.gbif.pipelines.io.avro.Parent::getOrder))
        .map(org.gbif.pipelines.io.avro.Parent::getId)
        .collect(Collectors.toList());
  }

  private void mapMultimediaRecord(EventJsonRecord.Builder builder) {
    builder
        .setMultimediaItems(JsonConverter.convertMultimediaList(multimedia))
        .setMediaTypes(JsonConverter.convertMultimediaType(multimedia))
        .setMediaLicenses(JsonConverter.convertMultimediaLicense(multimedia));
  }

  public static <T> List<T> emptyListToNull(List<T> list) {
    return (list == null || list.isEmpty()) ? null : list;
  }

  private void mapHumboldtRecord(EventJsonRecord.Builder builder) {
    builder.setHumboldt(
        humboldtRecord.getHumboldtItems().stream()
            .map(
                h -> {
                  Humboldt.Builder humboldtBuilder =
                      Humboldt.newBuilder()
                          .setSiteCount(h.getSiteCount())
                          .setVerbatimSiteDescriptions(
                              emptyListToNull(h.getVerbatimSiteDescriptions()))
                          .setVerbatimSiteNames(emptyListToNull(h.getVerbatimSiteNames()))
                          .setGeospatialScopeAreaValue(h.getGeospatialScopeAreaValue())
                          .setGeospatialScopeAreaUnit(h.getGeospatialScopeAreaUnit())
                          .setTotalAreaSampledValue(h.getTotalAreaSampledValue())
                          .setTotalAreaSampledUnit(h.getTotalAreaSampledUnit())
                          .setEventDurationValue(h.getEventDurationValue())
                          .setEventDurationUnit(h.getEventDurationUnit())
                          .setTaxonCompletenessProtocols(
                              emptyListToNull(h.getTaxonCompletenessProtocols()))
                          .setIsTaxonomicScopeFullyReported(h.getIsTaxonomicScopeFullyReported())
                          .setIsAbsenceReported(h.getIsAbsenceReported())
                          .setHasNonTargetTaxa(h.getHasNonTargetTaxa())
                          .setAreNonTargetTaxaFullyReported(h.getAreNonTargetTaxaFullyReported())
                          .setIsLifeStageScopeFullyReported(h.getIsLifeStageScopeFullyReported())
                          .setIsDegreeOfEstablishmentScopeFullyReported(
                              h.getIsDegreeOfEstablishmentScopeFullyReported())
                          .setIsGrowthFormScopeFullyReported(h.getIsGrowthFormScopeFullyReported())
                          .setHasNonTargetOrganisms(h.getHasNonTargetOrganisms())
                          .setCompilationTypes(emptyListToNull(h.getCompilationTypes()))
                          .setCompilationSourceTypes(emptyListToNull(h.getCompilationSourceTypes()))
                          .setInventoryTypes(emptyListToNull(h.getInventoryTypes()))
                          .setProtocolNames(emptyListToNull(h.getProtocolNames()))
                          .setProtocolDescriptions(emptyListToNull(h.getProtocolDescriptions()))
                          .setProtocolReferences(emptyListToNull(h.getProtocolReferences()))
                          .setIsAbundanceReported(h.getIsAbundanceReported())
                          .setIsAbundanceCapReported(h.getIsAbundanceCapReported())
                          .setAbundanceCap(h.getAbundanceCap())
                          .setIsVegetationCoverReported(h.getIsVegetationCoverReported())
                          .setIsLeastSpecificTargetCategoryQuantityInclusive(
                              h.getIsLeastSpecificTargetCategoryQuantityInclusive())
                          .setHasVouchers(h.getHasVouchers())
                          .setVoucherInstitutions(emptyListToNull(h.getVoucherInstitutions()))
                          .setHasMaterialSamples(h.getHasMaterialSamples())
                          .setMaterialSampleTypes(emptyListToNull(h.getMaterialSampleTypes()))
                          .setSamplingPerformedBy(emptyListToNull(h.getSamplingPerformedBy()))
                          .setIsSamplingEffortReported(h.getIsSamplingEffortReported())
                          .setSamplingEffortValue(h.getSamplingEffortValue())
                          .setSamplingEffortUnit(h.getSamplingEffortUnit());

                  // Vocabulary conversion
                  Function<
                          List<org.gbif.pipelines.io.avro.VocabularyConcept>,
                          List<VocabularyConcept>>
                      vocabConverter =
                          vocabs ->
                              emptyListToNull(
                                  vocabs.stream()
                                      .map(
                                          v ->
                                              VocabularyConcept.newBuilder()
                                                  .setConcept(v.getConcept())
                                                  .setLineage(v.getLineage())
                                                  .build())
                                      .collect(Collectors.toList()));

                  humboldtBuilder.setTargetHabitatScope(emptyListToNull(h.getTargetHabitatScope()));
                  humboldtBuilder.setExcludedHabitatScope(
                      emptyListToNull(h.getExcludedHabitatScope()));
                  humboldtBuilder.setTargetGrowthFormScope(
                      emptyListToNull(h.getTargetGrowthFormScope()));
                  humboldtBuilder.setExcludedGrowthFormScope(
                      emptyListToNull(h.getExcludedGrowthFormScope()));
                  humboldtBuilder.setTargetLifeStageScope(
                      vocabConverter.apply(h.getTargetLifeStageScope()));
                  humboldtBuilder.setExcludedLifeStageScope(
                      vocabConverter.apply(h.getExcludedLifeStageScope()));
                  humboldtBuilder.setTargetDegreeOfEstablishmentScope(
                      vocabConverter.apply(h.getTargetDegreeOfEstablishmentScope()));
                  humboldtBuilder.setExcludedDegreeOfEstablishmentScope(
                      vocabConverter.apply(h.getExcludedDegreeOfEstablishmentScope()));

                  if (h.getEventDurationValue() != null && h.getEventDurationUnit() != null) {
                    DurationUnit eventDurationUnit = DurationUnit.valueOf(h.getEventDurationUnit());
                    humboldtBuilder.setEventDurationValueInMinutes(
                        h.getEventDurationValue() * eventDurationUnit.getDurationInMinutes());
                  }

                  // Taxon conversion
                  Function<
                          List<TaxonHumboldtRecord>, Map<String, List<HumboldtTaxonClassification>>>
                      taxonFn =
                          taxonRecords -> {
                            if (taxonRecords == null || taxonRecords.isEmpty()) return null;

                            Map<String, List<HumboldtTaxonClassification>> classifications =
                                new LinkedHashMap<>();
                            taxonRecords.forEach(
                                t -> {
                                  HumboldtTaxonClassification.Builder taxonBuilder =
                                      HumboldtTaxonClassification.newBuilder();

                                  if (t.getUsage() != null) {
                                    taxonBuilder.setUsage(
                                        TaxonUsage.newBuilder()
                                            .setKey(t.getUsage().getKey())
                                            .setName(t.getUsage().getName())
                                            .setRank(t.getUsage().getRank())
                                            .build());
                                  }

                                  if (t.getAcceptedUsage() != null) {
                                    taxonBuilder.setAcceptedUsage(
                                        TaxonUsage.newBuilder()
                                            .setKey(t.getAcceptedUsage().getKey())
                                            .setName(t.getAcceptedUsage().getName())
                                            .setRank(t.getAcceptedUsage().getRank())
                                            .build());
                                  }

                                  taxonBuilder.setIucnRedListCategoryCode(
                                      t.getIucnRedListCategoryCode());
                                  taxonBuilder.setEnvironments(
                                      t.getEnvironments() != null
                                          ? t.getEnvironments()
                                          : List.of());

                                  Map<String, String> classification = new LinkedHashMap<>();
                                  Map<String, String> classificationKeys = new LinkedHashMap<>();
                                  List<String> taxonKeys = new ArrayList<>();

                                  t.getClassification()
                                      .forEach(
                                          c -> {
                                            classification.put(c.getRank(), c.getName());
                                            classificationKeys.put(c.getRank(), c.getKey());
                                            taxonKeys.add(c.getKey());
                                          });

                                  taxonBuilder.setClassification(classification);
                                  taxonBuilder.setClassificationKeys(classificationKeys);
                                  taxonBuilder.setTaxonKeys(emptyListToNull(taxonKeys));
                                  taxonBuilder.setIssues(
                                      emptyListToNull(t.getIssues().getIssueList()));

                                  classifications
                                      .computeIfAbsent(t.getChecklistKey(), k -> new ArrayList<>())
                                      .add(taxonBuilder.build());
                                });

                            // Apply emptyListToNull to each map value
                            classifications.replaceAll((k, v) -> emptyListToNull(v));
                            return classifications.isEmpty() ? null : classifications;
                          };

                  humboldtBuilder.setTargetTaxonomicScope(
                      taxonFn.apply(h.getTargetTaxonomicScope()));
                  humboldtBuilder.setExcludedTaxonomicScope(
                      taxonFn.apply(h.getExcludedTaxonomicScope()));
                  humboldtBuilder.setAbsentTaxa(taxonFn.apply(h.getAbsentTaxa()));
                  humboldtBuilder.setNonTargetTaxa(taxonFn.apply(h.getNonTargetTaxa()));

                  return humboldtBuilder.build();
                })
            .collect(Collectors.toList()));
  }

  private void mapExtendedRecord(EventJsonRecord.Builder builder) {
    builder.setExtensions(JsonConverter.convertExtensions(verbatim));

    // Set raw as indexed
    extractOptValue(verbatim, DwcTerm.eventID).ifPresent(builder::setEventID);
    extractOptValue(verbatim, DwcTerm.institutionCode).ifPresent(builder::setInstitutionCode);
    extractOptValue(verbatim, DwcTerm.collectionCode).ifPresent(builder::setCollectionCode);
    extractOptValue(verbatim, DwcTerm.verbatimDepth).ifPresent(builder::setVerbatimDepth);
    extractOptValue(verbatim, DwcTerm.verbatimElevation).ifPresent(builder::setVerbatimElevation);
    extractLengthAwareOptValue(verbatim, DwcTerm.fieldNumber).ifPresent(builder::setFieldNumber);
    extractLengthAwareOptValue(verbatim, DwcTerm.island).ifPresent(builder::setIsland);
    extractLengthAwareOptValue(verbatim, DwcTerm.islandGroup).ifPresent(builder::setIslandGroup);
  }

  private void mapMoFFromVerbatim(EventJsonRecord.Builder builder) {
    MoFData moFData = convertMoFFromVerbatim(verbatim);
    if (!moFData.getMeasurementTypes().isEmpty()) {
      builder.setMeasurementTypes(new ArrayList<>(moFData.getMeasurementTypes()));
    }
    if (!moFData.getMeasurementTypeIDs().isEmpty()) {
      builder.setMeasurementTypeIDs(new ArrayList<>(moFData.getMeasurementTypeIDs()));
    }
  }

  private void mapIssues(EventJsonRecord.Builder builder) {
    JsonConverter.mapIssues(
        Arrays.asList(metadata, eventCore, temporal, location, multimedia, humboldtRecord),
        builder::setIssues,
        builder::setNotIssues);
  }

  private void mapCreated(ParentJsonRecord.Builder builder) {
    JsonConverter.getMaxCreationDate(
            metadata, eventCore, temporal, location, multimedia, humboldtRecord)
        .ifPresent(builder::setCreated);
  }

  private void mapDerivedMetadata(ParentJsonRecord.Builder builder) {
    builder.setDerivedMetadata(derivedMetadata);
  }

  private void mapLocationInheritedFields(ParentJsonRecord.Builder builder) {
    if (locationInheritedRecord != null && locationInheritedRecord.getId() != null) {
      builder.setLocationInherited(locationInheritedRecord);
    }
  }

  private void mapTemporalInheritedFields(ParentJsonRecord.Builder builder) {
    if (temporalInheritedRecord != null && temporalInheritedRecord.getId() != null) {
      builder.setTemporalInherited(temporalInheritedRecord);
    }
  }

  private void mapEventInheritedFields(ParentJsonRecord.Builder builder) {
    if (eventInheritedRecord != null && eventInheritedRecord.getId() != null) {
      builder.setEventInherited(eventInheritedRecord);
    }
  }

  protected static List<Parent> convertParents(List<org.gbif.pipelines.io.avro.Parent> parents) {
    if (parents == null) {
      return Collections.emptyList();
    }

    return parents.stream()
        .map(p -> Parent.newBuilder().setId(p.getId()).setEventType(p.getEventType()).build())
        .collect(Collectors.toList());
  }

  private void mapSortField(EventJsonRecord.Builder builder) {
    String eventID = extractOptValue(verbatim, DwcTerm.eventID).orElse(null);
    builder.setYearMonthEventIDSort(
        SortUtils.yearDescMonthAscEventIDAscSortKey(
            temporal.getYear(), temporal.getMonth(), eventID));
  }
}
