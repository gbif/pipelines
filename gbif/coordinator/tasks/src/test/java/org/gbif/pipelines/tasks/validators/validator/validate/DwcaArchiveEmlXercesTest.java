package org.gbif.pipelines.tasks.validators.validator.validate;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.UUID;
import java.util.stream.Collectors;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.validation.SchemaFactory;
import org.gbif.common.messaging.api.messages.PipelinesArchiveValidatorMessage;
import org.gbif.dwca.validation.xml.SchemaValidatorFactory;
import org.gbif.pipelines.tasks.validators.validator.ArchiveValidatorConfiguration;
import org.gbif.validator.api.DwcFileType;
import org.gbif.validator.api.Metrics;
import org.gbif.validator.api.Metrics.FileInfo;
import org.gbif.validator.api.Validation.Status;
import org.gbif.validator.ws.client.ValidationWsClient;
import org.junit.Test;

/**
 * The archive validator's EML check with Apache Xerces as the JAXP default, as on this module's
 * classpath. gbif-eml-validation 1.0.0 set the JAXP access restrictions (accessExternalDTD,
 * accessExternalSchema) on whatever parser JAXP returned; Xerces rejects them, so every EML was
 * reported as unreadable. Fixed in 1.0.1, which uses the JDK's own parser and schema factory.
 */
public class DwcaArchiveEmlXercesTest {

  /** Without Xerces as the JAXP default, the test below proves nothing. */
  @Test
  public void xercesIsTheJaxpDefaultTest() {
    assertTrue(
        DocumentBuilderFactory.newInstance().getClass().getName().startsWith("org.apache.xerces."));
    assertTrue(
        SchemaFactory.newInstance(XMLConstants.W3C_XML_SCHEMA_NS_URI)
            .getClass()
            .getName()
            .startsWith("org.apache.xerces."));
  }

  @Test
  public void validEmlHasNoIssuesWithXercesTest() {

    // State: an archive whose eml.xml is valid against its schema and passes the quality rules
    UUID key = UUID.fromString("9bed66b3-4caa-42bb-9c93-71d7ba109dad");
    ValidationWsClient validationClient =
        ValidationWsClientStub.builder().key(key).status(Status.RUNNING).build();
    ArchiveValidatorConfiguration config = new ArchiveValidatorConfiguration();
    config.archiveRepository = this.getClass().getResource("/dataset/dwca").getPath();

    PipelinesArchiveValidatorMessage message = new PipelinesArchiveValidatorMessage();
    message.setAttempt(1);
    message.setDatasetUuid(key);

    // When
    DwcaArchiveValidator.builder()
        .message(message)
        .config(config)
        .validationClient(validationClient)
        .schemaValidatorFactory(new SchemaValidatorFactory())
        .build()
        .validate();

    // Should: no EML issues (1.0.0 reports it as not well-formed)
    FileInfo metadata = validationClient.get(key).getMetrics().getFileInfos().get(0);
    assertEquals(DwcFileType.METADATA, metadata.getFileType());
    assertEquals(
        "",
        metadata.getIssues().stream()
            .map(DwcaArchiveEmlXercesTest::describe)
            .collect(Collectors.joining("\n")));
  }

  private static String describe(Metrics.IssueInfo issue) {
    return issue.getIssue()
        + " "
        + issue.getSamples().stream()
            .map(Metrics.IssueSample::getRelatedData)
            .collect(Collectors.toList());
  }
}
