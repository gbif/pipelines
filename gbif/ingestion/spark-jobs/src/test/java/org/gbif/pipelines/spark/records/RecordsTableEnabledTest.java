package org.gbif.pipelines.spark.records;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import org.gbif.pipelines.core.config.model.IndexConfig;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.junit.Test;

public class RecordsTableEnabledTest {

  @Test
  public void disabledByDefault() {
    assertFalse(RecordsTableWriter.isEnabled(new PipelinesConfig()));
  }

  @Test
  public void enabled() {
    assertTrue(RecordsTableWriter.isEnabled(config(true, true)));
    assertTrue(RecordsTableWriter.isEnabled(config(true, false)));
  }

  @Test
  public void disabledWithSource() {
    assertFalse(RecordsTableWriter.isEnabled(config(false, true)));
  }

  /** The API would have nowhere to read the records from */
  @Test
  public void disabledWithoutSourceFails() {
    assertThrows(
        IllegalStateException.class, () -> RecordsTableWriter.isEnabled(config(false, false)));
  }

  @Test
  public void missingRecordsTableConfigIsDisabled() {
    PipelinesConfig config = config(true, true);
    config.setRecordsTableConfig(null);
    assertFalse(RecordsTableWriter.isEnabled(config));
  }

  private static PipelinesConfig config(boolean recordsEnabled, boolean sourceEnabled) {
    PipelinesConfig config = new PipelinesConfig();
    config.getRecordsTableConfig().setEnabled(recordsEnabled);
    IndexConfig indexConfig = new IndexConfig();
    indexConfig.setSourceEnabled(sourceEnabled);
    config.setIndexConfig(indexConfig);
    return config;
  }
}
