package org.gbif.pipelines.estools.service;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.UnsupportedEncodingException;
import java.util.Set;
import org.apache.http.HttpEntity;
import org.apache.http.nio.entity.NStringEntity;
import org.gbif.pipelines.estools.model.DeleteByQueryTask;
import org.junit.Test;

/** Tests the {@link HttpResponseParser}. */
public class HttpResponseParserTest {

  @Test
  public void parseCreatedIndexResponseTest() {

    // State
    String path = "/responses/create-index.json";

    // When
    String index = HttpResponseParser.parseCreatedIndexResponse(getEntityFromResponse(path));

    // Should
    assertEquals("idxtest", index);
  }

  @Test
  public void parseIndexesTest() {

    // State
    String path = "/responses/alias-indexes.json";

    // When
    Set<String> indexes =
        HttpResponseParser.parseIndexesInAliasResponse(getEntityFromResponse(path));

    // Should
    assertEquals(2, indexes.size());
    assertTrue(indexes.contains("idx1"));
    assertTrue(indexes.contains("idx2"));
  }

  @Test
  public void parseRunningDeleteByQueryTaskTest() {
    DeleteByQueryTask task =
        HttpResponseParser.parseDeleteByQueryTask(
            getEntityFromResponse("/responses/delete-by-query-task-running.json"));

    assertFalse(task.isCompleted());
    assertEquals(40, task.getRecordsDeleted());
    assertEquals(0, task.getFailures());
  }

  @Test
  public void parseDeleteByQueryTaskFailuresTest() {
    DeleteByQueryTask task =
        HttpResponseParser.parseDeleteByQueryTask(
            getEntityFromResponse("/responses/delete-by-query-task-failures.json"));

    assertTrue(task.isCompleted());
    assertEquals(98, task.getRecordsDeleted());
    assertEquals(2, task.getFailures());
  }

  private HttpEntity getEntityFromResponse(String path) {
    String json = JsonHandler.toString(getClass().getResourceAsStream(path));
    try {
      return new NStringEntity(json);
    } catch (UnsupportedEncodingException ex) {
      throw new IllegalStateException(ex.getMessage(), ex);
    }
  }
}
