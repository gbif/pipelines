package org.gbif.pipelines.estools;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import org.gbif.pipelines.estools.client.EsConfig;
import org.gbif.pipelines.estools.model.DeleteByQueryTask;
import org.hamcrest.CoreMatchers;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;

/** Unit tests for {@link EsIndex}. */
public class EsIndexTest {

  private static final String DUMMY_HOST = "http://dummy.com";

  /** {@link Rule} requires this field to be public. */
  @Rule public ExpectedException thrown = ExpectedException.none();

  @Test
  public void deleteByQueryTaskIsPolledTillCompleted() {
    List<Integer> sleeps = new ArrayList<>();
    Iterator<DeleteByQueryTask> polls =
        List.of(task(false, 10, 0), task(false, 20, 0), task(true, 30, 0)).iterator();

    DeleteByQueryTask task = EsIndex.waitTillCompleted(polls::next, 7, 5, sleeps::add);

    assertEquals(30, task.getRecordsDeleted());
    assertEquals(List.of(7, 7), sleeps);
  }

  @Test
  public void deleteByQueryTaskNotCompletedFails() {
    List<Integer> sleeps = new ArrayList<>();

    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> EsIndex.waitTillCompleted(() -> task(false, 10, 0), 7, 3, sleeps::add));

    assertTrue(e.getMessage().contains("not completed"));
    assertEquals(List.of(7, 7, 7), sleeps);
  }

  @Test
  public void deleteByQueryTaskWithFailuresFails() {
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> EsIndex.waitTillCompleted(() -> task(true, 98, 2), 7, 3, s -> {}));

    assertTrue(e.getMessage().contains("2 failures"));
  }

  private static DeleteByQueryTask task(boolean completed, long deleted, int failures) {
    DeleteByQueryTask task = new DeleteByQueryTask();
    task.setCompleted(completed);
    task.setRecordsDeleted(deleted);
    task.setFailures(failures);
    return task;
  }

  @Test(expected = IllegalArgumentException.class)
  public void swapIndexInAliasNullAliasTest() {

    // When
    EsIndex.swapIndexInAliases(EsConfig.from(DUMMY_HOST), null, "index_1");

    // Should
    thrown.expectMessage("aliases are required");
  }

  @Test(expected = IllegalArgumentException.class)
  public void swapIndexInAliasEmptyAliasTest() {
    // When
    EsIndex.swapIndexInAliases(EsConfig.from(DUMMY_HOST), Collections.singleton(""), "index_1");

    // Should
    thrown.expectMessage("aliases are required");
  }

  @Test(expected = IllegalArgumentException.class)
  public void swapIndexInAliasNullIndexTest() {

    // When
    EsIndex.swapIndexInAliases(EsConfig.from(DUMMY_HOST), Collections.singleton("alias"), null);

    // Should
    thrown.expectMessage("index is required");
  }

  @Test(expected = IllegalArgumentException.class)
  public void swapIndexInAliasEmptyIndexTest() {

    // When
    EsIndex.swapIndexInAliases(EsConfig.from(DUMMY_HOST), Collections.singleton("alias"), "");

    // Should
    thrown.expectMessage("index is required");
  }

  @Test(expected = IllegalArgumentException.class)
  public void swapIndexInAliasWrongFormatIndexTest() {

    // When
    EsIndex.swapIndexInAliases(EsConfig.from(DUMMY_HOST), Collections.singleton("alias"), "index");

    // Should
    thrown.expectMessage(CoreMatchers.containsString("index has to follow the pattern"));
  }

  @Test(expected = IllegalArgumentException.class)
  public void countIndexDocumentsNullIndexTest() {

    // When
    EsIndex.countDocuments(EsConfig.from(DUMMY_HOST), null);

    // Should
    thrown.expectMessage("index is required");
  }

  @Test(expected = IllegalArgumentException.class)
  public void countIndexDocumentsEmptyIndexTest() {

    // When
    EsIndex.countDocuments(EsConfig.from(DUMMY_HOST), "");

    // Should
    thrown.expectMessage("index is required");
  }
}
