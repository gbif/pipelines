package org.gbif.pipelines.estools.model;

import java.io.Serializable;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class DeleteByQueryTask implements Serializable {

  private boolean completed;
  private long recordsDeleted;

  /** Documents that couldn't be deleted, e.g. because of shard failures */
  private int failures;
}
