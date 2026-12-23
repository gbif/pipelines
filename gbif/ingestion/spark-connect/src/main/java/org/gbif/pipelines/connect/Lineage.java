package org.gbif.pipelines.connect;

import static org.apache.spark.sql.functions.array;
import static org.apache.spark.sql.functions.array_contains;
import static org.apache.spark.sql.functions.bool_or;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.max_by;
import static org.apache.spark.sql.functions.not;
import static org.apache.spark.sql.functions.size;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.to_json;
import static org.apache.spark.sql.functions.when;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/** Finds all the parents of events, by joining to the next parent until there are no more. */
class Lineage {

  /**
   * From events with an eventId, parentEventId and eventType, a row for each eventId with its
   * lineage, as a JSON list of Parent from the top down, and hasCycle if an event is its own
   * parent.
   */
  static Dataset<Row> of(Dataset<Row> events, String path) {
    Dataset<Row> parents =
        events
            .where(col("eventId").isNotNull())
            .dropDuplicates("eventId")
            .select(
                col("eventId").as("next"),
                struct(col("eventId").as("id"), col("eventType")).as("parent"),
                col("parentEventId"));
    Dataset<Row> level =
        InterpretJob.save(
            checked(
                parents.select(
                    col("next").as("eventId"),
                    array().cast("array<struct<id:string,eventType:string>>").as("lineage"),
                    col("parentEventId").as("next"))),
            path + "-0");
    Dataset<Row> levels = level;
    for (int i = 1; !level.isEmpty(); i++) {
      level =
          InterpretJob.save(
              checked(
                  level
                      .where(col("next").isNotNull())
                      .join(parents, "next")
                      .select(
                          col("eventId"),
                          concat(array(col("parent")), col("lineage")).as("lineage"),
                          col("parentEventId").as("next"))),
              path + "-" + i);
      levels = levels.union(level);
    }
    return levels
        .groupBy("eventId")
        .agg(
            to_json(max_by(col("lineage"), size(col("lineage")))).as("lineage"),
            bool_or(col("hasCycle")).as("hasCycle"));
  }

  /** Flags an event that is its own parent, and has no next parent if it would repeat one. */
  private static Dataset<Row> checked(Dataset<Row> level) {
    Column isSelf = coalesce(col("next").equalTo(col("eventId")), lit(false));
    Column isKnown = array_contains(col("lineage.id"), col("next"));
    return level
        .withColumn("hasCycle", isSelf)
        .withColumn("next", when(not(isSelf.or(isKnown)), col("next")));
  }
}
