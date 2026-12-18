package org.gbif.pipelines.spark.export;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.to_json;
import static org.apache.spark.sql.functions.transform;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.UnaryOperator;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.gbif.dwc.terms.AcTerm;
import org.gbif.dwc.terms.DcTerm;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.EcoTerm;
import org.gbif.dwc.terms.GadmTerm;
import org.gbif.dwc.terms.GbifInternalTerm;
import org.gbif.dwc.terms.GbifTerm;
import org.gbif.dwc.terms.IucnTerm;
import org.gbif.dwc.terms.ObisTerm;
import org.gbif.dwc.terms.Term;

/**
 * Turns nested Spark columns into plain ones: every column of the result is a primitive or an array
 * of primitives, with no structs or maps, so any Parquet reader can read it and select single
 * columns.
 *
 * <ul>
 *   <li>A primitive or an array of primitives is kept.
 *   <li>A vocabulary concept ({@code {concept, lineage}}) becomes {@code <name>} with the concept
 *       and {@code <name>Lineage} with its lineage; {@code {concepts, lineage}} the same with an
 *       array of concepts.
 *   <li>Any other struct is expanded into one column per field, {@code <name><Field>}, e.g. {@code
 *       geologicalTime.gt} becomes {@code geologicalTimeGt}.
 *   <li>An array of taxa ({@code {checklistKey, usage {key, name, rank}, acceptedUsage, ...}}, the
 *       Humboldt scopes) becomes parallel lists of plain values: {@code <name>ChecklistKey}, {@code
 *       <name>UsageKey}, {@code <name>UsageName}, {@code <name>UsageRank}, and the same for the
 *       accepted usage. Item {@code i} of each list is taxon {@code i}.
 *   <li>A map, any other array of structs and an array of arrays become a JSON string.
 * </ul>
 *
 * <p>The lower case column names of the HDFS records ({@code decimallatitude}) are turned back into
 * the simple names of their terms ({@code decimalLatitude}) by {@link #camelName(String)}.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class FlatColumns {

  /** Lower case name -> simple name of the known terms, the first enum given wins. */
  private static final Map<String, String> TERM_NAMES = termNames();

  /**
   * Names of the HDFS record fields that are not the lower cased simple name of a term, or that
   * would otherwise resolve to the wrong one.
   */
  private static final Map<String, String> OVERRIDES =
      Map.ofEntries(
          Map.entry("gbifid", "gbifID"),
          Map.entry("class_", "class"),
          Map.entry("eventdategte", "eventDateGte"),
          Map.entry("eventdatelte", "eventDateLte"),
          Map.entry("parenteventgbifid", "parentEventGbifID"),
          Map.entry("taxonkeys", "taxonKeys"),
          Map.entry("taxonomicissue", "taxonomicIssue"),
          Map.entry("nontaxonomicissue", "nonTaxonomicIssue"),
          Map.entry("checklistkey", "checklistKey"),
          Map.entry("isincluster", "isInCluster"),
          Map.entry("dwcaextension", "dwcaExtension"),
          Map.entry("datasetcategory", "datasetCategory"),
          Map.entry("hasgeospatialissues", "hasGeospatialIssues"),
          Map.entry("hascoordinate", "hasCoordinate"),
          Map.entry("issequenced", "isSequenced"),
          Map.entry("isinvasive", "isInvasive"),
          Map.entry("repatriated", "repatriated"),
          Map.entry("relativeorganismquantity", "relativeOrganismQuantity"),
          Map.entry("gbifregion", "gbifRegion"),
          Map.entry("publishedbygbifregion", "publishedByGbifRegion"),
          Map.entry("geologicaltime", "geologicalTime"),
          Map.entry("lithostratigraphy", "lithostratigraphy"),
          Map.entry("biostratigraphy", "biostratigraphy"),
          Map.entry("distancefromcentroidinmeters", "distanceFromCentroidInMeters"),
          Map.entry("marineregionid", "marineRegionID"),
          Map.entry("kbasiteid", "kbaSiteID"),
          Map.entry("measurementtypeid", "measurementTypeID"),
          Map.entry("measurementtype", "measurementType"),
          Map.entry("level0gid", "level0Gid"),
          Map.entry("level0name", "level0Name"),
          Map.entry("level1gid", "level1Gid"),
          Map.entry("level1name", "level1Name"),
          Map.entry("level2gid", "level2Gid"),
          Map.entry("level2name", "level2Name"),
          Map.entry("level3gid", "level3Gid"),
          Map.entry("level3name", "level3Name"));

  /** The simple name of the term a lower case HDFS column name stands for, else the name. */
  public static String camelName(String lowerCaseName) {
    String lower = lowerCaseName.toLowerCase(Locale.ROOT);
    String name = OVERRIDES.get(lower);
    if (name != null) {
      return name;
    }
    name = TERM_NAMES.get(lower);
    return name != null ? name : lowerCaseName;
  }

  /**
   * Flattens every column of the frame, renaming top level columns with {@code rename}. Fails if
   * two columns end up with the same name, ignoring case (DuckDB and Hive compare names without
   * case).
   */
  public static Dataset<Row> flatten(Dataset<Row> df, UnaryOperator<String> rename) {
    List<Column> columns = new ArrayList<>();
    for (StructField f : df.schema().fields()) {
      columns.addAll(flatColumns(col(quote(f.name())), f.dataType(), rename.apply(f.name())));
    }
    return checkUnique(df.select(columns.toArray(new Column[0])));
  }

  /** The plain columns for one, possibly nested, column, named {@code name} or after it. */
  public static List<Column> flatColumns(Column column, DataType type, String name) {
    List<Column> out = new ArrayList<>();
    if (type instanceof StructType) {
      StructType struct = (StructType) type;
      Set<String> fields = new HashSet<>(List.of(struct.fieldNames()));
      if (fields.equals(Set.of("concept", "lineage"))) {
        out.add(column.getField("concept").as(name));
        out.add(column.getField("lineage").as(name + "Lineage"));
      } else if (fields.equals(Set.of("concepts", "lineage"))) {
        out.add(column.getField("concepts").as(name));
        out.add(column.getField("lineage").as(name + "Lineage"));
      } else {
        for (StructField f : struct.fields()) {
          out.addAll(
              flatColumns(column.getField(f.name()), f.dataType(), name + capitalise(f.name())));
        }
      }
    } else if (isTaxonArray(type)) {
      StructType taxon = (StructType) ((ArrayType) type).elementType();
      out.add(transform(column, t -> t.getField("checklistKey")).as(name + "ChecklistKey"));
      for (String usage : List.of("usage", "acceptedUsage")) {
        if (taxon.getFieldIndex(usage).isEmpty()
            || !(taxon.apply(usage).dataType() instanceof StructType)) {
          continue;
        }
        StructType u = (StructType) taxon.apply(usage).dataType();
        for (String field : List.of("key", "name", "rank")) {
          if (u.getFieldIndex(field).isDefined()) {
            out.add(
                transform(column, t -> t.getField(usage).getField(field))
                    .as(name + capitalise(usage) + capitalise(field)));
          }
        }
      }
    } else if (type instanceof MapType || isNestedArray(type)) {
      out.add(to_json(column).as(name));
    } else {
      out.add(column.as(name));
    }
    return out;
  }

  /** True for an array of taxa: structs with a checklistKey and a usage. */
  static boolean isTaxonArray(DataType type) {
    if (!(type instanceof ArrayType) || !(((ArrayType) type).elementType() instanceof StructType)) {
      return false;
    }
    StructType element = (StructType) ((ArrayType) type).elementType();
    return element.getFieldIndex("checklistKey").isDefined()
        && element.getFieldIndex("usage").isDefined();
  }

  /** True for an array of structs, maps or arrays. */
  static boolean isNestedArray(DataType type) {
    if (!(type instanceof ArrayType)) {
      return false;
    }
    DataType element = ((ArrayType) type).elementType();
    return element instanceof StructType
        || element instanceof MapType
        || element instanceof ArrayType;
  }

  /** True if the type is a primitive or an array of primitives. */
  public static boolean isPlain(DataType type) {
    if (type instanceof ArrayType) {
      return !isNestedArray(type);
    }
    return !(type instanceof StructType) && !(type instanceof MapType);
  }

  static String capitalise(String s) {
    return s.isEmpty() ? s : Character.toUpperCase(s.charAt(0)) + s.substring(1);
  }

  /** Backticks a column name for {@code col()}, which would otherwise read dots as nesting. */
  static String quote(String name) {
    return "`" + name.replace("`", "``") + "`";
  }

  /** Fails if two columns of the frame have the same name, ignoring case. */
  public static Dataset<Row> checkUnique(Dataset<Row> df) {
    Map<String, String> seen = new HashMap<>();
    for (String name : df.schema().fieldNames()) {
      String previous = seen.put(name.toLowerCase(Locale.ROOT), name);
      if (previous != null) {
        throw new IllegalStateException(
            "Two export columns named " + previous + " and " + name + " (names ignore case)");
      }
    }
    return df;
  }

  private static Map<String, String> termNames() {
    Map<String, String> names = new HashMap<>();
    List<Term[]> enums =
        List.of(
            DwcTerm.values(),
            GbifTerm.values(),
            DcTerm.values(),
            IucnTerm.values(),
            GadmTerm.values(),
            EcoTerm.values(),
            ObisTerm.values(),
            AcTerm.values(),
            GbifInternalTerm.values());
    for (Term[] terms : enums) {
      for (Term t : terms) {
        names.putIfAbsent(t.simpleName().toLowerCase(Locale.ROOT), t.simpleName());
      }
    }
    return names;
  }
}
