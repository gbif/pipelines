package org.gbif.pipelines.spark.export;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.avro.Schema;
import org.gbif.api.vocabulary.Extension;
import org.gbif.dwc.terms.Term;
import org.gbif.dwc.terms.TermFactory;
import org.gbif.dwc.terms.UnknownTerm;
import org.gbif.occurrence.download.hive.ExtensionTable;
import org.gbif.terms.utils.TermUtils;

/**
 * The verbatim terms and extensions of the export, and the column names they get.
 *
 * <p>A term is named by its simple name, e.g. {@code scientificName}. Where two known terms share a
 * simple name (ignoring case), or the name is reserved by a column of the table, both are named
 * {@code <prefix>_<simpleName>}, e.g. {@code dc_type} and {@code dcterms_type}.
 */
public final class ExportTerms implements Serializable {

  private static final long serialVersionUID = 1L;

  /** A verbatim term as a column. */
  public static final class TermColumn implements Serializable {
    private static final long serialVersionUID = 1L;
    public final String name;
    public final String qualifiedName;

    TermColumn(String name, String qualifiedName) {
      this.name = name;
      this.qualifiedName = qualifiedName;
    }
  }

  /** A known extension, exported as a table of its own. */
  public static final class ExtensionTableDef implements Serializable {
    private static final long serialVersionUID = 1L;

    /** Table name, e.g. measurement_or_fact */
    public final String name;

    /**
     * Directory of the table, relative to the export's root, e.g. extensions/measurement_or_fact.
     * Also its name in the manifest.
     */
    public final String directory;

    public final String rowType;
    public final List<TermColumn> terms;

    ExtensionTableDef(String name, String rowType, List<TermColumn> terms) {
      this.name = name;
      this.directory = EXTENSIONS_DIRECTORY + "/" + name;
      this.rowType = rowType;
      this.terms = terms;
    }
  }

  /** Column of every verbatim table holding the terms that are not known, as a JSON object. */
  public static final String OTHER_TERMS = "otherTerms";

  /** Column of the extension tables giving the position of the row in the record's extension. */
  public static final String ROW_NUMBER = "rowNumber";

  /** The terms of the occurrence export, keyed by gbifID. */
  public static final ExportTerms OCCURRENCE = new ExportTerms(ParquetExport.GBIF_ID);

  /**
   * The terms of the event export, keyed by eventID. The verbatim term dwc:eventID is named {@code
   * dwc_eventID} there, as the key column takes its name.
   */
  public static final ExportTerms EVENT = new ExportTerms(ParquetExport.EVENT_ID);

  /** The known core terms, in {@link TermUtils#verbatimTerms()} order. */
  public final List<TermColumn> coreTerms;

  /** The known extensions, by directory name. */
  public final List<ExtensionTableDef> extensions;

  private ExportTerms(String keyColumn) {
    // columns of the verbatim tables that are not terms; a term may not take their names
    Set<String> reserved = new HashSet<>();
    for (String c : List.of(keyColumn, "id", "coreId", ROW_NUMBER, OTHER_TERMS)) {
      reserved.add(c.toLowerCase(Locale.ROOT));
    }
    this.coreTerms =
        termColumns(
            TermUtils.verbatimTerms().stream()
                .map(Term::qualifiedName)
                .collect(Collectors.toList()),
            reserved);
    this.extensions = extensions(reserved);
  }

  /** The extension table for a row type; null if not known. */
  public ExtensionTableDef extensionFor(String rowType) {
    for (ExtensionTableDef e : extensions) {
      if (e.rowType.equals(rowType)) {
        return e;
      }
    }
    return null;
  }

  /**
   * Directory of the extension tables, under the export's root (and under each country's directory
   * of {@link CountryCuts}). Their own names would clash with the interpreted tables (occurrence,
   * multimedia, humboldt), so they sit apart.
   */
  public static final String EXTENSIONS_DIRECTORY = "extensions";

  /** e.g. MEASUREMENT_OR_FACT -> measurement_or_fact, in extensions/measurement_or_fact */
  static String tableName(Extension extension) {
    return extension.name().toLowerCase(Locale.ROOT);
  }

  private static List<ExtensionTableDef> extensions(Set<String> reserved) {
    List<ExtensionTableDef> defs = new ArrayList<>();
    for (ExtensionTable table : ExtensionTable.tableExtensions()) {
      Extension extension = table.getExtension();
      List<String> qualifiedNames = new ArrayList<>();
      for (Schema.Field f : table.getSchema().getFields()) {
        // the verbatim fields of the extension table document the term they hold
        if (f.name().startsWith("v_") && f.doc() != null) {
          qualifiedNames.add(f.doc());
        }
      }
      defs.add(
          new ExtensionTableDef(
              tableName(extension), extension.getRowType(), termColumns(qualifiedNames, reserved)));
    }
    defs.sort((a, b) -> a.directory.compareTo(b.directory));
    return Collections.unmodifiableList(defs);
  }

  /** Column names for the terms, unique ignoring case. */
  static List<TermColumn> termColumns(List<String> qualifiedNames, Set<String> reserved) {
    TermFactory factory = TermFactory.instance();
    List<Term> terms = new ArrayList<>();
    Set<String> seen = new HashSet<>();
    for (String qn : qualifiedNames) {
      Term term = factory.findTerm(qn);
      if (term == null || term instanceof UnknownTerm || !seen.add(term.qualifiedName())) {
        continue;
      }
      terms.add(term);
    }
    Map<String, Integer> counts = new HashMap<>();
    terms.forEach(t -> counts.merge(t.simpleName().toLowerCase(Locale.ROOT), 1, Integer::sum));

    List<TermColumn> columns = new ArrayList<>();
    Set<String> names = new HashSet<>(reserved);
    for (Term t : terms) {
      String simple = t.simpleName();
      String lower = simple.toLowerCase(Locale.ROOT);
      String name = counts.get(lower) == 1 && !reserved.contains(lower) ? simple : prefixedName(t);
      if (!names.add(name.toLowerCase(Locale.ROOT))) {
        throw new IllegalStateException("Duplicate verbatim term column " + name);
      }
      columns.add(new TermColumn(name, t.qualifiedName()));
    }
    return Collections.unmodifiableList(columns);
  }

  private static String prefixedName(Term t) {
    String prefix = t.prefix() == null ? "" : t.prefix().replaceAll("[^A-Za-z0-9]", "_");
    return prefix.isEmpty() ? t.simpleName() : prefix + "_" + t.simpleName();
  }
}
