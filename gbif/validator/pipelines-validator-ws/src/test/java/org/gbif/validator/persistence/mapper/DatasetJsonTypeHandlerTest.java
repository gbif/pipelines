package org.gbif.validator.persistence.mapper;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Types;
import java.util.List;
import javax.sql.rowset.CachedRowSet;
import javax.sql.rowset.RowSetMetaDataImpl;
import javax.sql.rowset.RowSetProvider;
import org.gbif.api.vocabulary.License;
import org.junit.jupiter.api.Test;

class DatasetJsonTypeHandlerTest {

  @Test
  void readsLicenseUrlsAndEnumNamesFromDatasetColumn() throws Exception {
    DatasetJsonTypeHandler handler = new DatasetJsonTypeHandler(new ObjectMapper());
    RowSetMetaDataImpl metadata = new RowSetMetaDataImpl();
    metadata.setColumnCount(1);
    metadata.setColumnName(1, "dataset");
    metadata.setColumnType(1, Types.OTHER);

    try (CachedRowSet rows = RowSetProvider.newFactory().createCachedRowSet()) {
      rows.setMetaData(metadata);
      for (String license :
          List.of(
              "http://creativecommons.org/licenses/by-nc/4.0/legalcode",
              "https://creativecommons.org/licenses/by-nc/4.0/",
              "CC_BY_NC_4_0")) {
        rows.moveToInsertRow();
        rows.updateString(1, "{\"license\":\"" + license + "\"}");
        rows.insertRow();
        rows.moveToCurrentRow();
      }

      rows.beforeFirst();
      while (rows.next()) {
        assertEquals(License.CC_BY_NC_4_0, handler.getNullableResult(rows, "dataset").getLicense());
      }
    }
  }
}
