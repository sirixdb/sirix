package io.sirix.access.trx.page;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.page.ForcedForms;
import io.sirix.spec.Verifies;
import java.io.StringReader;
import java.nio.file.Path;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * TXN-924, clause 2: the cursor of a writer never reads a page while the flush writes over its
 * records.
 */
@Verifies("TXN-924")
final class CursorOnAdoptedPagesTest {

  @TempDir
  Path directory;

  /**
   * One page is changed by the importer itself; 3,000 records are some ten pages that it hands over.
   */
  @ParameterizedTest
  @ValueSource(ints = {100, 3_000, 60_000})
  @DisplayName("TXN-924: between a bulk import and its commit the importing transaction reads every record")
  void theImportingTransactionReadsWhatItImported(final int records) {
    try (ForcedForms forms = ForcedForms.slotted()) {
      importAndRead(records);
    }
  }

  /** The image that the flush writes over the records of a page is one of rows here. */
  @ParameterizedTest
  @ValueSource(ints = {100, 3_000, 60_000})
  @DisplayName("TXN-924, FMT-265: the importing transaction reads every record of pages that are stored as rows")
  void theImportingTransactionReadsWhatItImportedAsRows(final int records) {
    try (ForcedForms forms = ForcedForms.rows()) {
      importAndRead(records);
    }
  }

  private void importAndRead(final int records) {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder("r").hashType(HashType.NONE).storeChildCount(false).build());
      try (JsonResourceSession session = database.beginResourceSession("r")) {
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          ParallelBulkJsonImporter.assemble(writer, new StringReader(document(records)), 4_096, 3);
          everyRecordInOrder(writer, records);
          StorageEpochTestSupport.startFlush(writer);
          for (int walk = 0; walk < 3; walk++) {
            everyRecordInOrder(writer, records);
          }
          writer.commit();
        }
        try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          everyRecordInOrder(reader, records);
        }
      }
    }
  }

  /**
   * A value of some hundred bytes is too long for a slot, one of some thousand has a page of its own.
   */
  private static String name(final int record) {
    return "name of " + record + switch (record % 500) {
      case 7 -> "x".repeat(700);
      case 8 -> "y".repeat(5_000);
      default -> "";
    };
  }

  private static String document(final int records) {
    final StringBuilder json = new StringBuilder(records * 30).append('[');
    for (int i = 0; i < records; i++) {
      json.append(i == 0
          ? ""
          : ",").append("{\"id\":").append(i).append(",\"name\":\"").append(name(i)).append("\"}");
    }
    return json.append(']').toString();
  }

  private static void everyRecordInOrder(final JsonNodeReadOnlyTrx cursor, final int records) {
    cursor.moveToDocumentRoot();
    assertTrue(cursor.moveToFirstChild());
    int record = 0;
    for (boolean there = cursor.moveToFirstChild(); there; there = cursor.moveToRightSibling()) {
      final long object = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      assertEquals(record, cursor.getNumberValue().intValue());
      assertTrue(cursor.moveToRightSibling());
      assertEquals(name(record), cursor.getValue());
      assertTrue(cursor.moveTo(object));
      record++;
    }
    assertEquals(records, record);
  }
}
