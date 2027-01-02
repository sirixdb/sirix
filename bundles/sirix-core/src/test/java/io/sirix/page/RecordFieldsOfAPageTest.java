package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.cache.PageContainer;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The name and the neighbours of a record, read from a page without a cursor (TXN-914). */
final class RecordFieldsOfAPageTest {

  @TempDir
  Path directory;

  @Test
  void everyRecordGivesWhatTheCursorGives() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("database")));
    try (final var database = Databases.openJsonDatabase(directory.resolve("database"))) {
      database.createResource(ResourceConfiguration.newBuilder("resource").build());
      try (final var session = database.beginResourceSession("resource");
          final JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader(
                "[{\"a\":1,\"b\":\"x\",\"c\":null,\"d\":true,\"e\":{\"a\":1},\"f\":[1,2]},{},[]]"),
            JsonNodeTrx.Commit.NO);
        wtx.commit();
        assertTrue(wtx.moveToDocumentRoot() && wtx.moveToFirstChild() && wtx.moveToFirstChild());
        wtx.insertObjectRecordAsFirstChild("new", new NumberValue(1));

        final PageContainer pages = requireNonNull(wtx.getStorageEngineWriter().getChangedDocumentPage(0));
        final KeyValueLeafPage page = (KeyValueLeafPage) pages.getComplete();
        final Set<NodeKind> named = new HashSet<>();
        final int records = (int) wtx.getMaxNodeKey() - 1;
        for (int slot = 1; slot <= records; slot++) {
          final int record = slot;
          try (final var rtx = session.beginNodeReadOnlyTrx()) {
            assertTrue(rtx.moveTo(slot), "the control: node " + slot);
            assertEquals(1L, page.getInlineRecords(0) >>> slot & 1L, "node " + slot);
            assertEquals(rtx.getLeftSiblingKey(), page.getSlotSiblingKey(slot, false), "left of " + slot);
            assertEquals(rtx.getRightSiblingKey(), page.getSlotSiblingKey(slot, true), "right of " + slot);
            if (rtx.getKind().playsObjectKeyRole()) {
              named.add(rtx.getKind());
              assertEquals(rtx.getNameKey(), page.getSlotNameKey(slot), "name of " + slot);
            } else {
              assertThrows(IllegalStateException.class, () -> page.getSlotNameKey(record), "no name: " + slot);
            }
          }
        }
        assertEquals(6, named.size(), "the control: every kind of member");
        assertEquals(0L, page.getInlineRecords(15), "the last 64 slots hold nothing");
        assertEquals(0L, page.getInlineRecords(0) >>> records + 1, "no record behind the last one");
        assertThrows(IllegalStateException.class, () -> page.getSlotNameKey(1_000));
        assertThrows(IllegalStateException.class, () -> page.getSlotSiblingKey(1_000, true));
        assertThrows(IllegalStateException.class, () -> page.getSlotSiblingKey(0, true),
            "the document has no neighbours");
        wtx.rollback();
      }
    }
  }
}
