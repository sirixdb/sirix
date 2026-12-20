package io.sirix.page.pax;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class IntegerHistoryDeletionTest {
  @Test
  void onlyAVisibleTerminalDeletionStopsTheSearchForAnOlderPrice(@TempDir final Path directory) {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder("items").storeNodeHistory(true).storeIntegerHistory(true).build());
      try (final var session = database.beginResourceSession("items"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"price\":0,\"other\":8}"),
            JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        final long object = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long first = writer.getNodeKey();
        assertTrue(writer.moveToRightSibling());
        final long other = writer.getNodeKey();
        writer.commit();

        assertTrue(writer.moveTo(first));
        writer.setNumberValue(-10);
        assertTrue(writer.moveTo(other));
        writer.setNumberValue(3.25);
        writer.commit();

        removeAndCommit(writer, first);
        final long second = insertAndCommit(writer, object, 15);
        assertNotEquals(first, second);
        removeAndCommit(writer, second);
        removeAndCommit(writer, other);
        final long third = insertAndCommit(writer, object, 27);
        assertNotEquals(first, third);
        assertNotEquals(second, third);

        try (final var pin = session.beginStorageEngineReader(7)) {
          for (final long budget : new long[] {0, 64 * 1024}) {
            for (final boolean prepare : new boolean[] {false, true}) {
              final var reader = new CoveringLongHistory(pin, budget);
              assertFalse(reader.deletionConfirmed());
              if (prepare) {
                reader.prepare(third, second, first, other);
              }
              final long[] newestFirst = {third, second, first};
              // The caller knows these IDs represent successive lifetimes of the same field.
              checkSearch(reader, newestFirst, 1, first, 0L);
              checkSearch(reader, newestFirst, 2, first, -10L);
              checkSearch(reader, newestFirst, 3, first, null);
              checkSearch(reader, newestFirst, 4, second, 15L);
              checkSearch(reader, newestFirst, 5, second, null);
              checkSearch(reader, newestFirst, 6, second, null);
              checkSearch(reader, newestFirst, 7, third, 27L);

              // A replacement does not erase the old ID's terminal deletion.
              checkMiss(reader, first, 7, true);
              checkValue(reader, first, 2, -10);
              checkMiss(reader, first, 3, true);
              checkMiss(reader, third, 6, false);
              checkMiss(reader, second, 7, true);
              checkMiss(reader, third + 1, 7, false);

              // A decimal edit makes "other" plain. Its later removal is a document miss.
              checkMiss(reader, first, 7, true);
              checkMiss(reader, other, 6, false);
              checkMiss(reader, other, 2, false);
              checkValue(reader, other, 1, 8);

              checkMiss(reader, first, 3, true);
              reader.clearValues();
              assertFalse(reader.deletionConfirmed());
              checkMiss(reader, second, 5, true);
              assertThrows(IllegalArgumentException.class, () -> reader.tryRead(second, 8));
              assertFalse(reader.deletionConfirmed());
              checkMiss(reader, first, 7, true);
              assertThrows(IllegalArgumentException.class, () -> reader.tryRead(-1, 7));
              assertFalse(reader.deletionConfirmed());
            }
          }
        }
      }
    }
  }

  private static void removeAndCommit(final JsonNodeTrx writer, final long key) {
    assertTrue(writer.moveTo(key));
    writer.remove();
    writer.commit();
  }

  private static long insertAndCommit(final JsonNodeTrx writer, final long object, final int value) {
    assertTrue(writer.moveTo(object));
    writer.insertObjectRecordAsFirstChild("price", new NumberValue(value));
    assertTrue(writer.moveTo(object));
    assertTrue(writer.moveToFirstChild());
    final long key = writer.getNodeKey();
    writer.commit();
    return key;
  }

  private static void checkSearch(final CoveringLongHistory reader, final long[] newestFirst, final int revision,
      final long expectedStop, final Long expectedPrice) {
    for (final long key : newestFirst) {
      final boolean found = reader.tryRead(key, revision);
      if (found || reader.deletionConfirmed()) {
        assertEquals(expectedStop, key, "Stopping ID at revision " + revision);
        assertEquals(expectedPrice == null, reader.deletionConfirmed());
        assertEquals(expectedPrice != null, found);
        if (found) {
          assertEquals(expectedPrice.longValue(), reader.value());
        } else {
          assertThrows(IllegalStateException.class, reader::value);
        }
        return;
      }
    }
    throw new AssertionError("No price or confirmed deletion at revision " + revision);
  }

  private static void checkMiss(final CoveringLongHistory reader, final long key, final int revision,
      final boolean deleted) {
    assertFalse(reader.tryRead(key, revision));
    assertEquals(deleted, reader.deletionConfirmed(), "Key " + key + " at revision " + revision);
  }

  private static void checkValue(final CoveringLongHistory reader, final long key, final int revision,
      final long expected) {
    assertTrue(reader.tryRead(key, revision));
    assertFalse(reader.deletionConfirmed());
    assertEquals(expected, reader.value());
  }
}
