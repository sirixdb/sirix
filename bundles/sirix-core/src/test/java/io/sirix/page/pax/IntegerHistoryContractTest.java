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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class IntegerHistoryContractTest {
  private static final long CACHE_BYTES = 64 * 1024;

  @Test
  void committedPricesSurviveDeletionAndReopenInAnyReadOrder(@TempDir final Path directory) {
    final Path path = directory.resolve("database");
    // Entry i is the complete set of prices after commit i + 1, derived solely from the edits.
    final List<Map<Long, Long>> snapshots = new ArrayList<>();
    final long original;
    final long sibling;
    final long replacement;

    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder("items").storeNodeHistory(true).storeIntegerHistory(true).build());
      try (final var session = database.beginResourceSession("items"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"price\":0},{\"price\":-9}]"),
            JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        final long firstObject = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        original = writer.getNodeKey();
        assertTrue(writer.moveTo(firstObject));
        assertTrue(writer.moveToRightSibling());
        final long secondObject = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        sibling = writer.getNodeKey();
        writer.commit();
        snapshots.add(Map.of(original, 0L, sibling, -9L));

        assertTrue(writer.moveTo(original));
        writer.setNumberValue(42);
        writer.setNumberValue(Long.MIN_VALUE);
        writer.commit();
        snapshots.add(Map.of(original, Long.MIN_VALUE, sibling, -9L));

        try (final var oldPin = session.beginStorageEngineReader(2)) {
          final var oldReader = new CoveringLongHistory(oldPin, CACHE_BYTES);
          oldReader.prepare(sibling, original);
          checkSnapshots(oldReader, snapshots, 2, false, original, sibling);

          assertTrue(writer.moveTo(original));
          writer.setNumberValue(123);
          assertTrue(writer.moveTo(secondObject));
          writer.remove();
          writer.rollback();
          writer.commit();
          snapshots.add(snapshots.getLast());

          assertTrue(writer.moveTo(secondObject));
          writer.remove();
          assertTrue(writer.moveTo(original));
          writer.setNumberValue(Long.MAX_VALUE);
          writer.commit();
          snapshots.add(Map.of(original, Long.MAX_VALUE));

          assertTrue(writer.moveTo(original));
          writer.remove();
          writer.commit();
          snapshots.add(Map.of());

          assertTrue(writer.moveTo(firstObject));
          writer.insertObjectRecordAsFirstChild("price", new NumberValue(7));
          assertTrue(writer.moveTo(firstObject));
          assertTrue(writer.moveToFirstChild());
          replacement = writer.getNodeKey();
          assertNotEquals(original, replacement);
          assertNotEquals(sibling, replacement);
          writer.commit();
          snapshots.add(Map.of(replacement, 7L));

          checkSnapshots(oldReader, snapshots, 2, true, sibling, original, replacement);
          assertThrows(IllegalArgumentException.class, () -> oldReader.tryRead(original, 3));
          oldReader.clearValues();
          checkSnapshots(oldReader, snapshots, 2, false, original, sibling);
        }
      }
    }

    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession("items")) {
      for (int revision = snapshots.size(); revision >= 1; revision--) {
        try (final var pin = session.beginStorageEngineReader(revision)) {
          for (final long budget : new long[] {0, CACHE_BYTES}) {
            for (final boolean prepare : new boolean[] {false, true}) {
              final var reader = new CoveringLongHistory(pin, budget);
              if (prepare) {
                reader.prepare(replacement, original, sibling, original);
              }
              checkSnapshots(reader, snapshots, revision, false, original, sibling, replacement);
              reader.clearValues();
              checkSnapshots(reader, snapshots, revision, true, replacement, sibling, original, sibling);
            }
          }
        }
      }
    }
  }

  @Test
  void exactSnapshotsAcrossTheEventLimitAndANonIntegerEdit(@TempDir final Path directory) {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder("items").storeNodeHistory(true).storeIntegerHistory(true).build());
      try (final var session = database.beginResourceSession("items"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"price\":0}"), JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        final long price = writer.getNodeKey();
        writer.commit();

        // Creation and 255 distinct edits reach the limit in just two commits.
        assertTrue(writer.moveTo(price));
        for (int value = 1; value <= 255; value++) {
          writer.setNumberValue(value);
        }
        writer.commit();
        assertTrue(writer.moveTo(price));
        writer.setNumberValue(-256);
        writer.commit();
        assertTrue(writer.moveTo(price));
        writer.setNumberValue(3.25);
        writer.commit();
        assertTrue(writer.moveTo(price));
        writer.setNumberValue(8);
        writer.commit();

        // An empty map at revision 4 means there is no signed integer at that revision.
        final List<Map<Long, Long>> snapshots =
            List.of(Map.of(price, 0L), Map.of(price, 255L), Map.of(price, -256L), Map.of(), Map.of(price, 8L));
        for (int revision = 2; revision <= snapshots.size(); revision++) {
          try (final var pin = session.beginStorageEngineReader(revision)) {
            final var reader = new CoveringLongHistory(pin, CACHE_BYTES);
            reader.prepare(price);
            checkSnapshots(reader, snapshots, revision, true, price);
          }
        }
      }
    }
  }

  private static void checkSnapshots(final CoveringLongHistory reader, final List<Map<Long, Long>> snapshots,
      final int pin, final boolean reverse, final long... keys) {
    for (int i = 0; i < pin; i++) {
      final int revision = reverse
          ? pin - i
          : i + 1;
      final var prices = snapshots.get(revision - 1);
      for (final long key : keys) {
        final String context = "pin " + pin + ", revision " + revision + ", key " + key;
        if (prices.containsKey(key)) {
          assertTrue(reader.tryRead(key, revision), context);
          assertEquals(prices.get(key).longValue(), reader.value(), context);
        } else {
          assertFalse(reader.tryRead(key, revision), context);
          assertThrows(IllegalStateException.class, reader::value, context);
        }
      }
    }
  }
}
