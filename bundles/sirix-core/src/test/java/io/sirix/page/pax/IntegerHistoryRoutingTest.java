package io.sirix.page.pax;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class IntegerHistoryRoutingTest {
  private static final int FIELD_COUNT = 1030;
  private static final long CACHE_BYTES = 64 * 1024;
  private static final IndexType HISTORY = IndexType.RECORD_TO_REVISIONS;

  @Test
  void preparedKeysRetainTheirOwnPricesAcrossPagesAndEdits(@TempDir final Path directory) {
    checkRouting(directory.resolve("verified"), true);
  }

  @Test
  void disablingVerificationRequiresNormalLookup(@TempDir final Path directory) {
    checkRouting(directory.resolve("unverified"), false);
  }

  private static void checkRouting(final Path path, final boolean verify) {
    final long[] keys = createPrices(path, verify);
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession("items");
        final var pin = session.beginStorageEngineReader(4)) {
      final long first = keys[0];
      final long second = keys[1];
      final long high = keys[1024];
      final long last = keys[FIELD_COUNT - 1];
      assertNotEquals(pin.pageKey(first, HISTORY), pin.pageKey(high, HISTORY));
      assertEquals(pin.pageKey(high, HISTORY), pin.pageKey(last, HISTORY));

      final var reader = new CoveringLongHistory(pin, CACHE_BYTES);
      reader.prepare(last, last, high, second, first, first);
      // The first and high fields are 1024 positions apart. Their edit histories differ.
      checkPrices(reader, high, verify, 1024, Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE);
      checkPrices(reader, first, verify, 0, 0, -31, -31);
      checkPrices(reader, last, verify, 1029, 1029, Long.MAX_VALUE, 0);
      checkPrices(reader, second, verify, 1, 1, 1, 1);
      checkPrices(reader, high, verify, 1024, Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE);
    }
  }

  private static void checkPrices(final CoveringLongHistory reader, final long key, final boolean verify,
      final long... expected) {
    reader.clearValues();
    assertEquals(0, reader.historyBytes());
    final long readsBefore = reader.fragmentReads();
    for (int revision = expected.length; revision >= 1; revision--) {
      final String context = "key " + key + ", revision " + revision;
      assertTrue(reader.tryRead(key, revision), context);
      assertEquals(expected[revision - 1], reader.value(), context);
    }
    if (verify) {
      assertTrue(reader.fragmentReads() > readsBefore, "Expected a direct fragment read for key " + key);
    } else {
      assertEquals(0, reader.fragmentReads());
    }
  }

  @Test
  void reloadingPreparedKeyChecksTheSelectedPageAgain(@TempDir final Path directory) throws IOException {
    final Path path = directory.resolve("corrupt");
    final long last = createPrices(path, true)[FIELD_COUNT - 1];
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession("items");
        final var pin = session.beginStorageEngineReader(4)) {
      final var reader = new CoveringLongHistory(pin, CACHE_BYTES);
      reader.prepare(last);
      assertTrue(reader.tryRead(last, 4));
      assertEquals(0L, reader.value());
      assertTrue(reader.fragmentReads() > 0);
      reader.clearValues();

      // The final commit edited this key, so its selected fragment is the current leaf.
      final long offset = pin.getLeafPageReference(pin.pageKey(last, HISTORY), 0, HISTORY).getKey();
      assertTrue(offset >= 0);
      final Path data = session.getResourceConfig().resourcePath.resolve("data/sirix.data");
      try (final var file = new RandomAccessFile(data.toFile(), "rw")) {
        final long position = offset + Integer.BYTES + 32;
        file.seek(position);
        final int original = file.readUnsignedByte();
        file.seek(position);
        file.writeByte(original ^ 1);
        try {
          assertThrows(SirixCorruptionException.class, () -> reader.tryRead(last, 4));
          assertThrows(IllegalStateException.class, reader::value);
        } finally {
          file.seek(position);
          file.writeByte(original);
        }
      }
    }
  }

  private static long[] createPrices(final Path path, final boolean verify) {
    final var json = new StringBuilder("{");
    for (int i = 0; i < FIELD_COUNT; i++) {
      if (i > 0) {
        json.append(',');
      }
      json.append("\"price").append(i).append("\":").append(i);
    }
    json.append('}');

    final long[] keys = new long[FIELD_COUNT];
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("items")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                   .verifyChecksumsOnRead(verify)
                                                   .storeNodeHistory(true)
                                                   .storeIntegerHistory(true)
                                                   .build());
      try (final var session = database.beginResourceSession("items"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        keys[0] = writer.getNodeKey();
        for (int i = 1; i < keys.length; i++) {
          assertTrue(writer.moveToRightSibling());
          keys[i] = writer.getNodeKey();
        }
        writer.commit();

        assertTrue(writer.moveTo(keys[1024]));
        writer.setNumberValue(Long.MIN_VALUE);
        writer.commit();

        assertTrue(writer.moveTo(keys[0]));
        writer.setNumberValue(-31);
        assertTrue(writer.moveTo(keys[FIELD_COUNT - 1]));
        writer.setNumberValue(Long.MAX_VALUE);
        writer.commit();

        assertTrue(writer.moveTo(keys[FIELD_COUNT - 1]));
        writer.setNumberValue(0);
        writer.commit();
      }
    }
    return keys;
  }
}
