package io.sirix.index.changelog;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.io.StorageType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Slots of the change-log tree: flag blocks (FMT-228) and slab chunks (FMT-227). */
@Verifies("FMT-227")
@Verifies("FMT-228")
final class ChangeLogStorageTest {
  @Test
  void wideProvenanceIsChunkedAndVersioned(@TempDir final Path directory) {
    final Path path = directory.resolve("wide-log");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").storageType(StorageType.FILE_CHANNEL).build());
      try (JsonResourceSession session = database.beginResourceSession("data");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertObjectAsFirstChild();
        final byte[] kinds = new byte[4096];
        Arrays.fill(kinds, ChangeLogSlab.LONG);
        final ChangeLogSlab.Row row = new ChangeLogSlab.Row(true, kinds.length);
        row.flags[0] = ChangeLogSlab.PRESENT | ChangeLogSlab.NON_INTEGRAL;
        row.flags[4095] = ChangeLogSlab.PRESENT | ChangeLogSlab.UNREPRESENTABLE;
        try (ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
          log.initialize(1, kinds);
          log.provenance(1, row);
          assertEquals(4097, Objects.requireNonNull(log.provenance(1)).length);
        }
        writer.commit();
        try (ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
          assertEquals(ChangeLogSlab.NON_INTEGRAL, Objects.requireNonNull(log.provenance(1))[1]);
          assertEquals(ChangeLogSlab.UNREPRESENTABLE, Objects.requireNonNull(log.provenance(1))[4096]);
          log.provenance(1, null);
          assertNull(log.provenance(1));
        }
        writer.commit();
        writer.revertTo(1);
        try (ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
          assertEquals(ChangeLogSlab.NON_INTEGRAL, Objects.requireNonNull(log.provenance(1))[1]);
          assertEquals(ChangeLogSlab.UNREPRESENTABLE, Objects.requireNonNull(log.provenance(1))[4096]);
        }
        writer.rollback();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 4, 5})
  void narrowEmptySlabsSurviveCommitAndReopen(final int columns, @TempDir final Path directory) {
    final Path path = directory.resolve("empty-log");
    final byte[] kinds = new byte[columns];
    Arrays.fill(kinds, ChangeLogSlab.LONG);
    final ChangeLogSlab slab = new ChangeLogSlab(0, 1, 0, kinds, List.of());
    assertEquals(10 + (3 * columns + 7) / 8, slab.encode().length);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").storageType(StorageType.FILE_CHANNEL).build());
      try (JsonResourceSession session = database.beginResourceSession("data");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        try (ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
          log.initialize(1, kinds);
          log.write(slab);
        }
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("data");
        StorageEngineReader reader = session.beginStorageEngineReader(1)) {
      final ChangeLogSlab decoded = ChangeLogStorage.read(reader, 0, 1);
      assertEquals(0, decoded.projection());
      assertEquals(1, decoded.revision());
      assertEquals(0, decoded.baseRevision());
      assertArrayEquals(kinds, decoded.kinds());
      assertEquals(0, decoded.entries().size());
      assertArrayEquals(slab.encode(), decoded.encode());
    }
  }

  @Test
  void oneMaintenanceWritesEachTouchedBlockOnce(@TempDir final Path directory) {
    inStorage(directory, 3, (writer, log) -> {
      // 900 records in blocks 0, 1 and 5, handed over in an order that keeps changing the block.
      for (int i = 0; i < 300; i++) {
        for (final long block : new long[] {5, 0, 1}) {
          log.provenance(block << 10 | i * 3L, flags(3, ChangeLogSlab.UNREPRESENTABLE));
        }
      }
      final long before = log.slotsWritten();
      assertEquals(ChangeLogSlab.UNREPRESENTABLE, Objects.requireNonNull(log.provenance(5L << 10 | 9))[3],
          "a change is visible before it is written");
      log.close();
      assertEquals(3 + 1, log.slotsWritten() - before, "three blocks and the header");
      try (ChangeLogStorage next = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        for (int i = 0; i < 300; i++) {
          next.provenance(i * 3L, flags(3, ChangeLogSlab.UNREPRESENTABLE));
        }
        next.close();
        assertEquals(0, next.slotsWritten(), "equal flags write nothing");
      }
    });
  }

  @Test
  void aChangeListLongerThanTheBufferKeepsEveryRecord(@TempDir final Path directory) {
    inStorage(directory, 2, (writer, log) -> {
      final int records = 3 * 4096 + 5;
      for (long record = 0; record < records; record++) {
        log.provenance(record, flags(2, record % 3 == 0
            ? ChangeLogSlab.NON_INTEGRAL
            : ChangeLogSlab.NON_DOUBLE));
      }
      log.close();
      // Ordered records fill whole blocks: 12 full ones, one of five records, and the header.
      assertEquals(1 + 12 + 1 + 1, log.slotsWritten());
      try (ChangeLogStorage next = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        for (long record = 0; record < records; record++) {
          assertEquals(record % 3 == 0
              ? ChangeLogSlab.NON_INTEGRAL
              : ChangeLogSlab.NON_DOUBLE, Objects.requireNonNull(next.provenance(record))[2]);
        }
        assertNull(next.provenance(records));
        next.clearProvenance();
        for (long record = 0; record < records; record += 100) {
          assertNull(next.provenance(record));
        }
      }
    });
  }

  /** FMT-228: one slot for flags inside part 0, at most one more per 2,048 columns otherwise. */
  @ParameterizedTest
  @ValueSource(ints = {1, 8, 2000, 4096, 12_000})
  void aLookupReadsNoMoreSlotsThanTheRowForm(final int columns, @TempDir final Path directory) {
    inStorage(directory, columns, (writer, log) -> {
      for (long record = 0; record < 40; record++) {
        final ChangeLogSlab.Row row = flags(columns, ChangeLogSlab.UNREPRESENTABLE);
        row.flags[(int) record % columns] |= ChangeLogSlab.NON_DOUBLE;
        log.provenance(record * 20, row);
      }
      log.close();
      try (ChangeLogStorage next = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        for (final long record : new long[] {0, 1, 400, 780, 1023, 1024}) {
          final long before = next.slotsRead();
          final byte[] found = next.provenance(record);
          final long read = next.slotsRead() - before;
          if (record % 20 == 0) {
            assertEquals(columns + 1, Objects.requireNonNull(found).length);
            assertTrue(read <= 1 + (columns + 2047) / 2048, read + " slots");
          } else {
            assertNull(found);
            assertEquals(1, read);
          }
          if (columns < 10) {
            assertEquals(1, read);
          }
        }
      }
    });
  }

  @Test
  void aWideRecordChangesOnlyItsOwnRows(@TempDir final Path directory) {
    final int columns = 6000;
    inStorage(directory, columns, (writer, log) -> {
      for (int record = 0; record < 50; record++) {
        final ChangeLogSlab.Row row = flags(columns, (byte) 0);
        row.flags[record] = ChangeLogSlab.UNREPRESENTABLE;
        log.provenance(record, row);
      }
      log.close();
      final ChangeLogStorage next = new ChangeLogStorage(writer.getStorageEngineWriter(), 0);
      next.provenance(7, flags(columns, ChangeLogSlab.NON_DOUBLE));
      next.close();
      assertTrue(next.slotsWritten() <= 1 + 2 * 2, next.slotsWritten() + " slots");
      final ChangeLogStorage last = new ChangeLogStorage(writer.getStorageEngineWriter(), 0);
      for (int record = 0; record < 50; record += 2) {
        last.provenance(record, null);
      }
      last.close();
      try (ChangeLogStorage reader = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        for (int record = 0; record < 50; record++) {
          final byte[] found = reader.provenance(record);
          if (record % 2 == 0) {
            assertNull(found);
          } else {
            assertEquals(record == 7
                ? ChangeLogSlab.NON_DOUBLE
                : ChangeLogSlab.UNREPRESENTABLE, Objects.requireNonNull(found)[record + 1]);
          }
        }
      }
    });
  }

  @Test
  void damagedFlagSlotsAreRefusedByReadersAndWriters(@TempDir final Path directory) {
    inStorage(directory, 2, (writer, log) -> {
      log.provenance(3, flags(2, ChangeLogSlab.UNREPRESENTABLE));
      log.close();
      try (ChangeLogStorage damaged = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        final byte[] key = HexFormat.of().parseHex("01" + "00000000000000" + "0000");
        damaged.put(key, new byte[] {1, 1, 6, 0, 0, 1, 0, 0});
        assertThrows(IllegalStateException.class, () -> damaged.provenance(3));
        damaged.put(key, new byte[] {1, 1, 6, 0, 0, 0, 0});
        final long before = damaged.slotsWritten();
        damaged.provenance(4, flags(2, ChangeLogSlab.UNREPRESENTABLE));
        assertThrows(IllegalStateException.class, damaged::close);
        assertEquals(before, damaged.slotsWritten(), "a refused block is not written");
      }
    });
  }

  /** The chunk directory of a slab must describe exactly the stored chunks. */
  @Test
  void damagedSlabDirectoriesAreRefused(@TempDir final Path directory) {
    inStorage(directory, 1, (writer, log) -> {
      final byte[] kinds = {ChangeLogSlab.LONG};
      final ChangeLogSlab slab = new ChangeLogSlab(0, 1, 0, kinds, List.of());
      log.write(slab);
      final int length = slab.encode().length;
      ChangeLogTestData.assertSameContent(slab, ChangeLogStorage.read(writer.getStorageEngineWriter(), 0, 1));
      for (final int[] wrong : new int[][] {{length - 1, 1}, {length + 1, 1}, {length, 0}, {length, 2}, {2049, 1},
          {-1, 0}, {0, 0}}) {
        log.put(ChangeLogStorage.slabKey(1, -1),
            ByteBuffer.allocate(24).putInt(wrong[0]).putInt(wrong[1]).putLong(1).putLong(2).array());
        assertThrows(IllegalStateException.class, () -> ChangeLogStorage.read(writer.getStorageEngineWriter(), 0, 1),
            Arrays.toString(wrong));
      }
    });
  }

  @Test
  void aLogOfAnotherFormatIsRefused(@TempDir final Path directory) {
    inStorage(directory, 1, (writer, log) -> {
      for (final int format : new int[] {4, 6}) {
        log.put(new byte[] {0}, ByteBuffer.allocate(20).putInt(format).putInt(1).putInt(1).putLong(0).array());
        assertThrows(IllegalStateException.class, () -> new ChangeLogStorage(writer.getStorageEngineWriter(), 0));
      }
    });
  }

  @Test
  void rowsOfAnotherSchemaAreRefused(@TempDir final Path directory) {
    inStorage(directory, 2, (writer, log) -> {
      assertThrows(IllegalArgumentException.class, () -> log.provenance(1, flags(3, ChangeLogSlab.NON_DOUBLE)));
      assertNull(log.provenance(1));
    });
  }

  private static ChangeLogSlab.Row flags(final int columns, final byte flag) {
    final ChangeLogSlab.Row row = new ChangeLogSlab.Row(true, columns);
    Arrays.fill(row.flags, (byte) (ChangeLogSlab.PRESENT | flag));
    return row;
  }

  private static void inStorage(final Path directory, final int columns,
      final BiConsumer<JsonNodeTrx, ChangeLogStorage> action) {
    final Path path = directory.resolve("log");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").storageType(StorageType.FILE_CHANNEL).build());
      try (JsonResourceSession session = database.beginResourceSession("data");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertObjectAsFirstChild();
        final byte[] kinds = new byte[columns];
        Arrays.fill(kinds, ChangeLogSlab.LONG);
        final ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0);
        log.initialize(1, kinds);
        action.accept(writer, log);
        writer.rollback();
      }
    }
  }
}
