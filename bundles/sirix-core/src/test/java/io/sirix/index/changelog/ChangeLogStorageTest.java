package io.sirix.index.changelog;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.io.StorageType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Slots of the change-log tree: flag blocks (FMT-238) and slab chunks (FMT-237). */
@Verifies("FMT-237")
@Verifies("FMT-238")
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

  /** FMT-238: one slot for flags inside part 0, at most one more per 2,048 columns otherwise. */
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
            // 40 rows of 251 bytes and more leave part 0; those of 1 and 8 columns stay.
            assertEquals(columns < 10
                ? 1
                : 1 + ChangeLogFlagBlock.rowParts(columns), read);
            assertTrue(read <= 1 + (columns + 2047) / 2048, read + " slots");
          } else {
            assertNull(found);
            assertEquals(1, read);
          }
        }
      }
    });
  }

  /**
   * FMT-238: a lookup allocates the row it returns, and nothing if the record has no flags. The rows
   * of eight columns lie in part 0, those of 64 outside. Both logs are one leaf, because the search in
   * inner nodes uses vectors, whose objects only the JIT compiler removes. The second log has more than
   * 32 slots: for a smaller leaf whose keys differ in more than eight bytes the tree tries to build its
   * routing index at every search.
   */
  @ParameterizedTest
  @CsvSource({"8,300", "64,500"})
  void aLookupAllocatesOnlyTheRowItReturns(final int columns, final int records, @TempDir final Path directory) {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    inStorage(directory, columns, (writer, log) -> {
      for (int record = 0; record < records; record++) {
        // Six columns are enough for 4^6 different rows.
        final ChangeLogSlab.Row row = flags(columns, ChangeLogSlab.UNREPRESENTABLE);
        for (int column = 0; column < 6; column++) {
          row.flags[column] |= (byte) ((record >>> 2 * column & 3) << 2);
        }
        log.provenance(record * 2L, row);
      }
      log.close();
      final byte[] expected = new byte[columns + 1];
      long found = Long.MAX_VALUE;
      long absent = Long.MAX_VALUE;
      long row = 0;
      try (ChangeLogStorage next = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        for (int round = 0; round < 20; round++) {
          final long before = threads.getCurrentThreadAllocatedBytes();
          for (int record = 0; record < records; record++) {
            Objects.requireNonNull(next.provenance(record * 2L));
          }
          final long between = threads.getCurrentThreadAllocatedBytes();
          for (int record = 0; record < records; record++) {
            assertNull(next.provenance(record * 2L + 1));
          }
          final long after = threads.getCurrentThreadAllocatedBytes();
          final byte[] copy = expected.clone();
          row = threads.getCurrentThreadAllocatedBytes() - after;
          assertEquals(columns + 1, copy.length);
          found = Math.min(found, between - before);
          absent = Math.min(absent, after - between);
        }
      }
      assertEquals(0, absent);
      assertEquals(records * row, found);
    });
  }

  /**
   * FMT-238: what one record costs does not depend on the number of flag rows in its block. Every
   * record has a row of its own here; 10 columns keep the rows of 200 records in part 0, 64 do not.
   */
  @ParameterizedTest
  @CsvSource({"10,1", "64,2"})
  void oneRecordCostsFewSlotsWhateverItsBlockHolds(final int columns, final int slotsPerLookup,
      @TempDir final Path directory) {
    inStorage(directory, columns, (writer, log) -> {
      for (int record = 0; record < 200; record++) {
        log.provenance(record * 3L, numbered(columns, record + 1));
      }
      log.close();
      final StorageEngineWriter storage = writer.getStorageEngineWriter();
      for (int record = 0; record < 200; record += 7) {
        final ChangeLogStorage same = new ChangeLogStorage(storage, 0);
        final long before = same.slotsRead();
        same.provenance(record * 3L, numbered(columns, record + 1));
        same.close();
        assertEquals(slotsPerLookup, same.slotsRead() - before, "unchanged flags cost one lookup");
        assertEquals(0, same.slotsWritten());

        final ChangeLogStorage other = new ChangeLogStorage(storage, 0);
        final long opened = other.slotsRead();
        other.provenance(record * 3L, numbered(columns, 1000 + record));
        other.close();
        assertTrue(other.slotsRead() - opened <= 4, other.slotsRead() - opened + " lookups");
        assertEquals(1, other.slotsWritten(), "the part that holds the row");

        final ChangeLogStorage gone = new ChangeLogStorage(storage, 0);
        final long begun = gone.slotsRead();
        gone.provenance(record * 3L, null);
        gone.close();
        assertTrue(gone.slotsRead() - begun <= 4, gone.slotsRead() - begun + " lookups");
        assertTrue(gone.slotsWritten() <= 3 + 1, gone.slotsWritten() + " slots with the header");
        try (ChangeLogStorage restored = new ChangeLogStorage(storage, 0)) {
          assertNull(restored.provenance(record * 3L));
          restored.provenance(record * 3L, numbered(columns, record + 1));
        }
      }
      try (ChangeLogStorage reader = new ChangeLogStorage(storage, 0)) {
        for (int record = 0; record < 200; record++) {
          final byte[] flags = Objects.requireNonNull(reader.provenance(record * 3L));
          assertEquals((record + 1 & 3) << 1, flags[1]);
          assertNull(reader.provenance(record * 3L + 1));
        }
      }
    });
  }

  /** The columns' flags are the digits of {@code number} in base 4. */
  private static ChangeLogSlab.Row numbered(final int columns, final int number) {
    final ChangeLogSlab.Row row = flags(columns, (byte) 0);
    for (int column = 0, rest = number; rest != 0; column++, rest >>>= 2) {
      row.flags[column] |= (byte) ((rest & 3) << 1);
    }
    return row;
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
      assertTrue(last.slotsWritten() >= 1 + 25 * 2, "the parts of 25 unused rows are emptied");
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

  /** The block number takes seven bytes of the key: records far apart must not share a block. */
  @Test
  void recordsOfEveryMagnitudeKeepTheirFlags(@TempDir final Path directory) {
    inStorage(directory, 3, (writer, log) -> {
      for (int bit = 10; bit < 63; bit++) {
        log.provenance(1L << bit, flags(3, bit % 2 == 0
            ? ChangeLogSlab.NON_DOUBLE
            : ChangeLogSlab.UNREPRESENTABLE));
      }
      log.provenance(Long.MAX_VALUE, flags(3, ChangeLogSlab.NON_INTEGRAL));
      log.close();
      try (ChangeLogStorage next = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        for (int bit = 10; bit < 63; bit++) {
          assertEquals(bit % 2 == 0
              ? ChangeLogSlab.NON_DOUBLE
              : ChangeLogSlab.UNREPRESENTABLE, Objects.requireNonNull(next.provenance(1L << bit))[1], "bit " + bit);
          assertNull(next.provenance((1L << bit) + 1));
        }
        assertEquals(ChangeLogSlab.NON_INTEGRAL, Objects.requireNonNull(next.provenance(Long.MAX_VALUE))[1]);
        assertNull(next.provenance(0));
      }
    });
  }

  /** FMT-238: at most 4,096 records are held, then their blocks are written. */
  @Test
  void heldRecordsAreBounded(@TempDir final Path directory) {
    inStorage(directory, 3, (writer, log) -> {
      final long before = log.slotsWritten();
      for (long record = 0; record < 4095; record++) {
        log.provenance(record, flags(3, ChangeLogSlab.NON_DOUBLE));
      }
      assertEquals(before, log.slotsWritten());
      log.provenance(4095, flags(3, ChangeLogSlab.NON_DOUBLE));
      assertEquals(4, log.slotsWritten() - before);
      log.close();
      assertEquals(4 + 1, log.slotsWritten() - before, "only the header is left to write");
    });
  }

  /** FMT-238: at most 1 MiB of flags is held; equal flags of neighbouring changes count once. */
  @Test
  void heldFlagsAreBounded(@TempDir final Path directory) {
    final int columns = 10_921; // 4,096 packed bytes of flags with the kind
    inStorage(directory, columns, (writer, log) -> {
      final long before = log.slotsWritten();
      for (int record = 0; record < 600; record++) {
        log.provenance(record, flags(columns, ChangeLogSlab.NON_DOUBLE));
      }
      assertEquals(before, log.slotsWritten(), "600 records share one array");
      // The shared array and 255 others are 1 MiB.
      for (int record = 1; record < 256; record++) {
        assertEquals(before, log.slotsWritten());
        final ChangeLogSlab.Row row = flags(columns, (byte) 0);
        row.flags[record] |= ChangeLogSlab.UNREPRESENTABLE;
        log.provenance(record, row);
      }
      assertTrue(log.slotsWritten() > before);
      log.close();
      try (ChangeLogStorage next = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        assertEquals(ChangeLogSlab.UNREPRESENTABLE, Objects.requireNonNull(next.provenance(255))[256]);
        assertEquals(ChangeLogSlab.NON_DOUBLE, Objects.requireNonNull(next.provenance(599))[256]);
      }
    });
  }

  /**
   * A log whose last exceptional record is gone answers without reading, also after it is opened
   * again.
   */
  @Test
  void aLogWithoutExceptionalRecordsReadsNoFlagSlot(@TempDir final Path directory) {
    inStorage(directory, 3, (writer, log) -> {
      for (long record = 0; record < 5000; record += 500) {
        log.provenance(record, flags(3, ChangeLogSlab.NON_DOUBLE));
      }
      log.close();
      try (ChangeLogStorage next = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        for (long record = 0; record < 5000; record += 500) {
          next.provenance(record, record % 1000 == 0
              ? null
              : flags(3, (byte) 0));
        }
      }
      try (ChangeLogStorage last = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        final long before = last.slotsRead();
        assertEquals(1, before, "opening reads the header");
        assertNull(last.provenance(500));
        assertEquals(before, last.slotsRead());
      }
    });
  }

  @Test
  void clearedFlagsIncludeTheOnesNotYetWritten(@TempDir final Path directory) {
    inStorage(directory, 3, (writer, log) -> {
      log.provenance(1, flags(3, ChangeLogSlab.NON_DOUBLE));
      log.close();
      final ChangeLogStorage next = new ChangeLogStorage(writer.getStorageEngineWriter(), 0);
      next.provenance(2, flags(3, ChangeLogSlab.NON_DOUBLE));
      next.clearProvenance();
      assertNull(next.provenance(1));
      assertNull(next.provenance(2));
      next.close();
      try (ChangeLogStorage last = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        assertNull(last.provenance(1));
        assertNull(last.provenance(2));
      }
    });
  }

  @Test
  void aCellFlagWithoutMeaningIsRefusedAtOnce(@TempDir final Path directory) {
    inStorage(directory, 3, (writer, log) -> {
      final ChangeLogSlab.Row row = flags(3, ChangeLogSlab.NON_DOUBLE);
      row.flags[1] = 16;
      assertThrows(IllegalArgumentException.class, () -> log.provenance(1, row));
      assertNull(log.provenance(1));
      log.close();
    });
  }

  /** Slabs whose length is about a whole number of chunks. */
  @Test
  void slabsAtTheChunkBoundaryReadBack(@TempDir final Path directory) {
    inStorage(directory, 1, (writer, log) -> {
      int revision = 1;
      for (final int length : new int[] {2047, 2048, 2049, 4095, 4096, 4097}) {
        final ChangeLogSlab.Row row = new ChangeLogSlab.Row(true, 1);
        row.flags[0] = ChangeLogSlab.PRESENT;
        ChangeLogSlab slab = null;
        for (int size = 2000 + length - 2047; slab == null || slab.encode().length != length; size++) {
          row.text[0] = "x".repeat(size);
          slab = new ChangeLogSlab(0, revision, 0, new byte[] {ChangeLogSlab.STRING},
              List.of(new ChangeLogSlab.Entry(1, new long[] {1}, null, row)));
        }
        log.write(slab);
        ChangeLogTestData.assertSameContent(slab,
            ChangeLogStorage.read(writer.getStorageEngineWriter(), 0, revision++));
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
        final long read = damaged.slotsRead();
        assertThrows(IllegalStateException.class, () -> damaged.provenance(3));
        assertEquals(1, damaged.slotsRead() - read, "damaged bytes are not read again");
        damaged.put(key, new byte[] {1, 1, 6, 0, 0, 0, 0});
        final long before = damaged.slotsWritten();
        damaged.provenance(4, flags(2, ChangeLogSlab.UNREPRESENTABLE));
        final long readBefore = damaged.slotsRead();
        assertThrows(IllegalStateException.class, damaged::close);
        assertEquals(2, damaged.slotsRead() - readBefore, "one lookup and one attempt to expand the block");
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
  void flagsBeforeInitializationAreRefused(@TempDir final Path directory) {
    inStorage(directory, 2, (writer, log) -> {
      try (ChangeLogStorage other = new ChangeLogStorage(writer.getStorageEngineWriter(), 1)) {
        assertFalse(other.initialized());
        assertThrows(IllegalStateException.class, () -> other.provenance(1, flags(2, ChangeLogSlab.NON_DOUBLE)));
        assertThrows(IllegalStateException.class, () -> other.provenance(1, null));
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

  /** Two blocks have a part of the same number; a lookup never takes the one of the other block. */
  @Test
  void lookupsAlternateBetweenBlocks(@TempDir final Path directory) {
    final int columns = 5000; // 1,876 bytes a row: two rows take a part each
    inStorage(directory, columns, (writer, log) -> {
      for (int block = 0; block < 2; block++) {
        log.provenance(block * 1024L, numbered(columns, 1 + block));
        log.provenance(block * 1024L + 1, numbered(columns, 3));
      }
      log.close();
      try (ChangeLogStorage next = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        for (int i = 0; i < 6; i++) {
          final byte[] flags = Objects.requireNonNull(next.provenance((i & 1) * 1024L));
          assertEquals(1 + (i & 1) << 1, flags[1]);
        }
      }
    });
  }

  /** A part outside part 0 that is missing or too short is refused after one read of it. */
  @ParameterizedTest
  @ValueSource(ints = {0, 2047})
  void damagedRowPartsAreRefusedByReadersAndWriters(final int length, @TempDir final Path directory) {
    final int columns = 6000;
    inStorage(directory, columns, (writer, log) -> {
      log.provenance(3, numbered(columns, 1));
      log.close();
      try (ChangeLogStorage damaged = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        damaged.put(HexFormat.of().parseHex("01" + "00000000000000" + "0001"), new byte[length]);
        final long before = damaged.slotsRead();
        assertThrows(IllegalStateException.class, () -> damaged.provenance(3));
        assertEquals(2, damaged.slotsRead() - before, "part 0 and the damaged part");
        damaged.provenance(3, numbered(columns, 2));
        assertThrows(IllegalStateException.class, damaged::close);
      }
    });
  }

  /** The work area of a log goes to the next one, empty; one that became large gives its lists up. */
  @Test
  void theWorkAreaIsHandedOnEmpty(@TempDir final Path directory) {
    inStorage(directory, 3, (writer, log) -> {
      final ChangeLogFlagWork work = ChangeLogFlagWork.take(3);
      work.release();
      final var changes = work.changes;
      for (int record = 0; record < ChangeLogFlagWork.KEPT_CHANGES; record++) {
        log.provenance(record, flags(3, ChangeLogSlab.NON_DOUBLE));
      }
      log.close();
      final ChangeLogFlagWork small = ChangeLogFlagWork.take(6000);
      assertSame(work, small);
      assertSame(changes, small.changes);
      assertEquals(0, small.changes.size());
      assertEquals(0, small.block.records());
      small.release();
      try (ChangeLogStorage next = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        for (int record = 0; record <= ChangeLogFlagWork.KEPT_CHANGES; record++) {
          next.provenance(record, flags(3, ChangeLogSlab.UNREPRESENTABLE));
        }
      }
      final ChangeLogFlagWork large = ChangeLogFlagWork.take(3);
      assertSame(work, large);
      assertNotSame(changes, large.changes);
      assertEquals(0, large.records.length);
      large.release();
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
