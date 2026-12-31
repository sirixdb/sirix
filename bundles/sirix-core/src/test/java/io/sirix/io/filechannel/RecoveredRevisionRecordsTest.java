/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.filechannel;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseConfiguration.DatabasePaths;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.ResourceConfiguration.ResourcePaths;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageChannels;
import io.sirix.io.StorageType;
import io.sirix.io.Superblock;
import io.sirix.io.Writer;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.BitSet;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * What a recovery makes of the revision records that the tail log of a beacon still holds (TXN-705
 * clause 5): each stands in the revisions file again, and the device has it.
 */
@Isolated("decorates the writer channels of the process")
@Timeout(120)
final class RecoveredRevisionRecordsTest {

  /** Few enough for the tail log to hold every record, the one of revision 0 included. */
  private static final int NEWEST = 4;

  @TempDir
  Path directory;

  private Path store;

  private Path data;

  private Path revisions;

  /** What damage does to the records in the revisions file. */
  private enum Damage {
    ERASED {
      @Override
      void apply(final Path revisions) throws IOException {
        change(revisions, bytes -> Arrays.fill(bytes, start(0), start(NEWEST + 1), (byte) 0));
      }
    },
    ONE_BIT_EACH {
      @Override
      void apply(final Path revisions) throws IOException {
        change(revisions, bytes -> {
          for (int revision = 0; revision <= NEWEST; revision++) {
            bytes[start(revision) + Long.BYTES] ^= 1;
          }
        });
      }
    },
    CUT_INSIDE_A_RECORD {
      @Override
      void apply(final Path revisions) throws IOException {
        try (final FileChannel channel = FileChannel.open(revisions, StandardOpenOption.WRITE)) {
          channel.truncate(start(1) + 3L);
        }
      }
    };

    abstract void apply(Path revisions) throws IOException;
  }

  @BeforeEach
  void setUp() throws IOException {
    assumeTrue(IOStorage.lazyRevisionRecordsEnabled(), "without the lazy profile there is no tail log");
    store = directory.toRealPath().resolve("db");
    setUpPaths();
  }

  @AfterEach
  void tearDown() {
    StorageChannels.decorateWriterChannels(null);
    Databases.clearGlobalCaches();
  }

  /** Either slot may hold the only copy: a crash between the two beacon writes leaves that. */
  @ParameterizedTest
  @CsvSource({"ERASED, 0", "ERASED, 1", "ONE_BIT_EACH, 0", "ONE_BIT_EACH, 1", "CUT_INSIDE_A_RECORD, 0",
      "CUT_INSIDE_A_RECORD, 1"})
  @Verifies("TXN-705")
  void damagedRecordsComeBackFromWhicheverSlotHasThem(final Damage damage, final int slotWithoutThem)
      throws IOException {
    final byte[] written = createAndReadRecords();
    // Opening the storage reads the records and heals them, so they are damaged behind it.
    recoverAfter(() -> {
      damage.apply(revisions);
      change(data, bytes -> {
        final int ring = (int) IOStorage.PRIMARY_BEACON_OFFSET + slotWithoutThem * IOStorage.BEACON_SLOT_BYTES
            + IOStorage.REVISION_RECORD_TAIL_LOG_SLOT_OFFSET;
        Arrays.fill(bytes, ring, ring + IOStorage.REVISION_RECORD_TAIL_LOG_BYTES, (byte) 0);
      });
    });

    assertArrayEquals(written, records());
  }

  /** A compaction that pruned a revision left a tombstone; the tail log must not undo it. */
  @Test
  @Verifies("TXN-705")
  void aPrunedRevisionStaysPrunedHoweverTheFileIsRead() throws IOException {
    final byte[] expected = createAndReadRecords();
    final int pruned = start(2) - start(0);
    IOStorage.writePrunedRevisionRecord(ByteBuffer.wrap(expected, pruned, IOStorage.REVISIONS_FILE_RECORD_SIZE),
        ByteBuffer.wrap(expected).order(ByteOrder.LITTLE_ENDIAN).getLong(pruned + Long.BYTES));
    readRecordsInSteps(5);

    recoverAfter(() -> change(revisions, bytes -> System.arraycopy(expected, 0, bytes, start(0), expected.length)));

    assertArrayEquals(expected, records());
  }

  /** A read that makes no progress must not hold the recovery. */
  @Test
  @Verifies("TXN-705")
  void aRecordThatCannotBeReadComesFromTheTailLog() throws IOException {
    final byte[] written = createAndReadRecords();
    readRecordsInSteps(0);

    recoverAfter(() -> {
    });

    assertArrayEquals(written, records());
  }

  /** The commit of the next revision restores what the file lost while the resource was open. */
  @ParameterizedTest
  @EnumSource(Damage.class)
  void theNextCommitRestoresDamagedRecords(final Damage damage) throws IOException {
    final byte[] written = createAndReadRecords();

    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      damage.apply(revisions);
      commit(session, 9);
    }

    assertArrayEquals(written, records());
  }

  /**
   * The header is covered by the same force as the first records, so it is in doubt with them: a later
   * force covers only what the recovery wrote again.
   */
  @Test
  @Verifies("TXN-705")
  void aForceFollowsTheHeaderAndEveryRecordWrittenAgain() throws IOException {
    create();
    Databases.clearGlobalCaches();
    final BitSet written = new BitSet();
    final BitSet forced = new BitSet();
    noteWritesAndForces(written, forced);

    recoverAfter(() -> {
      written.clear();
      forced.clear();
    });

    assertEquals(Superblock.BYTES, Math.min(Superblock.BYTES, forced.nextClearBit(0)), "the header");
    assertTrue(forced.nextClearBit(start(0)) >= start(NEWEST + 1), "the records");
  }

  /**
   * Whichever force of the revisions file fails while a resource is young, the writer that follows
   * leaves no page of that file, the one with its header included, on which the device is behind.
   */
  @Test
  @Verifies("TXN-705")
  void theDeviceHasEveryPageOfTheFileAfterARecovery() throws IOException {
    int failures = 0;
    try (final ForceFaults faults = ForceFaults.install(directory.toRealPath())) {
      boolean fired = true;
      for (int barrier = 1; fired; barrier++) {
        store = directory.toRealPath().resolve("db" + barrier);
        setUpPaths();
        faults.arm(barrier, Loss.KEPT);
        try {
          create();
        } catch (final RuntimeException | AssertionError reported) {
          assertTrue(faults.fired(), () -> "not injected: " + reported);
        }
        fired = faults.fired();
        if (!fired || !("force " + IOStorage.REVISIONS_FILENAME).equals(faults.failedBarrier())
            || !Files.exists(revisions)) {
          continue;
        }
        failures++;
        faults.arm(0, Loss.KEPT);
        Databases.clearGlobalCaches();
        try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
            final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE);
            final NodeTrx writer = session.beginNodeTrx()) {
          final int newest = session.getMostRecentRevisionNumber();
          for (long page = 0; page * ForceFaults.PAGE_BYTES < start(newest + 1); page++) {
            assertFalse(faults.isInDoubt(revisions, page), "barrier " + barrier + ", page " + page);
          }
          writer.rollback();
        }
      }
    }
    assertTrue(failures > 0, "no force of the revisions file failed");
  }

  /** A resource without a commit has a frontier as well: revision 0. */
  @ParameterizedTest
  @CsvSource({"0, 0", "0, 1", "4, 0", "4, 1"})
  @Verifies("TXN-604")
  void aLostBeaconIsWrittenAgainFromTheOther(final int newest, final int lost) throws IOException {
    if (newest == 0) {
      Databases.createJsonDatabase(new DatabaseConfiguration(store));
      try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON)) {
        database.createResource(
            ResourceConfiguration.newBuilder(FaultedStore.RESOURCE).storageType(StorageType.FILE_CHANNEL).build());
        database.beginResourceSession(FaultedStore.RESOURCE).close();
      }
    } else {
      create();
    }
    Databases.clearGlobalCaches();
    final byte[] written = Files.readAllBytes(data);
    final int slot = (int) IOStorage.PRIMARY_BEACON_OFFSET + lost * IOStorage.BEACON_SLOT_BYTES;
    change(data, bytes -> Arrays.fill(bytes, slot, slot + IOStorage.BEACON_SLOT_BYTES, (byte) 0));

    onAWriter(Writer::mirrorFrontierBeacon);

    assertArrayEquals(written, Files.readAllBytes(data));
  }

  private void setUpPaths() {
    final Path files = resource().resolve(ResourcePaths.DATA.getPath());
    data = files.resolve(IOStorage.FILENAME);
    revisions = files.resolve(IOStorage.REVISIONS_FILENAME);
  }

  private Path resource() {
    return store.resolve(DatabasePaths.DATA.getFile()).resolve(FaultedStore.RESOURCE);
  }

  private void create() {
    FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      while (session.getMostRecentRevisionNumber() < NEWEST) {
        commit(session, session.getMostRecentRevisionNumber());
      }
    }
  }

  private static void commit(final ResourceSession<?, ?> session, final int value) {
    try (final NodeTrx writer = session.beginNodeTrx()) {
      FaultedStore.insert(writer, value);
      writer.commit();
    }
  }

  private byte[] createAndReadRecords() throws IOException {
    create();
    Databases.clearGlobalCaches();
    return records();
  }

  private void recoverAfter(final Executable damage) {
    onAWriter(writer -> {
      assertDoesNotThrow(damage);
      writer.recoverTo(NEWEST);
    });
  }

  private void onAWriter(final Consumer<Writer> action) {
    final ResourceConfiguration configuration = ResourceConfiguration.deserialize(resource());
    final IOStorage storage = StorageType.FILE_CHANNEL.getInstance(configuration);
    try (final Writer writer = storage.createWriter()) {
      action.accept(writer);
    } finally {
      storage.close();
    }
  }

  /** Which bytes of the revisions file were written, and which of them before a force. */
  private void noteWritesAndForces(final BitSet written, final BitSet forced) {
    StorageChannels.decorateWriterChannels((file, channel, _) -> {
      if (!file.equals(revisions)) {
        return channel;
      }
      final FileChannel noting = mock(FileChannel.class, delegatesTo(channel));
      try {
        doAnswer(call -> {
          final long position = call.getArgument(1);
          final int count = channel.write(call.getArgument(0), position);
          written.set((int) position, (int) position + count);
          return count;
        }).when(noting).write(any(ByteBuffer.class), anyLong());
        doAnswer(call -> {
          channel.force(call.getArgument(0));
          forced.or(written);
          return null;
        }).when(noting).force(anyBoolean());
      } catch (final IOException e) {
        throw new AssertionError(e);
      }
      return noting;
    });
  }

  /** Reads of the records return at most {@code step} bytes each. */
  private void readRecordsInSteps(final int step) {
    StorageChannels.decorateWriterChannels((file, channel, _) -> {
      if (!file.equals(revisions)) {
        return channel;
      }
      final FileChannel slow = mock(FileChannel.class, delegatesTo(channel));
      try {
        doAnswer(call -> {
          final ByteBuffer target = call.getArgument(0);
          final long position = call.getArgument(1);
          if (position < start(0) || target.remaining() > IOStorage.REVISIONS_FILE_RECORD_SIZE) {
            return channel.read(target, position);
          }
          final int limit = target.limit();
          target.limit(Math.min(limit, target.position() + step));
          final int read = channel.read(target, position);
          target.limit(limit);
          return read;
        }).when(slow).read(any(ByteBuffer.class), anyLong());
      } catch (final IOException e) {
        throw new AssertionError(e);
      }
      return slow;
    });
  }

  private byte[] records() throws IOException {
    return Arrays.copyOfRange(Files.readAllBytes(revisions), start(0), start(NEWEST + 1));
  }

  private static int start(final int revision) {
    return (int) IOStorage.revisionsFileOffset(revision);
  }

  private static void change(final Path file, final Consumer<byte[]> change) throws IOException {
    final byte[] bytes = Files.readAllBytes(file);
    change.accept(bytes);
    try (final FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
      channel.write(ByteBuffer.wrap(bytes));
    }
    assertEquals(bytes.length, Files.size(file));
  }
}
