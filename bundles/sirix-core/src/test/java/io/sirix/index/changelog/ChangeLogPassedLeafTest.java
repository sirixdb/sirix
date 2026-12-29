package io.sirix.index.changelog;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.io.StorageType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-237: the size of the leaves of the change-log tree. TXN-313: leaves that a new slot passes on
 * its way without joining them.
 */
@Verifies("FMT-237")
final class ChangeLogPassedLeafTest {
  private static final int CHUNKS = 3;
  private static final int WINDOW = 3;

  private final Random random = new Random(20);
  private final TreeMap<byte[], byte[]> model = new TreeMap<>(Arrays::compareUnsigned);
  private final List<TreeMap<byte[], byte[]>> revisions = new ArrayList<>();

  /**
   * Two leaves hold the chunks of slabs 16 and 17 and of slabs 18 and 19. The key of slab 20 is led
   * to the first and gets a leaf of its own; nothing of the first is stored.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("TXN-313")
  void aPassedLeafIsNotStored(final VersioningType versioning, @TempDir final Path directory) throws IOException {
    final Path path = create(versioning, directory);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("data");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      commit(writer, log -> {
        slab(log, 16, CHUNKS);
        slab(log, 17, CHUNKS);
        slab(log, 18, CHUNKS);
        slab(log, 19, CHUNKS);
      });
      commit(writer, log -> slab(log, 20, 1));
    }
    final Map<Integer, List<String>> stored = stored(path);
    assertEquals(4 * (CHUNKS + 1), stored.get(1).size());
    assertEquals(List.of(key(20, 0), key(20, -1)), stored.get(2).stream().sorted().toList());
    check(path);
  }

  /**
   * A replaced value counts for its leaf with what it adds: a leaf that the change fills to the last
   * byte of its limit is not split, wherever the slot lies and whatever it held, and only the
   * replaced slot is stored. One byte more splits the leaf.
   */
  @ParameterizedTest
  @MethodSource("replacedValues")
  void aReplacedValueCountsWithWhatItAdds(final VersioningType versioning, final int replaced, final int before,
      final int added, @TempDir final Path directory) throws IOException {
    final Path path = create(versioning, directory);
    // Two lengths of two bytes, and the five last bytes of the key, go with each value.
    final int length = ChangeLogStorage.LEAF_BYTES / 16 - 9;
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("data");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      commit(writer, log -> {
        for (int revision = 16; revision < 32; revision++) {
          put(log, ChangeLogStorage.slabKey(revision, 0), bytes(revision == replaced
              ? before
              : length));
        }
      });
      commit(writer, log -> put(log, ChangeLogStorage.slabKey(replaced, 0), bytes(length + added)));
    }
    final List<String> stored = stored(path).get(2);
    if (added > 0) {
      assertTrue(stored.size() > 1, "the leaf was not split: " + stored);
    } else {
      assertEquals(List.of(key(replaced, 0)), stored);
    }
    check(path);
  }

  private static List<Arguments> replacedValues() {
    final int length = ChangeLogStorage.LEAF_BYTES / 16 - 9;
    final List<Arguments> cases = new ArrayList<>();
    for (final VersioningType versioning : List.of(VersioningType.INCREMENTAL, VersioningType.DIFFERENTIAL,
        VersioningType.SLIDING_SNAPSHOT)) {
      for (final int replaced : new int[] {16, 20, 31}) {
        for (final int before : new int[] {0, 1, length / 2, length - 1, length}) {
          cases.add(Arguments.of(versioning, replaced, before, 0));
        }
        cases.add(Arguments.of(versioning, replaced, length, 1));
      }
    }
    return cases;
  }

  /**
   * The half that a new slot joins may be larger than the limit by that slot. A value that replaces
   * one of its values with one as long, or shorter, does not split it.
   */
  @ParameterizedTest
  @CsvSource({"0", "1", "2000"})
  void aLeafLargerThanItsLimitIsNotSplitForAValueNoLonger(final int less, @TempDir final Path directory)
      throws IOException {
    final Path path = create(VersioningType.INCREMENTAL, directory);
    final int length = ChangeLogStorage.CHUNK_BYTES;
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("data");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      commit(writer, log -> {
        for (int revision = 32; revision < 40; revision++) {
          put(log, ChangeLogStorage.slabKey(revision, 0), bytes(length));
        }
        // Revision 48 differs from the others in a higher bit than they do from each other.
        put(log, ChangeLogStorage.slabKey(48, 0), bytes(1));
        put(log, ChangeLogStorage.slabKey(40, 0), bytes(length));
      });
      assertTrue(largestLeaf(path) > ChangeLogStorage.LEAF_BYTES, "no leaf is larger than its limit");
      commit(writer, log -> put(log, ChangeLogStorage.slabKey(36, 0), bytes(length - less)));
    }
    assertEquals(List.of(key(36, 0)), stored(path).get(2));
    check(path);
  }

  private static int largestLeaf(final Path path) throws IOException {
    return ChangeLogCensusMain.largestLeaf(path.resolve("resources/data/data/sirix.data"));
  }

  /** A slot that was removed from a leaf stays removed while later keys pass the leaf. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aRemovedSlotOfAPassedLeafStaysRemoved(final VersioningType versioning, @TempDir final Path directory)
      throws IOException {
    final Path path = create(versioning, directory);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("data");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      commit(writer, log -> {
        for (int revision = 16; revision < 20; revision++) {
          slab(log, revision, CHUNKS);
        }
      });
      commit(writer, log -> put(log, ChangeLogStorage.slabKey(16, 3), new byte[0]));
      for (final int revision : new int[] {20, 24, 32, 64, 128}) {
        commit(writer, log -> slab(log, revision, 1));
      }
    }
    check(path);
  }

  /** Slabs in random order of size and revision, with later changes, over many windows. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyRevisionReadsBackAfterManyPassedLeaves(final VersioningType versioning, @TempDir final Path directory)
      throws IOException {
    final Path path = create(versioning, directory);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("data");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      for (int commit = 1; commit <= 40; commit++) {
        final int revision = commit;
        commit(writer, log -> {
          slab(log, revision, random.nextInt(3) == 0
              ? CHUNKS
              : 1);
          if (random.nextInt(4) == 0) {
            final byte[] key = ChangeLogStorage.slabKey(1 + random.nextInt(revision), 0);
            put(log, key, random.nextBoolean()
                ? new byte[0]
                : bytes(100));
          }
        });
      }
    }
    check(path);
  }

  /** The key of another kind of slot takes the common prefix from every slot of a leaf. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aKeyThatShortensThePrefixCountsForEverySlot(final VersioningType versioning, @TempDir final Path directory)
      throws IOException {
    final int slots = 160;
    final int suffixAndLengths = 2 + 4;
    final Path path = create(versioning, directory);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("data");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      commit(writer, log -> {
        // Chunks 0 to 159 of one revision differ in their last byte only.
        for (int chunk = 0; chunk < slots; chunk++) {
          put(log, ChangeLogStorage.slabKey(1, chunk),
              bytes((ChangeLogStorage.LEAF_BYTES - 200) / slots - suffixAndLengths));
        }
      });
      commit(writer, log -> put(log, new byte[] {9, 1}, bytes(1)));
    }
    final int largest = ChangeLogCensusMain.largestLeaf(path.resolve("resources/data/data/sirix.data"));
    assertTrue(largest <= ChangeLogStorage.LEAF_BYTES, largest + " bytes in one leaf");
    check(path);
  }

  /**
   * A commit stores again what leaves the versioning window, so no leaf may grow to a full page:
   * neither by many small slabs, nor by a large one, nor by one slot that is replaced again and
   * again.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void noLeafGrowsPastItsLimit(final VersioningType versioning, @TempDir final Path directory) throws IOException {
    final Path path = create(versioning, directory);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("data");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      for (int commit = 1; commit <= 60; commit++) {
        final int revision = commit;
        commit(writer, log -> {
          slab(log, revision, revision == 30
              ? 8
              : 1);
          for (int length = 100; length < 2_000; length += 100) {
            put(log, ChangeLogStorage.slabKey(1, 0), bytes(length));
          }
        });
      }
    }
    final int largest = ChangeLogCensusMain.largestLeaf(path.resolve("resources/data/data/sirix.data"));
    assertTrue(largest <= ChangeLogStorage.LEAF_BYTES, largest + " bytes in one leaf");
    assertTrue(largest > ChangeLogStorage.LEAF_BYTES / 2, largest + " bytes in the largest leaf");
    check(path);
  }

  /**
   * An entry that fills a leaf to the last byte of its limit stays in it, also when the bytes of
   * replaced slots have to be given up for it; one byte more splits the leaf. The limit is larger if
   * all slots are chunks of one slab.
   */
  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void aLeafIsFilledToItsLimit(final boolean oneSlab, final boolean replaced, @TempDir final Path directory)
      throws IOException {
    final int limit = oneSlab
        ? ChangeLogStorage.SLAB_LEAF_BYTES
        : ChangeLogStorage.LEAF_BYTES;
    final int part = 1_500;
    final int exact = part + limit - largestAfterFilling(directory.resolve("part"), part, oneSlab, replaced);
    assertTrue(exact > part);
    assertEquals(limit, largestAfterFilling(directory.resolve("exact"), exact, oneSlab, replaced));
    assertTrue(largestAfterFilling(directory.resolve("more"), exact + 1, oneSlab, replaced) < limit);
  }

  /** The full chunks of one slab lie in leaves of sixteen, as many as fit a page without a limit. */
  @Test
  void sixteenFullChunksOfASlabShareALeaf(@TempDir final Path directory) throws IOException {
    final Path path = create(VersioningType.SLIDING_SNAPSHOT, directory);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("data");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      commit(writer, log -> {
        for (int chunk = 0; chunk < 64; chunk++) {
          put(log, ChangeLogStorage.slabKey(1, chunk), bytes(ChangeLogStorage.CHUNK_BYTES));
        }
      });
    }
    // Two lengths of two bytes and the last byte of the key go with each chunk.
    assertEquals(16 * (ChangeLogStorage.CHUNK_BYTES + 5),
        ChangeLogCensusMain.largestLeaf(path.resolve("resources/data/data/sirix.data")));
    check(path);
  }

  /** The bytes of the largest leaf after a last slot of {@code last} bytes has come into it. */
  private int largestAfterFilling(final Path directory, final int last, final boolean oneSlab, final boolean replaced)
      throws IOException {
    // The first half of the slots gets a leaf of its own, which the last slot leaves behind.
    final int slots = oneSlab
        ? 64
        : 32;
    final int length = oneSlab
        ? 1_000
        : 960;
    final Path path = create(VersioningType.FULL, directory);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("data");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      try (ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
        for (int slot = 0; slot < slots - 1; slot++) {
          log.put(slotKey(oneSlab, slot), bytes(length));
        }
        if (replaced) {
          for (int before = 400; before >= 0; before -= 100) {
            log.put(slotKey(oneSlab, slots - 2), bytes(length - before));
          }
        }
        log.put(slotKey(oneSlab, slots - 1), bytes(last));
      }
      writer.commit();
    }
    return ChangeLogCensusMain.largestLeaf(path.resolve("resources/data/data/sirix.data"));
  }

  /** A chunk of one slab, or the first chunk of one of many. */
  private static byte[] slotKey(final boolean oneSlab, final int slot) {
    return oneSlab
        ? ChangeLogStorage.slabKey(1, slot)
        : ChangeLogStorage.slabKey(slot, 0);
  }

  /** The extent has the key that is farthest from the chunks of its slab, and lies in their leaf. */
  @Test
  void theExtentOfASlabCountsAsPartOfIt(@TempDir final Path directory) throws IOException {
    final int chunks = 13;
    final Path path = create(VersioningType.SLIDING_SNAPSHOT, directory);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("data");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      commit(writer, log -> {
        for (int revision = 1; revision < 4; revision++) {
          for (int chunk = -1; chunk < chunks; chunk++) {
            put(log, ChangeLogStorage.slabKey(revision, chunk), bytes(chunk < 0
                ? 24
                : ChangeLogStorage.CHUNK_BYTES));
          }
        }
      });
    }
    // Two lengths of two bytes and the four bytes of the chunk number go with each slot.
    assertEquals(chunks * (ChangeLogStorage.CHUNK_BYTES + 8) + 24 + 8,
        ChangeLogCensusMain.largestLeaf(path.resolve("resources/data/data/sirix.data")));
    check(path);
  }

  private static Map<Integer, List<String>> stored(final Path path) throws IOException {
    return ChangeLogCensusMain.keysByRevision(path.resolve("resources/data/data/sirix.data"));
  }

  private static String key(final int revision, final int chunk) {
    return HexFormat.of().formatHex(ChangeLogStorage.slabKey(revision, chunk));
  }

  private interface Change {
    void apply(ChangeLogStorage log);
  }

  private void commit(final JsonNodeTrx writer, final Change change) {
    try (ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
      change.apply(log);
    }
    writer.commit();
    revisions.add(new TreeMap<>(model));
  }

  private void slab(final ChangeLogStorage log, final int revision, final int chunks) {
    for (int chunk = 0; chunk < chunks; chunk++) {
      put(log, ChangeLogStorage.slabKey(revision, chunk), bytes(chunks == 1
          ? 150
          : 1800));
    }
    put(log, ChangeLogStorage.slabKey(revision, -1), bytes(24));
  }

  private void put(final ChangeLogStorage log, final byte[] key, final byte[] value) {
    log.put(key, value);
    model.put(key, value);
  }

  private byte[] bytes(final int length) {
    final byte[] bytes = new byte[length];
    random.nextBytes(bytes);
    return bytes;
  }

  private static Path create(final VersioningType versioning, final Path directory) {
    final Path path = directory.resolve("log");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(WINDOW)
                                                   .build());
    }
    return path;
  }

  private void check(final Path path) {
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("data")) {
      assertEquals(revisions.size(), session.getMostRecentRevisionNumber());
      for (int revision = 1; revision <= revisions.size(); revision++) {
        try (StorageEngineReader storage = session.beginStorageEngineReader(revision);
            HOTTrieReader reader = new HOTTrieReader(storage)) {
          final var root = Objects.requireNonNull(
              storage.getChangeLogIndexPage(storage.getActualRevisionRootPage()).getIndexReference(0));
          assertTrue(!revisions.get(revision - 1).isEmpty());
          for (final Map.Entry<byte[], byte[]> slot : revisions.get(revision - 1).entrySet()) {
            assertArrayEquals(slot.getValue().length == 0
                ? null
                : slot.getValue(), ChangeLogStorage.read(reader, root, slot.getKey()),
                "slot " + Arrays.toString(slot.getKey()) + " of " + revision);
          }
        }
      }
    }
  }
}
