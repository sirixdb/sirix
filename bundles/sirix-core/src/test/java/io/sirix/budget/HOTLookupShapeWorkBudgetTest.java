/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.hot.HOTIndexReader;
import io.sirix.index.hot.HOTIndexWriter;
import io.sirix.index.hot.HOTKeySerializer;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A point lookup pays one routing step per indirect level on its path, so its counted steps measure
 * path depth — the figure a lost outer spine inflates (FMT-306, issue
 * <a href="https://github.com/sirixdb/sirix/issues/1457">1457</a>).
 *
 * <p>
 * Fixture: 4,096 sixteen-byte keys inserted into one CAS index, committed, then read after a cold
 * reopen. Ascending is the control for descending: both orders pack the identical eight full
 * leaves, so a route that costs more for one order than the other is this defect and not the data.
 * Measured: one routing step per lookup under FULL and DIFFERENTIAL alike.
 *
 * <p>
 * Mutation evidence: publishing the dirty spine unfolded, by returning early from
 * {@code HOTCommitNormalizer.normalize}, leaves the descending index at three levels. Both arms
 * then read 3 routing steps against this bound of 1, while the ascending control still reads 1 —
 * which is also the asymmetry the defect produced before the repair.
 *
 * <p>
 * Leaf resolutions are deliberately not bounded here: a point lookup in a single-revision resource
 * reconstructs no fragment, so {@code hot.leafLoads} stays at zero in both arms, and a bound on an
 * instrument that reads zero either way would guard nothing. These are counted routing steps, not
 * elapsed time or physical reads.
 */
@Isolated
final class HOTLookupShapeWorkBudgetTest {
  private static final HOTKeySerializer<Long> SERIALIZER = new HOTKeySerializer<>() {
    @Override
    public int serialize(final Long value, final byte[] destination, final int offset) {
      for (int i = 0; i < 8; i++) {
        destination[offset + i] = 0;
        destination[offset + 8 + i] = (byte) (value >>> (56 - i * 8));
      }
      return 16;
    }

    @Override
    public int maxSerializedLength(final Long value) {
      return 16;
    }

    @Override
    public Long deserialize(final byte[] bytes, final int offset, final int length) {
      long value = 0;
      for (int i = 8; i < 16; i++) {
        value = (value << 8) | (bytes[offset + i] & 0xFFL);
      }
      return value;
    }
  };

  private static final int KEYS = 4096;
  private static final long NODE_KEY = 7L;
  private static final WorkCounter ROUTING_STEPS = EngineWorkCounters.HOT_INDIRECT_ROUTING_STEPS;
  private static final WorkCapture CAPTURE = WorkCapture.of(ROUTING_STEPS);
  private static final WorkCounter CHECKED_WORD_LOADS = EngineWorkCounters.HOT_CHECKED_WORD_LOADS;
  private static final WorkCounter SUFFIX_PROBES = EngineWorkCounters.HOT_SUFFIX_PROBE_READS;
  private static final WorkCapture WORD_CAPTURE = WorkCapture.of(CHECKED_WORD_LOADS, SUFFIX_PROBES);
  private static final WorkCounter COMPARISON_READS = EngineWorkCounters.HOT_PACKED_COMPARISON_READS;
  private static final WorkCapture COMPARISON_CAPTURE = WorkCapture.of(COMPARISON_READS, SUFFIX_PROBES);

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = {"FULL", "DIFFERENTIAL"})
  void aPointLookupRoutesThroughOneLevelWhateverTheInsertionOrder(final VersioningType versioning) throws Exception {
    assertTrue(VersioningType.hotMergeDiagEnabled(),
        "the HOT work counters must be collecting, or every bound below reads zero");
    for (final boolean descending : new boolean[] {false, true}) {
      final String order = descending
          ? "descending"
          : "ascending";
      final Path path = directory.resolve(versioning.name() + "-" + order);
      assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
        assertTrue(database.createResource(
            ResourceConfiguration.newBuilder("index").versioningApproach(versioning).storeDiffs(false).build()));
        try (JsonResourceSession session = database.beginResourceSession("index");
            JsonNodeTrx transaction = session.beginNodeTrx()) {
          final HOTIndexWriter<Long> writer =
              HOTIndexWriter.create(transaction.getStorageEngineWriter(), SERIALIZER, IndexType.CAS, 0);
          for (final long key : keys(descending)) {
            writer.indexNodeKey(key, NODE_KEY);
          }
          transaction.commit();
        }
      }
      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          JsonResourceSession session = database.beginResourceSession("index");
          JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
        final StorageEngineReader reader = transaction.getStorageEngineReader();
        final HOTIndexReader<Long> index = HOTIndexReader.create(reader, SERIALIZER, IndexType.CAS, 0);
        // One warm lookup first: the capture must price a route, not the index root's first resolution
        // or the reader's first-key memoization.
        assertNotNull(index.get(0L, SearchMode.EQUAL), order + ": the index must answer its first key");
        for (final long key : new long[] {1L, KEYS / 2L, KEYS - 1L}) {
          final WorkCapture.Captured<NodeReferences> lookup = CAPTURE.call(() -> index.get(key, SearchMode.EQUAL));
          assertNotNull(lookup.result(), order + ": key " + key + " must be found");
          assertArrayEquals(new long[] {NODE_KEY}, lookup.result().toSortedArray(),
              order + ": key " + key + " must answer its own posting");
          lookup.work()
                .assertExactly(ROUTING_STEPS, 1,
                    order + ": a committed trie over eight full leaves routes a key through exactly one indirect "
                        + "level; a lost outer spine or an unnormalized commit adds one step per excess level");
        }
      }
      Databases.clearGlobalCaches();
    }
  }

  /**
   * A stored leaf is searched in the memory it was decompressed into (FMT-236), and a word of its
   * sections is one load there. The control is the count of suffix probes of the same lookups: the
   * search did read the leaf.
   *
   * <p>
   * Mutation evidence: without the bound of the image that {@code HOTLeafBody.readSections} sets,
   * every word of such a leaf went through the load that checks each byte, 13 of them for the first
   * of these lookups, and a point read of a text took 2.5 % more instructions.
   */
  @Test
  @Verifies("FMT-236")
  void aLookupInAStoredLeafLoadsItsWordsWithoutACheckOfEachByte() throws Exception {
    assertTrue(VersioningType.hotMergeDiagEnabled(),
        "the HOT work counters must be collecting, or every bound below reads zero");
    final Path path = directory.resolve("word-loads");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder("index").storeDiffs(false).build()));
      try (JsonResourceSession session = database.beginResourceSession("index");
          JsonNodeTrx transaction = session.beginNodeTrx()) {
        final HOTIndexWriter<Long> writer =
            HOTIndexWriter.create(transaction.getStorageEngineWriter(), SERIALIZER, IndexType.CAS, 0);
        for (final long key : keys(false)) {
          writer.indexNodeKey(key, NODE_KEY);
        }
        transaction.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("index");
        JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      final HOTIndexReader<Long> index =
          HOTIndexReader.create(transaction.getStorageEngineReader(), SERIALIZER, IndexType.CAS, 0);
      // Keys in the front part of their leaves: nothing a lookup reads for them lies in the last
      // seven bytes of the leaf, the only place where a word cannot be one load.
      for (final long key : new long[] {1L, 100L, KEYS / 2L + 3L}) {
        final WorkCapture.Captured<NodeReferences> lookup = WORD_CAPTURE.call(() -> index.get(key, SearchMode.EQUAL));
        assertNotNull(lookup.result(), "key " + key + " must be found");
        assertTrue(lookup.work().of(SUFFIX_PROBES) > 0, "key " + key + ": the lookup must search a stored leaf");
        lookup.work()
              .assertExactly(CHECKED_WORD_LOADS, 0,
                  "key " + key + ": a leaf that is read where it was decompressed loads its words directly; a "
                      + "count above zero means the leaf lost the bound of its memory");
      }
    }
  }

  /**
   * A point lookup seeks the first chunk of its key. Where the seek ends on that chunk itself, the
   * search has compared the whole key, and the walk takes the entry as it is: it compares only the
   * entry behind it, which ends the walk (FMT-236: a read of a stored leaf probes no more than
   * before). The control is the count of suffix probes: the search did read the leaf.
   *
   * <p>
   * Mutation evidence: a walk that compares the found entry again reads two words outside the search
   * for each of these lookups instead of one, and a point read of a number takes 1.5 % more
   * instructions.
   */
  @Test
  @Verifies("FMT-236")
  void aLookupThatFindsItsKeyDoesNotCompareThatKeyAgain() throws Exception {
    assertTrue(VersioningType.hotMergeDiagEnabled(),
        "the HOT work counters must be collecting, or every bound below reads zero");
    final Path path = directory.resolve("found-key");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder("index").storeDiffs(false).build()));
      try (JsonResourceSession session = database.beginResourceSession("index");
          JsonNodeTrx transaction = session.beginNodeTrx()) {
        final HOTIndexWriter<Long> writer =
            HOTIndexWriter.create(transaction.getStorageEngineWriter(), SERIALIZER, IndexType.CAS, 0);
        for (final long key : keys(false)) {
          writer.indexNodeKey(key, NODE_KEY);
        }
        transaction.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("index");
        JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      final HOTIndexReader<Long> index =
          HOTIndexReader.create(transaction.getStorageEngineReader(), SERIALIZER, IndexType.CAS, 0);
      // Keys inside their leaves, so that the entry behind each is in the same leaf.
      for (final long key : new long[] {1L, 100L, KEYS / 2L + 3L}) {
        final WorkCapture.Captured<NodeReferences> lookup =
            COMPARISON_CAPTURE.call(() -> index.get(key, SearchMode.EQUAL));
        assertNotNull(lookup.result(), "key " + key + " must be found");
        assertArrayEquals(new long[] {NODE_KEY}, lookup.result().toSortedArray(),
            "key " + key + " must answer its own posting");
        assertTrue(lookup.work().of(SUFFIX_PROBES) > 0, "key " + key + ": the lookup must search a stored leaf");
        lookup.work()
              .assertExactly(COMPARISON_READS, 1,
                  "key " + key + ": the walk compares the entry behind the found one and nothing else; a higher "
                      + "count means it compared the found entry with the sought key again");
      }
    }
  }

  private static List<Long> keys(final boolean descending) {
    final List<Long> keys = new ArrayList<>(KEYS);
    for (long key = 0; key < KEYS; key++) {
      keys.add(key);
    }
    if (descending) {
      Collections.reverse(keys);
    }
    return keys;
  }
}
