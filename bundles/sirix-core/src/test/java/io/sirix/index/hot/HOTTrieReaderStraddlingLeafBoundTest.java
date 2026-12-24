package io.sirix.index.hot;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.hot.reader.HOTRangeCursor;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.page.PageReference;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * LB1, LB2, LB5 and LB7 of docs/HOT_INDEX_SPECIFICATION.md §4.3.1 on tries the incremental writer
 * builds from ordinary puts, where a leaf can hold keys on both sides of the bit at which a search
 * key differs from its routed leaf (§4.3.2). The reference is the sorted key set. Probed are every
 * two-byte search key, every one-byte prefix (the shape of the family-tag bounds of the opaque
 * stores) and every stored key continued by one byte.
 *
 * <p>
 * The default lane holds the pinned 36-put regression and a four-stream sweep of 539,200 probes.
 * The full forty-stream sweep that found the bug is an order of magnitude more work, so it carries
 * {@code @Tag("stress")} for what it is and {@code @Tag("heavy")}, the tag the advisory
 * cross-platform CI lanes exclude ({@code bundles/sirix-core/build.gradle}).
 * </p>
 */
final class HOTTrieReaderStraddlingLeafBoundTest {
  private static final HexFormat HEX = HexFormat.of();

  /**
   * The smallest stream a seeded search found: 36 puts. The writer builds one node over four leaves;
   * the third holds 0x6139 and 0x76c4, the fourth 0x787f. The absent key 0x6800 is routed to the leaf
   * of 0x787f and sorts below it; the bound 0x76c4 lies in the previous leaf, whose first key 0x6139
   * differs from 0x787f at the same bit as the search key does.
   */
  private static final String STREAM = "6139 76c4 5407 57e8 50f0 51d1 5541 544c 5e8f 5de1 5c15 5c3c 5110 57dd 59a0 "
      + "5c81 55fd 54c7 5d4e 5464 5e4f 5b7d 5fed 5ac4 50e0 58a6 575c 51fe 50d9 5bf2 5f7a 5bef 53b8 5629 53a1 787f";

  @Test
  void boundInsideALeafThatStraddlesTheMismatchBit(@TempDir final Path directory) {
    final List<byte[]> keys = new ArrayList<>();
    for (final String key : STREAM.split(" ")) {
      keys.add(HEX.parseHex(key));
    }
    final long[] counts = new long[3];
    build(directory.resolve("stream"), keys, 2040, counts, true);
  }

  /**
   * Four streams: two shallow tries and two with more than one level of nodes, so a bound has to be
   * found inside a sibling node as well as inside a sibling leaf.
   */
  @Test
  void putStreamsMatchTheSortedReference(@TempDir final Path directory) {
    final long[] counts = new long[3];
    int streams = 0;
    for (final int valueBytes : new int[] {600, 100}) {
      final Random random = new Random(31L + valueBytes);
      build(directory.resolve("stream-" + valueBytes), randomKeys(random, 200), valueBytes, counts, false);
      streams++;
    }
    for (int seed = 1; seed <= 2; seed++) {
      final Random random = new Random(1_000_003L * seed);
      build(directory.resolve("deep-" + seed), randomKeys(random, 1500), 2040, counts, false);
      streams++;
    }
    assertSweepReachedItsGeometry(streams, counts);
  }

  /** The sweep the bug was found with: 36 streams over three value sizes plus four deeper ones. */
  @Tag("stress")
  @Tag("heavy")
  @Test
  void everyPutStreamMatchesTheSortedReference(@TempDir final Path directory) {
    final long[] counts = new long[3];
    int streams = 0;
    for (final int valueBytes : new int[] {2040, 600, 100}) {
      for (int seed = 1; seed <= 12; seed++) {
        final Random random = new Random(seed * 31L + valueBytes);
        final int count = 60 + random.nextInt(valueBytes == 100
            ? 3000
            : 400);
        build(directory.resolve("stream-" + valueBytes + "-" + seed), randomKeys(random, count), valueBytes, counts,
            false);
        streams++;
      }
    }
    // More than 32 leaves: the trie gets a second level, so a bound can lie inside a sibling node.
    for (int seed = 1; seed <= 4; seed++) {
      final Random random = new Random(1_000_003L * seed);
      build(directory.resolve("deep-" + seed), randomKeys(random, 1500 + random.nextInt(2500)), 2040, counts, false);
      streams++;
    }
    assertSweepReachedItsGeometry(streams, counts);
  }

  /**
   * Two-byte keys that cluster in {@code 0x40..0x5f} in their first byte, so the writer splits leaves
   * on the lower bits and a leaf comes to hold keys on both sides of a more significant bit.
   */
  private static List<byte[]> randomKeys(final Random random, final int count) {
    final List<byte[]> keys = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      keys.add(new byte[] {(byte) (random.nextInt(4) == 0
          ? random.nextInt(256)
          : 0x40 + random.nextInt(32)), (byte) random.nextInt(256)});
    }
    return keys;
  }

  private static void assertSweepReachedItsGeometry(final int streams, final long[] counts) {
    System.out.println("STRADDLE-BOUND streams=" + streams + " probes=" + counts[0] + " endPositionProbes=" + counts[1]
        + " maxNodesOnPath=" + counts[2]);
    assertTrue(counts[1] > 0, "the streams must probe keys that sort outside the routed leaf");
    assertTrue(counts[2] > 1, "the deep streams must build a trie with more than one level of nodes");
  }

  private static void build(final Path path, final List<byte[]> keys, final int valueBytes, final long[] counts,
      final boolean pinned) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final TreeSet<byte[]> reference = new TreeSet<>(Arrays::compareUnsigned);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").build());
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        try (JsonNodeTrx trx = session.beginNodeTrx()) {
          try (TemporalAggregateStorage storage = new TemporalAggregateStorage(trx.getStorageEngineWriter(), 0)) {
            final byte[] value = new byte[valueBytes];
            for (final byte[] key : keys) {
              storage.put(key, value);
              reference.add(key);
            }
          }
          check(trx.getStorageEngineWriter(), reference, counts, pinned, "uncommitted");
          trx.commit();
        }
        try (StorageEngineReader reader = session.beginStorageEngineReader(1)) {
          check(reader, reference, counts, pinned, "committed");
        }
      }
    }
  }

  private static void check(final StorageEngineReader storage, final TreeSet<byte[]> reference, final long[] counts,
      final boolean pinned, final String view) {
    final PageReference root =
        storage.getTemporalAggregateIndexPage(storage.getActualRevisionRootPage()).getIndexReference(0);
    try (HOTTrieReader trie = new HOTTrieReader(storage)) {
      if (pinned) {
        assertEquals("76c4", hex(key(trie.lowerBound(root, HEX.parseHex("6800")))), view + ": lowerBound(6800)");
        final List<String> range = new ArrayList<>();
        try (HOTRangeCursor cursor = trie.range(root, HEX.parseHex("6800"), HEX.parseHex("7700"))) {
          while (cursor.hasNext()) {
            range.add(HEX.formatHex(cursor.next().keyBytes()));
          }
        }
        assertEquals(List.of("76c4"), range, view + ": range [6800, 7700]");
      }
      for (int probe = 0; probe < 1 << 16; probe++) {
        final byte[] search = {(byte) (probe >>> 8), (byte) probe};
        counts[0]++;
        if (!reference.contains(search)) {
          final var routed = trie.navigateToLeaf(root, search);
          final int insertion = -(routed.findEntry(search) + 1);
          if (insertion == 0 || insertion == routed.getEntryCount()) {
            counts[1]++;
          }
          counts[2] = Math.max(counts[2], trie.getPathDepth());
        }
        assertBounds(trie, root, reference, search, view);
      }
      for (int prefix = 0; prefix < 1 << 8; prefix++) {
        counts[0]++;
        assertBounds(trie, root, reference, new byte[] {(byte) prefix}, view);
      }
      for (final byte[] stored : reference) {
        counts[0] += 2;
        assertBounds(trie, root, reference, new byte[] {stored[0], stored[1], 0x00}, view);
        assertBounds(trie, root, reference, new byte[] {stored[0], stored[1], (byte) 0x80}, view);
      }
      // LB5: the seek leaves the path stack where advanceToNextLeaf() continues in key order.
      final Random random = new Random(reference.size());
      for (int i = 0; i < 400; i++) {
        final byte[] from = {(byte) random.nextInt(256), (byte) random.nextInt(256)};
        final List<String> expected = new ArrayList<>();
        for (final byte[] key : reference.tailSet(from, true)) {
          expected.add(HEX.formatHex(key));
        }
        final List<String> actual = new ArrayList<>();
        try (HOTRangeCursor cursor = trie.range(root, from, null)) {
          while (cursor.hasNext()) {
            actual.add(HEX.formatHex(cursor.next().keyBytes()));
          }
        }
        assertEquals(expected, actual, view + ": range from " + HEX.formatHex(from));
      }
    }
  }

  private static void assertBounds(final HOTTrieReader trie, final PageReference root, final TreeSet<byte[]> reference,
      final byte[] search, final String view) {
    assertArrayEquals(reference.ceiling(search), key(trie.lowerBound(root, search)),
        () -> view + ": lowerBound(" + HEX.formatHex(search) + ")");
    assertArrayEquals(reference.higher(search), key(trie.upperBound(root, search)),
        () -> view + ": upperBound(" + HEX.formatHex(search) + ")");
  }

  private static byte @Nullable [] key(final HOTTrieReader.LowerBoundResult bound) {
    return bound.leaf == null
        ? null
        : bound.leaf.getKey(bound.indexInLeaf);
  }

  private static String hex(final byte @Nullable [] key) {
    return key == null
        ? "exhausted"
        : HEX.formatHex(key);
  }
}
