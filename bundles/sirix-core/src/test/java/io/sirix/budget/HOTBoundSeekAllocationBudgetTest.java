/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.io.StorageType;
import io.sirix.page.PageReference;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Random;
import java.util.TreeSet;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

/**
 * A bound seek whose answer lies next to the routed leaf must cost one answer object, like a bound
 * the routed leaf decides alone.
 *
 * <p>
 * A search key that sorts below every entry of its routed leaf is placed by looking at the subtree
 * before the routed child (docs/HOT_INDEX_SPECIFICATION.md §4.3.1). When every key of that subtree
 * sorts below the search key too, the answer is the first entry after it — the routed child again.
 * Stepping there through the range cursor's {@code advanceToNextLeaf} would schedule that cursor's
 * sibling read-ahead window <i>beyond</i> the routed child on a seek that is about to return: one
 * advisory batch per call, which on the file-channel backend builds a {@code long[]} of the
 * window's not-yet-resident siblings. The seek positions instead, as the trie did before the §4.3.1
 * repair; only a scan that really walks on hints its siblings.
 * </p>
 *
 * <p>
 * Fixture: the deep stream of {@code HOTTrieReaderStraddlingLeafBoundTest} — 1,500 two-byte keys of
 * seed 1,000,003 with 2,040-byte values, which the writer packs into a trie with a node level above
 * its leaves — committed and read back after a cold reopen on {@code FILE_CHANNEL}, the backend
 * whose advisory read-ahead this guards. {@code 0x6800} and {@code 0x5500} are probes of that trie
 * whose bound is the routed leaf's first entry, reached over a preceding subtree that is spent. The
 * control probe is the first two-byte key its routed leaf places strictly inside itself, so it
 * never leaves that leaf. Both arms return one {@code LowerBoundResult} and read nothing but
 * resident pages, so their allocation is equal; the control's own figure must be positive, or the
 * instrument is measuring nothing.
 * </p>
 *
 * <p>
 * Measured (Linux, file-channel advisory read-ahead available): 24 bytes per call in every arm —
 * one answer object. With the step taken through {@code advanceToNextLeaf}, each gap probe read 160
 * bytes per call, the answer plus the 136-byte {@code long[15]} of the window's hint, while the
 * control stayed at 24. The window is pure advice: the pages it names are never read by the seek,
 * so they stay unswizzled and the batch is rebuilt on every call. On a backend that cannot advise
 * the kernel (every platform but Linux) the trie advertises no span batch and both arms read the
 * same figure either way.
 * </p>
 */
@Isolated
@DisplayName("A HOT bound seek over the preceding subtree allocates no more than one the routed leaf decides")
final class HOTBoundSeekAllocationBudgetTest {

  private static final HexFormat HEX = HexFormat.of();

  /**
   * The deep stream of {@code HOTTrieReaderStraddlingLeafBoundTest}: a node level over the leaves.
   */
  private static final long SEED = 1_000_003L;
  private static final int KEYS = 1500;
  private static final int VALUE_BYTES = 2040;

  /** Probes whose bound is the routed leaf's first entry, over a preceding subtree that is spent. */
  private static final String[] GAP_PROBES = {"6800", "5500"};

  /** Calls per measured window, and windows per arm; the quietest window of each arm is compared. */
  private static final int CALLS = 4096;
  private static final int WINDOWS = 5;

  /** Keeps the answer escaping, so no window can be scalar-replaced into reading zero. */
  @SuppressWarnings("unused")
  private static volatile Object sink;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  @DisplayName("a bound answered next to the routed leaf allocates what one answered inside it does")
  void aBoundOverThePrecedingSubtreeSchedulesNoSiblingWindow() {
    final var platformBean = ManagementFactory.getThreadMXBean();
    assumeTrue(platformBean instanceof ThreadMXBean);
    final ThreadMXBean bean = (ThreadMXBean) platformBean;
    assumeTrue(bean.isThreadAllocatedMemorySupported());
    if (!bean.isThreadAllocatedMemoryEnabled()) {
      bean.setThreadAllocatedMemoryEnabled(true);
    }
    final long thread = Thread.currentThread().threadId();

    final Path path = directory.resolve("database");
    final TreeSet<byte[]> reference = build(path);
    Databases.clearGlobalCaches();

    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("aggregates");
        StorageEngineReader storage = session.beginStorageEngineReader(1);
        HOTTrieReader trie = new HOTTrieReader(storage)) {
      final PageReference root =
          storage.getTemporalAggregateIndexPage(storage.getActualRevisionRootPage()).getIndexReference(0);

      final byte[] inside = probeInsideItsRoutedLeaf(trie, root);
      assertNotNull(inside, "the fixture must hold a probe the routed leaf places strictly inside itself");
      assertArrayEquals(reference.ceiling(inside), boundKey(trie.lowerBound(root, inside)),
          "control: lowerBound(" + HEX.formatHex(inside) + ") must answer the reference's ceiling");

      final byte[][] probes = new byte[GAP_PROBES.length + 1][];
      probes[0] = inside;
      for (int probe = 0; probe < GAP_PROBES.length; probe++) {
        final byte[] search = HEX.parseHex(GAP_PROBES[probe]);
        probes[probe + 1] = search;
        assertGapOverThePrecedingSubtree(trie, root, reference, search, GAP_PROBES[probe]);
      }

      final long[] bytes = quietestWindows(trie, root, probes, bean, thread);
      final long insideBytes = bytes[0];
      assertTrue(insideBytes > 0,
          "the instrument must count the answer object of " + CALLS + " seeks, but it read " + insideBytes + " bytes");
      for (int probe = 0; probe < GAP_PROBES.length; probe++) {
        System.out.println("[hot-bound] lowerBound(" + GAP_PROBES[probe] + ") over the preceding subtree: "
            + bytes[probe + 1] / (double) CALLS + " allocated bytes per call; control lowerBound("
            + HEX.formatHex(inside) + ") inside the routed leaf: " + insideBytes / (double) CALLS + " bytes per call");
        assertEquals(insideBytes, bytes[probe + 1],
            GAP_PROBES[probe] + ": a bound reached over the preceding subtree must allocate what one decided inside "
                + "the routed leaf does (bytes over " + CALLS + " calls); a sibling read-ahead window scheduled by "
                + "the seek is this regression");
      }
    }
  }

  /**
   * The probe sorts below its whole routed leaf, over stored keys, and answers that leaf's first
   * entry.
   */
  private static void assertGapOverThePrecedingSubtree(final HOTTrieReader trie, final PageReference root,
      final TreeSet<byte[]> reference, final byte[] search, final String probe) {
    final HOTLeafPage routed = trie.navigateToLeaf(root, search);
    final int found = routed.findEntry(search);
    assertTrue(found < 0, probe + ": the probe must be absent, or no end position is decided");
    assertEquals(0, -(found + 1), probe + ": the probe must sort below every entry of its routed leaf");
    assertNotNull(reference.lower(search),
        probe + ": keys must be stored before the probe, or no preceding subtree is examined");
    final byte[] bound = boundKey(trie.lowerBound(root, search));
    assertArrayEquals(reference.ceiling(search), bound, probe + ": lowerBound must answer the reference's ceiling");
    assertArrayEquals(routed.getKey(0), bound, probe + ": the bound must be the routed leaf's first entry");
  }

  /**
   * Per probe, the quietest of {@link #WINDOWS} measured windows: the one no compilation landed in.
   * The arms are measured round by round, because the first measured window of the first arm carries
   * the compilation of the seek they share.
   */
  private static long[] quietestWindows(final HOTTrieReader trie, final PageReference root, final byte[][] probes,
      final ThreadMXBean bean, final long thread) {
    final long[] quietest = new long[probes.length];
    Arrays.fill(quietest, Long.MAX_VALUE);
    for (final byte[] probe : probes) {
      seek(trie, root, probe, CALLS); // resolve, swizzle and memoize what the seeks reuse
    }
    for (int window = 0; window < WINDOWS; window++) {
      for (int probe = 0; probe < probes.length; probe++) {
        final long before = bean.getThreadAllocatedBytes(thread);
        seek(trie, root, probes[probe], CALLS);
        quietest[probe] = Math.min(quietest[probe], bean.getThreadAllocatedBytes(thread) - before);
      }
    }
    return quietest;
  }

  private static void seek(final HOTTrieReader trie, final PageReference root, final byte[] search, final int calls) {
    for (int call = 0; call < calls; call++) {
      sink = trie.lowerBound(root, search);
    }
  }

  /** The first two-byte probe whose insertion point lies strictly inside the leaf it routes to. */
  private static byte @Nullable [] probeInsideItsRoutedLeaf(final HOTTrieReader trie, final PageReference root) {
    for (int probe = 0; probe < 1 << 16; probe++) {
      final byte[] search = {(byte) (probe >>> 8), (byte) probe};
      final HOTLeafPage leaf = trie.navigateToLeaf(root, search);
      final int found = leaf.findEntry(search);
      if (found < 0) {
        final int insertionPoint = -(found + 1);
        if (insertionPoint > 0 && insertionPoint < leaf.getEntryCount()) {
          return search;
        }
      }
    }
    return null;
  }

  /** The committed fixture, and the sorted key set that answers every bound independently. */
  private static TreeSet<byte[]> build(final Path path) {
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    final TreeSet<byte[]> reference = new TreeSet<>(Arrays::compareUnsigned);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(
          ResourceConfiguration.newBuilder("aggregates").storageType(StorageType.FILE_CHANNEL).build()));
      try (JsonResourceSession session = database.beginResourceSession("aggregates");
          JsonNodeTrx transaction = session.beginNodeTrx()) {
        try (TemporalAggregateStorage storage = new TemporalAggregateStorage(transaction.getStorageEngineWriter(), 0)) {
          final byte[] value = new byte[VALUE_BYTES];
          final Random random = new Random(SEED);
          for (int key = 0; key < KEYS; key++) {
            final byte[] bytes = {(byte) (random.nextInt(4) == 0
                ? random.nextInt(256)
                : 0x40 + random.nextInt(32)), (byte) random.nextInt(256)};
            storage.put(bytes, value);
            reference.add(bytes);
          }
        }
        transaction.commit();
      }
    }
    return reference;
  }

  private static byte @Nullable [] boundKey(final HOTTrieReader.LowerBoundResult bound) {
    return bound.leaf == null
        ? null
        : bound.leaf.getKey(bound.indexInLeaf);
  }
}
