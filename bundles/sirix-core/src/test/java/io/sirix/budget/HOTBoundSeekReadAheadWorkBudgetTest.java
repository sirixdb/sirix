/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.AbstractForwardingStorageEngineReader;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.io.StorageType;
import io.sirix.page.PageReference;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

/**
 * A bound seek that steps out of a preceding subtree it has checked must schedule no sibling
 * read-ahead window; the first advance a scan really takes must still schedule one.
 *
 * <p>
 * A search key that sorts below every entry of its routed leaf is placed by looking at the subtree
 * before the routed child (docs/HOT_INDEX_SPECIFICATION.md §4.3.1). When every key of that subtree
 * sorts below the search key too, the answer is the first entry after it — the routed child again.
 * Stepping there through the range cursor's {@code advanceToNextLeaf} would hand the storage
 * backend one advisory batch of the siblings <i>beyond</i> the routed child on a seek that is about
 * to return, for pages the seek never reads (§4.4.2). The seek positions instead, as the trie did
 * before the §4.3.1 repair; only a walk that really goes there hints what it is about to visit.
 * </p>
 *
 * <p>
 * The unit is the advisory hint itself, counted where the engine hands it over
 * ({@link StorageEngineReader#prefetchPageSpans}), so the bound is exact on every machine and on
 * every backend: {@link HintRecordingReader} both advertises the span capability the reader gates
 * on and records what is handed to it, which is the configuration the regression was measured in (a
 * Linux file channel, whose {@code posix_fadvise(WILLNEED)} route is the engine's batched hint).
 * </p>
 *
 * <p>
 * Fixture: the deep stream of {@code HOTTrieReaderStraddlingLeafBoundTest} — 1,500 two-byte keys of
 * seed 1,000,003 with 2,040-byte values, which the writer packs into a trie with a node level above
 * its leaves — committed and read back after a cold reopen on {@code FILE_CHANNEL}, so the siblings
 * beyond the routed child start out unresident and a hint for them is visible. {@code 0x6800} and
 * {@code 0x5500} are probes of that trie whose bound is the routed leaf's first entry, reached over
 * a preceding subtree that is spent; an independent {@link TreeSet} of the stored keys answers each
 * one, so a cheaper seek can never be bought with a wrong bound.
 * </p>
 *
 * <p>
 * Three bounds, each with the behaviour it rejects: a warm gap seek hands over no batch at all (one
 * batch per seek, for a window the seek never reads, is the regression); the first
 * {@code advanceToNextLeaf} from that very position hands over one (zero there would mean the scan
 * lost its read-ahead, and would make the seek's zero vacuous); and that batch never names the leaf
 * the step itself delivers (hinting the page being read now instead of the ones after it is work
 * spent on nothing).
 * </p>
 */
@Isolated
@DisplayName("A HOT bound seek over the preceding subtree schedules no sibling read-ahead window")
final class HOTBoundSeekReadAheadWorkBudgetTest {

  private static final HexFormat HEX = HexFormat.of();

  /**
   * The deep stream of {@code HOTTrieReaderStraddlingLeafBoundTest}: a node level over the leaves.
   */
  private static final long SEED = 1_000_003L;
  private static final int KEYS = 1500;
  private static final int VALUE_BYTES = 2040;

  /** Probes whose bound is the routed leaf's first entry, over a preceding subtree that is spent. */
  private static final String[] GAP_PROBES = {"6800", "5500"};

  /** Warm seeks per probe: the window is re-offered on every seek, not only on the first. */
  private static final int SEEKS = 8;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  @DisplayName("a bound answered next to the routed leaf hints nothing, and a scan step still does")
  void aBoundOverThePrecedingSubtreeSchedulesNoSiblingWindow() {
    final Path path = directory.resolve("database");
    final TreeSet<byte[]> reference = build(path);
    Databases.clearGlobalCaches();

    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("aggregates");
        StorageEngineReader storage = session.beginStorageEngineReader(1)) {
      final PageReference root =
          storage.getTemporalAggregateIndexPage(storage.getActualRevisionRootPage()).getIndexReference(0);
      final HintRecordingReader hints = new HintRecordingReader(storage);

      try (HOTTrieReader trie = new HOTTrieReader(hints)) {
        for (final String probe : GAP_PROBES) {
          final byte[] search = HEX.parseHex(probe);
          assertGapOverThePrecedingSubtree(trie, root, reference, search, probe);
          trie.lowerBound(root, search); // resolve and swizzle every page the seek really reads
          hints.reset();
          for (int seek = 0; seek < SEEKS; seek++) {
            trie.lowerBound(root, search);
          }
          assertEquals(0, hints.batches(),
              probe + ": a bound reached over the preceding subtree returns to the routed leaf, so it must hand the "
                  + "backend no read-ahead batch over " + SEEKS + " seeks; the sibling window beyond the routed child "
                  + "is the cursor's, and the seek never reads it");
        }

        // The same position, stepped to for real: the window the seek refuses is the scan's, and
        // it names what the scan will visit next, never the leaf this step already delivers.
        final HOTLeafPage routed = trie.navigateToLeaf(root, HEX.parseHex(GAP_PROBES[0]));
        hints.reset();
        final HOTLeafPage next = trie.advanceToNextLeaf();
        assertNotNull(next, "the routed leaf of " + GAP_PROBES[0] + " must have a successor, or nothing is hinted");
        assertNotSame(routed, next, "advanceToNextLeaf must leave the routed leaf");
        assertEquals(1, hints.batches(),
            "the first advance a scan really takes must hand the backend its sibling window as one batch");
        assertFalse(hints.hinted().isEmpty(), "the batch must name the siblings the scan is about to visit");
        assertTrue(hints.hinted().stream().noneMatch(hint -> hint.getPage() == next),
            "a read-ahead window names pages the walk has not read; it must start past the leaf this step delivers");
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
   * Advertises the backend's batched advisory hint and records every batch handed to it. The HOT
   * reader resolves the capability once, in its constructor, and takes the batched route for every
   * sibling window when it is positive — the Linux file-channel configuration this guards.
   */
  private static final class HintRecordingReader extends AbstractForwardingStorageEngineReader {

    private final StorageEngineReader delegate;
    private final List<PageReference> hinted = new ArrayList<>();
    private int batches;

    private HintRecordingReader(final StorageEngineReader delegate) {
      this.delegate = delegate;
    }

    @Override
    public int recordPagePrefetchBatch() {
      return 16;
    }

    @Override
    public void prefetchPageSpans(final PageReference[] references, final int count) {
      batches++;
      // The reader hands over a reused scratch array; copy the window before it is refilled.
      hinted.addAll(Arrays.asList(references).subList(0, count));
    }

    @Override
    protected StorageEngineReader delegate() {
      return delegate;
    }

    private void reset() {
      batches = 0;
      hinted.clear();
    }

    private int batches() {
      return batches;
    }

    private List<PageReference> hinted() {
      return hinted;
    }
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
