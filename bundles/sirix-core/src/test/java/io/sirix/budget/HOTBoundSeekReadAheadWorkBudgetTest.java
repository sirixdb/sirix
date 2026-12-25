/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.AbstractForwardingStorageEngineReader;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.io.StorageType;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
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
 *
 * <p>
 * The other side of the same contract — the window a seek must still schedule, because it really
 * walks on — is pinned on hand-built tries by
 * {@link #aStepOutOfASpentSubtreeHintsOnlyWhereTheProbeBelonged()} and, at the bit where the rule
 * turns over, by {@link #aProbeDifferingAtItsNodesOwnBitBelongsToThatSubtree()}.
 * </p>
 */
@Isolated
@DisplayName("A HOT bound seek schedules the cursor's sibling window only where it walks on")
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
   * The step a seek keeps, and the one it does not: a probe that belongs to the subtree it was routed
   * into and finds it spent walks on into the next subtree and carries the cursor's window; a probe
   * that only shares the ancestors' routing bits with that subtree re-positions and carries none
   * (specification §4.4.2).
   *
   * <p>
   * Hand-built so that every page is named: a root over the two most significant bits with the
   * children {@code [inner, 44, 80, c0]}, where {@code inner} splits {@code {00, 08}} on bit 4. The
   * last two children are durable and unresident, and {@code 44} is durable too with its minimum
   * already memoized, so the window the step hands over is exactly the siblings <i>past</i> the child
   * it descends into and never the page that step itself delivers. All four probes are absent, sort
   * above every entry of the leaf they route to, and are answered by an independent {@link TreeSet}
   * of the five stored keys.
   * </p>
   *
   * <ul>
   * <li>{@code 09} leaves {@code 08} at bit 7 and {@code 0800} is {@code 08} followed by a zero byte,
   * so both lie inside the span the inner node discriminates: the walk out of that spent node
   * continues into {@code 44} and hints {@code 80} and {@code c0}.</li>
   * <li>{@code 38} leaves {@code 08} at bit 2, more significant than every bit that node reads — the
   * root's bits alone sent it there, so its seek re-positions and hints nothing.</li>
   * <li>{@code 50} belongs to the subtree it was routed into as well, but that subtree is the single
   * leaf {@code 44} and the root still has children after it: nothing is climbed out of, so this seek
   * re-positions too.</li>
   * </ul>
   */
  @Test
  @DisplayName("only a step out of the spent subtree a probe belongs to carries the cursor's window")
  void aStepOutOfASpentSubtreeHintsOnlyWhereTheProbeBelonged() {
    final List<HOTLeafPage> pages = new ArrayList<>();
    try {
      final HOTLeafPage routed = leaf(pages, 2L, 0x08);
      final PageReference fortyFour = new PageReference().setKey(0x44L);
      final PageReference eighty = new PageReference().setKey(0x80L);
      final PageReference cee = new PageReference().setKey(0xC0L);
      final HOTIndirectPage rootPage = HOTIndirectPage.createSpanNode(6L, 1, 0, bitMask(0, 1), new int[] {0, 1, 2, 3},
          new PageReference[] {ref(HOTIndirectPage.createBiNode(5L, 1, 4, ref(leaf(pages, 1L, 0x00)), ref(routed), 1)),
              fortyFour, eighty, cee},
          2);
      // A warm reader that has resolved this minimum before, while the page itself is not resident.
      rootPage.cacheChildFirstKey(1, new byte[] {0x44});
      final PageReference root = ref(rootPage);
      final TreeSet<byte[]> reference = new TreeSet<>(Arrays::compareUnsigned);
      for (final int stored : new int[] {0x00, 0x08, 0x44, 0x80, 0xC0}) {
        reference.add(new byte[] {(byte) stored});
      }

      final StorageEngineReader storage = mock(StorageEngineReader.class);
      final HOTLeafPage successor = leaf(pages, 3L, 0x44);
      when(storage.loadHOTPage(fortyFour)).thenReturn(successor);
      when(storage.loadHOTPage(eighty)).thenReturn(leaf(pages, 7L, 0x80));
      when(storage.loadHOTPage(cee)).thenReturn(leaf(pages, 8L, 0xC0));
      final HintRecordingReader hints = new HintRecordingReader(storage);

      try (HOTTrieReader trie = new HOTTrieReader(hints)) {
        final List<Long> pastTheSuccessor = List.of(eighty.getKey(), cee.getKey());
        assertBoundAndWindow(trie, root, hints, reference, routed, "09", pastTheSuccessor);
        assertBoundAndWindow(trie, root, hints, reference, routed, "0800", pastTheSuccessor);
        assertBoundAndWindow(trie, root, hints, reference, routed, "38", List.of());
        assertNull(eighty.getPage(), "a hinted sibling stays unread: the window is advice, not a load");
        assertNull(cee.getPage(), "a hinted sibling stays unread: the window is advice, not a load");
        // Nothing was climbed out of here, so there is no walk to continue and no window to hand over.
        assertBoundAndWindow(trie, root, hints, reference, successor, "50", List.of());
      }
    } finally {
      close(pages);
    }
  }

  /**
   * The boundary of the same rule: a probe that leaves the routed leaf's minimum at the very bit its
   * node discriminates on belongs to that node's subtree, because that node is where its place is
   * decided.
   *
   * <p>
   * The shape is the one §4.3.2 names: a child whose routing column does not constrain the probe's
   * value at that bit, so the probe reaches a leaf whose minimum reads the other value there. Here
   * the inner node splits on bit 4 and its right child holds {@code 10}, which has a zero at that
   * bit; {@code 18} is routed to it and leaves {@code 10} at bit 4 exactly. The fixture needs only
   * ascending, disjoint child minima, which is all the bound contract (LB7) rests on.
   * </p>
   */
  @Test
  @DisplayName("a probe leaving the minimum at its node's own discriminative bit belongs to it")
  void aProbeDifferingAtItsNodesOwnBitBelongsToThatSubtree() {
    final List<HOTLeafPage> pages = new ArrayList<>();
    try {
      final HOTLeafPage routed = leaf(pages, 2L, 0x10);
      final PageReference eighty = new PageReference().setKey(0x80L);
      final PageReference cee = new PageReference().setKey(0xC0L);
      final PageReference root = ref(HOTIndirectPage.createSpanNode(6L, 1, 0, bitMask(0, 1), new int[] {0, 1, 2, 3},
          new PageReference[] {ref(HOTIndirectPage.createBiNode(5L, 1, 4, ref(leaf(pages, 1L, 0x00)), ref(routed), 1)),
              ref(leaf(pages, 3L, 0x44)), eighty, cee},
          2));
      final TreeSet<byte[]> reference = new TreeSet<>(Arrays::compareUnsigned);
      for (final int stored : new int[] {0x00, 0x10, 0x44, 0x80, 0xC0}) {
        reference.add(new byte[] {(byte) stored});
      }

      final StorageEngineReader storage = mock(StorageEngineReader.class);
      when(storage.loadHOTPage(eighty)).thenReturn(leaf(pages, 7L, 0x80));
      when(storage.loadHOTPage(cee)).thenReturn(leaf(pages, 8L, 0xC0));
      final HintRecordingReader hints = new HintRecordingReader(storage);

      try (HOTTrieReader trie = new HOTTrieReader(hints)) {
        assertBoundAndWindow(trie, root, hints, reference, routed, "18", List.of(eighty.getKey(), cee.getKey()));
      }
    } finally {
      close(pages);
    }
  }

  /**
   * Both bounds of one probe on a hand-built trie: the answer an independent {@link TreeSet} gives,
   * and the advisory window the seek hands the backend on its way there. The probe's geometry is
   * asserted first, so a fixture that stops reaching the case cannot pass silently.
   */
  private static void assertBoundAndWindow(final HOTTrieReader trie, final PageReference root,
      final HintRecordingReader hints, final TreeSet<byte[]> reference, final HOTLeafPage routed, final String probe,
      final List<Long> window) {
    final byte[] search = HEX.parseHex(probe);
    assertSame(routed, trie.navigateToLeaf(root, search), probe + ": the probe must route to the leaf of the case");
    assertEquals(-(routed.getEntryCount() + 1), routed.findEntry(search),
        probe + ": the probe must be absent and sort above every entry of that leaf");
    for (final boolean lower : new boolean[] {true, false}) {
      final String arm = probe + (lower
          ? " lower"
          : " upper");
      hints.reset();
      assertArrayEquals(lower
          ? reference.ceiling(search)
          : reference.higher(search),
          boundKey(lower
              ? trie.lowerBound(root, search)
              : trie.upperBound(root, search)),
          arm + ": the bound must be what the reference answers");
      assertEquals(window, hints.hinted().stream().map(PageReference::getKey).toList(),
          arm + ": a seek that walks out of the spent subtree the probe belongs to hands the backend the siblings "
              + "past the child it steps into, and nothing else; any other seek hands over nothing");
      assertEquals(window.isEmpty()
          ? 0
          : 1, hints.batches(), arm + ": that window is one batch, or there is none");
    }
  }

  /** A single-entry leaf of a hand-built trie. */
  private static HOTLeafPage leaf(final List<HOTLeafPage> pages, final long pageKey, final int oneByteKey) {
    final HOTLeafPage leaf = new HOTLeafPage(pageKey, 1, IndexType.CAS);
    pages.add(leaf);
    assertTrue(leaf.put(new byte[] {(byte) oneByteKey}, new byte[] {0x11}), "fixture key must fit its leaf");
    return leaf;
  }

  private static void close(final List<HOTLeafPage> pages) {
    for (final HOTLeafPage page : pages) {
      if (!page.isClosed()) {
        page.close();
      }
    }
  }

  private static PageReference ref(final Page page) {
    final PageReference reference = new PageReference();
    reference.setPage(page);
    return reference;
  }

  /** The single-mask extraction mask of a node whose discriminative bits lie in key byte 0. */
  private static long bitMask(final int... absoluteBits) {
    long mask = 0L;
    for (final int bit : absoluteBits) {
      mask |= 1L << (63 - bit);
    }
    return mask;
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
