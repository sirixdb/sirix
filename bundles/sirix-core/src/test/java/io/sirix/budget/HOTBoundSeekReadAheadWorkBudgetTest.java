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
 * {@link #aStepOutOfASpentSubtreeHintsOnlyWhereTheProbeBelonged()}, at the bit where the rule turns
 * over by {@link #aProbeDifferingAtItsNodesOwnBitBelongsToThatSubtree()}, with no level popped at
 * all by {@link #aZeroPaddedProbeHintsWithNoAscentAtAll()}, and over two popped levels of which
 * only the upper one qualifies by {@link #anExhaustedLevelAboveTheDifferingBitCarriesTheWindow()},
 * and across a sibling subtree the same walk steps through and finds spent by
 * {@link #anAscentResumedAboveASpentSubtreeCarriesTheWindow()}, whose negative counterpart
 * {@link #anAscentResumedAboveASpentSubtreeHintsNothingWhereNoLevelQualifies()} crosses a spent
 * sibling the same way and hands over nothing. Every shape of that rule at once — each of the 64
 * right spines a six-bit mask describes, probed over both bounds and three logical lengths against
 * a model of §4.4.2 derived from the fixture's own bit choices — is
 * {@link #everyShapeOfASixBitRightSpineHintsWhereTheSpecificationSays()}.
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

  /** The span root's second child in every hand-built trie: the successor a stepping seek answers. */
  private static final int SUCCESSOR_KEY = 0x44;

  /** The least probe byte the span root routes into the successor leaf rather than into the spine. */
  private static final int SUCCESSOR_ROUTING_FLOOR = 0x40;

  /** One right-spine shape per six-bit mask, over the span root's own two bits. */
  private static final int SPINE_MASK_BITS = 6;
  private static final int SPINE_SHAPES = 1 << SPINE_MASK_BITS;

  /** The greatest probe byte of the family: the successor's own key. */
  private static final int LAST_PROBE_BYTE = SUCCESSOR_KEY;

  /** The model's answer for a probe that is a leaf's minimum followed only by zero bytes. */
  private static final int NO_DIFFERING_BIT = -1;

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
   * A probe equal to the routed leaf's minimum under zero padding belongs to that subtree with no
   * differing bit at all, so the step to its successor carries the cursor's window even when no level
   * is popped on the way (specification §4.4.2).
   *
   * <p>
   * The flat shape the rule turns on: a root over the two most significant bits directly above the
   * leaves {@code [00, 44, 80, c0]}, where the last two are durable and unresident and {@code 44} is
   * resident, so the window a step hands over is exactly the siblings <i>past</i> the leaf it
   * delivers. {@code 0000} is {@code 00} followed by one zero byte; the trie's phase 3 takes the
   * root's next child without ever leaving the root, which is the step the pre-§4.3.1 reader took
   * through {@code firstEntryOfNextLeaf}, window and all.
   * </p>
   *
   * <p>
   * Two probes separate the logical length from the buffer behind it: {@code 00 00 42} read as two
   * bytes is that same zero padding and hints, while the same buffer read as three bytes differs from
   * the minimum at bit 17 and hints nothing, because no level is popped to qualify that bit.
   * {@code 01} differs inside the minimum's own length, at bit 7, and hints nothing for the same
   * reason — a differing bit alone is never enough without a level that was climbed out of.
   * </p>
   */
  @Test
  @DisplayName("a probe equal to the minimum under zero padding carries the window with no ascent at all")
  void aZeroPaddedProbeHintsWithNoAscentAtAll() {
    final List<HOTLeafPage> pages = new ArrayList<>();
    try {
      final HOTLeafPage routed = leaf(pages, 1L, 0x00);
      final HOTLeafPage successor = leaf(pages, 3L, 0x44);
      final PageReference eighty = new PageReference().setKey(0x80L);
      final PageReference cee = new PageReference().setKey(0xC0L);
      final PageReference root = ref(HOTIndirectPage.createSpanNode(6L, 1, 0, bitMask(0, 1), new int[] {0, 1, 2, 3},
          new PageReference[] {ref(routed), ref(successor), eighty, cee}, 1));
      final TreeSet<byte[]> reference = storedKeys(0x00, 0x44, 0x80, 0xC0);

      final StorageEngineReader storage = mock(StorageEngineReader.class);
      final HOTLeafPage firstHinted = leaf(pages, 7L, 0x80);
      when(storage.loadHOTPage(eighty)).thenReturn(firstHinted);
      when(storage.loadHOTPage(cee)).thenReturn(leaf(pages, 8L, 0xC0));
      final HintRecordingReader hints = new HintRecordingReader(storage);
      final List<Long> pastTheSuccessor = List.of(eighty.getKey(), cee.getKey());

      assertFreshSeekWindow(hints, root, reference, routed, new byte[] {0x00, 0x00}, 2, pastTheSuccessor);
      assertFreshSeekWindow(hints, root, reference, routed, new byte[] {0x00, 0x00, 0x42}, 2, pastTheSuccessor);
      assertFreshSeekWindow(hints, root, reference, routed, new byte[] {0x00, 0x00, 0x42}, 3, List.of());
      assertFreshSeekWindow(hints, root, reference, routed, new byte[] {0x01}, 1, List.of());
      assertNull(eighty.getPage(), "a hinted sibling stays unread: the window is advice, not a load");
      assertNull(cee.getPage(), "a hinted sibling stays unread: the window is advice, not a load");
      assertNoSecondBatchOnTheStepTheWindowNames(hints, root, new byte[] {0x00, 0x00}, 2, successor, firstHinted,
          pastTheSuccessor);
    } finally {
      close(pages);
    }
  }

  /**
   * A probe whose first differing bit falls between the levels it climbs out of still belongs to the
   * upper one, so that step carries the cursor's window: <i>any</i> exhausted level discriminating at
   * or above that bit decides the probe's place inside it (specification §4.4.2).
   *
   * <p>
   * A three-level right spine: the root over the two most significant bits holds
   * {@code [bit-2 node, 44, 80, c0]}, the bit-2 node holds {@code [00, bit-4 node]} and the bit-4
   * node holds {@code [20, 28]}; the last two children of the root are durable and unresident,
   * {@code 44} is resident. {@code 38} is routed to {@code 28} and differs from it at bit 3 — less
   * significant than the bit-2 node's bit, more significant than the bit-4 node's. Both of those
   * levels are exhausted and popped; the deeper one alone would not qualify, the second one does, and
   * the pre-§4.3.1 reader hinted here. The root, whose next child the seek takes, is never popped and
   * never consulted.
   * </p>
   */
  @Test
  @DisplayName("any exhausted level discriminating at or above the differing bit carries the window")
  void anExhaustedLevelAboveTheDifferingBitCarriesTheWindow() {
    final List<HOTLeafPage> pages = new ArrayList<>();
    try {
      final HOTLeafPage routed = leaf(pages, 2L, 0x28);
      final HOTLeafPage successor = leaf(pages, 3L, 0x44);
      final PageReference eighty = new PageReference().setKey(0x80L);
      final PageReference cee = new PageReference().setKey(0xC0L);
      final HOTIndirectPage onBitFour =
          HOTIndirectPage.createBiNode(4L, 1, 4, ref(leaf(pages, 1L, 0x20)), ref(routed), 1);
      final HOTIndirectPage onBitTwo =
          HOTIndirectPage.createBiNode(5L, 1, 2, ref(leaf(pages, 9L, 0x00)), ref(onBitFour), 2);
      final PageReference root = ref(HOTIndirectPage.createSpanNode(6L, 1, 0, bitMask(0, 1), new int[] {0, 1, 2, 3},
          new PageReference[] {ref(onBitTwo), ref(successor), eighty, cee}, 3));
      final TreeSet<byte[]> reference = storedKeys(0x00, 0x20, 0x28, 0x44, 0x80, 0xC0);

      final StorageEngineReader storage = mock(StorageEngineReader.class);
      final HOTLeafPage firstHinted = leaf(pages, 7L, 0x80);
      when(storage.loadHOTPage(eighty)).thenReturn(firstHinted);
      when(storage.loadHOTPage(cee)).thenReturn(leaf(pages, 8L, 0xC0));
      final HintRecordingReader hints = new HintRecordingReader(storage);
      final List<Long> pastTheSuccessor = List.of(eighty.getKey(), cee.getKey());

      assertFreshSeekWindow(hints, root, reference, routed, new byte[] {0x38}, 1, pastTheSuccessor);
      assertNull(eighty.getPage(), "a hinted sibling stays unread: the window is advice, not a load");
      assertNull(cee.getPage(), "a hinted sibling stays unread: the window is advice, not a load");
      assertNoSecondBatchOnTheStepTheWindowNames(hints, root, new byte[] {0x38}, 1, successor, firstHinted,
          pastTheSuccessor);
    } finally {
      close(pages);
    }
  }

  /**
   * The same rule across a subtree the walk steps through and finds spent: one seek is one walk and
   * keeps one differing bit, so the ascent it resumes above that subtree hands over the window the
   * ascent it started would have (specification §4.4.2).
   *
   * <p>
   * The spine of {@link #anExhaustedLevelAboveTheDifferingBitCarriesTheWindow()}, reached one child
   * earlier: {@code 30} is routed to {@code 20}, the bit-4 node's first child, and differs from it at
   * bit 3 — the same bit {@code 38} differs from {@code 28} at. Its ascent therefore first takes that
   * node's last child {@code 28}, whose minimum is still below the probe, descends into it, finds
   * every key of it below {@code 30} and only then continues up from the same level. That detour is
   * forced: {@code 28} is itself {@code ≤ 30}, so no ascent by key order may pass it unexamined, and
   * the answer {@code 44} is what proves the walk came back out of it — a walk that stopped inside
   * would answer {@code 28}. The bit-2 level qualifies the probe exactly as it does for {@code 38},
   * so the step onto {@code 44} carries the same window; the descent through {@code 28} hints nothing
   * of its own, and the root is still never popped. The pre-§4.3.1 reader hinted here.
   * </p>
   */
  @Test
  @DisplayName("an ascent resumed above a subtree it found spent carries the same window")
  void anAscentResumedAboveASpentSubtreeCarriesTheWindow() {
    final List<HOTLeafPage> pages = new ArrayList<>();
    try {
      final HOTLeafPage routed = leaf(pages, 1L, 0x20);
      final HOTLeafPage crossed = leaf(pages, 2L, 0x28);
      final HOTLeafPage successor = leaf(pages, 3L, 0x44);
      final PageReference eighty = new PageReference().setKey(0x80L);
      final PageReference cee = new PageReference().setKey(0xC0L);
      final HOTIndirectPage onBitFour = HOTIndirectPage.createBiNode(4L, 1, 4, ref(routed), ref(crossed), 1);
      final HOTIndirectPage onBitTwo =
          HOTIndirectPage.createBiNode(5L, 1, 2, ref(leaf(pages, 9L, 0x00)), ref(onBitFour), 2);
      final PageReference root = ref(HOTIndirectPage.createSpanNode(6L, 1, 0, bitMask(0, 1), new int[] {0, 1, 2, 3},
          new PageReference[] {ref(onBitTwo), ref(successor), eighty, cee}, 3));
      final TreeSet<byte[]> reference = storedKeys(0x00, 0x20, 0x28, 0x44, 0x80, 0xC0);

      final StorageEngineReader storage = mock(StorageEngineReader.class);
      final HOTLeafPage firstHinted = leaf(pages, 7L, 0x80);
      when(storage.loadHOTPage(eighty)).thenReturn(firstHinted);
      when(storage.loadHOTPage(cee)).thenReturn(leaf(pages, 8L, 0xC0));
      final HintRecordingReader hints = new HintRecordingReader(storage);
      final List<Long> pastTheSuccessor = List.of(eighty.getKey(), cee.getKey());

      assertFreshSeekWindow(hints, root, reference, routed, new byte[] {0x30}, 1, pastTheSuccessor);
      assertNull(eighty.getPage(), "a hinted sibling stays unread: the window is advice, not a load");
      assertNull(cee.getPage(), "a hinted sibling stays unread: the window is advice, not a load");
      assertNoSecondBatchOnTheStepTheWindowNames(hints, root, new byte[] {0x30}, 1, successor, firstHinted,
          pastTheSuccessor);
    } finally {
      close(pages);
    }
  }

  /**
   * The negative counterpart of the same crossing: a walk that steps through a spent sibling subtree
   * and climbs out of no level that qualifies its probe hands over nothing, and the window it refuses
   * is the one the advance that really takes the step hands over (specification §4.4.2).
   *
   * <p>
   * The inner node of {@link #aStepOutOfASpentSubtreeHintsOnlyWhereTheProbeBelonged()}, directly
   * below the span root: it splits {@code {00, 08}} on bit 4, so bit 4 is the only level the ascent
   * pops. {@code 30} is routed to {@code 00} and differs from it at bit 2 — more significant than
   * that level, so the root's bits alone placed it there and its place was decided by nothing it
   * climbed out of. The ascent still crosses the spent sibling {@code 08} on the way, exactly as the
   * positive case crosses {@code 28}: {@code 08 ≤ 30}, so no ascent by key order may pass it
   * unexamined, and the answer {@code 44} is what proves the walk came back out of it. The bit the
   * walk carries across that subtree must therefore reach the same verdict there as above an unbroken
   * ascent — here, no window at all.
   * </p>
   */
  @Test
  @DisplayName("an ascent resumed above a spent subtree hints nothing where no popped level qualifies")
  void anAscentResumedAboveASpentSubtreeHintsNothingWhereNoLevelQualifies() {
    final List<HOTLeafPage> pages = new ArrayList<>();
    try {
      final HOTLeafPage routed = leaf(pages, 1L, 0x00);
      final HOTLeafPage crossed = leaf(pages, 2L, 0x08);
      final HOTLeafPage successor = leaf(pages, 3L, 0x44);
      final PageReference eighty = new PageReference().setKey(0x80L);
      final PageReference cee = new PageReference().setKey(0xC0L);
      final HOTIndirectPage onBitFour = HOTIndirectPage.createBiNode(4L, 1, 4, ref(routed), ref(crossed), 1);
      final PageReference root = ref(HOTIndirectPage.createSpanNode(6L, 1, 0, bitMask(0, 1), new int[] {0, 1, 2, 3},
          new PageReference[] {ref(onBitFour), ref(successor), eighty, cee}, 2));
      final TreeSet<byte[]> reference = storedKeys(0x00, 0x08, 0x44, 0x80, 0xC0);

      final StorageEngineReader storage = mock(StorageEngineReader.class);
      final HOTLeafPage firstHinted = leaf(pages, 7L, 0x80);
      when(storage.loadHOTPage(eighty)).thenReturn(firstHinted);
      when(storage.loadHOTPage(cee)).thenReturn(leaf(pages, 8L, 0xC0));
      final HintRecordingReader hints = new HintRecordingReader(storage);

      assertFreshSeekWindow(hints, root, reference, routed, new byte[] {0x30}, 1, List.of());
      assertNull(eighty.getPage(), "a seek that hands over no window reads no sibling either");
      assertNull(cee.getPage(), "a seek that hands over no window reads no sibling either");
      assertTheAdvanceHandsOverTheWindowTheSeekRefused(hints, root, new byte[] {0x30}, 1, successor, firstHinted,
          List.of(cee.getKey()));
    } finally {
      close(pages);
    }
  }

  /**
   * Every shape the rule has on a right spine, against a model of §4.4.2 written from the fixture's
   * own bit choices: the single-case fixtures above pin the geometries this found worth naming, and
   * this one pins that nothing between them was reasoned about and missed.
   *
   * <p>
   * One shape per six-bit mask (64 in all). The span root over the two most significant bits holds
   * {@code [spine, 44, 80, c0]}, where {@code 44} is resident and the last two are durable and
   * unresident, so a window is visible and never names the page a step delivers. The spine starts at
   * {@code 00} and splits once per set bit of the mask, from the most significant down: the value so
   * far stays behind as that node's left leaf, and the right child continues with that bit set, so a
   * mask of {@code t} bits gives a {@code t}-level right spine over {@code t + 1} single-byte leaves,
   * the deepest of which holds the mask itself. Mask {@code 00} is the flat case (the root's own
   * first child is a leaf) and mask {@code 3f} the deepest.
   * </p>
   *
   * <p>
   * Each shape is probed with the three-byte buffer <code>{k, 00, 42}</code> for every
   * {@code k ∈ [00, 44]}, read at logical length 1, 2 and 3 — so the same bytes are a key, that key
   * zero-padded, and that key with a significant tail — and on both bounds, on a reader that has
   * never walked the trie, with both durable siblings reset to unresident. A {@link TreeSet} of the
   * stored keys answers every one of the 26,496 probes. The 14,016 of them whose answer is the
   * successor {@code 44} are the seeks §4.4.2 decides about, and each is held to the window
   * {@link #seekHintsTheWindowPastTheSuccessor} derives — the route from the mask's bits, the probe
   * against the routed minimum under zero padding, and the rule applied to the spine levels the
   * ascent pops — plus the advance that follows it: a seek that hands over {@code [80, c0]} leaves
   * the step onto {@code 80} nothing to add, and a seek that hands over nothing leaves it {@code c0}.
   * Exactly one of the two hands over a batch, never both and never neither.
   * </p>
   */
  @Test
  @DisplayName("every shape of a six-bit right spine hints where the specification says, and nowhere else")
  void everyShapeOfASixBitRightSpineHintsWhereTheSpecificationSays() {
    final List<HOTLeafPage> shared = new ArrayList<>();
    try {
      // The siblings every shape shares: the resident successor, and two durable, unresident pages.
      final PageReference successorRef = ref(leaf(shared, 1L, SUCCESSOR_KEY));
      final PageReference eighty = new PageReference().setKey(0x80L);
      final PageReference cee = new PageReference().setKey(0xC0L);
      final StorageEngineReader storage = mock(StorageEngineReader.class);
      final HOTLeafPage firstHinted = leaf(shared, 3L, 0x80);
      when(storage.loadHOTPage(eighty)).thenReturn(firstHinted);
      when(storage.loadHOTPage(cee)).thenReturn(leaf(shared, 4L, 0xC0));
      final HintRecordingReader hints = new HintRecordingReader(storage);
      final List<Long> pastTheSuccessor = List.of(eighty.getKey(), cee.getKey());
      final List<Long> pastTheFirstHinted = List.of(cee.getKey());
      final byte[] successorKey = {(byte) SUCCESSOR_KEY};

      int probes = 0;
      int answeredByTheSuccessor = 0;
      for (int mask = 0; mask < SPINE_SHAPES; mask++) {
        final int[] spineBits = spineBits(mask);
        final int[] spineValues = spineValues(mask);
        final List<HOTLeafPage> shape = new ArrayList<>();
        try {
          final PageReference root =
              ref(HOTIndirectPage.createSpanNode(100L, 1, 0, bitMask(0, 1), new int[] {0, 1, 2, 3},
                  new PageReference[] {spine(shape, spineBits, spineValues), successorRef, eighty, cee},
                  spineBits.length + 1));
          final TreeSet<byte[]> reference = new TreeSet<>(Arrays::compareUnsigned);
          for (final int stored : spineValues) {
            reference.add(new byte[] {(byte) stored});
          }
          for (final int stored : new int[] {SUCCESSOR_KEY, 0x80, 0xC0}) {
            reference.add(new byte[] {(byte) stored});
          }

          for (int probeByte = 0; probeByte <= LAST_PROBE_BYTE; probeByte++) {
            final byte[] search = {(byte) probeByte, 0x00, 0x42};
            for (int searchKeyLen = 1; searchKeyLen <= search.length; searchKeyLen++) {
              final byte[] logical = Arrays.copyOf(search, searchKeyLen);
              for (final boolean lower : new boolean[] {true, false}) {
                probes++;
                final String arm = "mask " + HEX.toHexDigits((byte) mask) + " probe " + HEX.formatHex(logical) + (lower
                    ? " lower"
                    : " upper");
                // A fresh reader starts every per-level watermark at zero; the durable siblings go
                // back to unresident, so each probe sees the window the one before it may have read.
                eighty.setPage(null);
                cee.setPage(null);
                hints.reset();
                try (HOTTrieReader trie = new HOTTrieReader(hints)) {
                  final byte[] expected = lower
                      ? reference.ceiling(logical)
                      : reference.higher(logical);
                  assertArrayEquals(expected, boundKey(lower
                      ? trie.lowerBound(root, search, searchKeyLen)
                      : trie.upperBound(root, search, searchKeyLen)),
                      arm + ": the bound must be what the reference answers");
                  if (!Arrays.equals(successorKey, expected)) {
                    continue; // §4.4.2 decides about the seeks that step onto the successor
                  }
                  answeredByTheSuccessor++;
                  final List<Long> window =
                      seekHintsTheWindowPastTheSuccessor(spineBits, spineValues, probeByte, logical, lower)
                          ? pastTheSuccessor
                          : List.of();
                  assertEquals(window, hints.hinted().stream().map(PageReference::getKey).toList(),
                      arm + ": the seek must hand the backend exactly the window §4.4.2 gives it");
                  assertSame(firstHinted, trie.advanceToNextLeaf(),
                      arm + ": the first advance must deliver the sibling after the answer");
                  assertEquals(window.isEmpty()
                      ? pastTheFirstHinted
                      : window, hints.hinted().stream().map(PageReference::getKey).toList(),
                      arm + ": the advance hands over the siblings past the leaf it delivers, and none the seek "
                          + "already named");
                  assertEquals(1, hints.batches(),
                      arm + ": exactly one of the seek and the advance it positions for hands over a batch");
                }
              }
            }
          }
        } finally {
          close(shape);
        }
      }
      assertEquals(26_496, probes, "every shape must be probed over every key, logical length and bound");
      assertEquals(14_016, answeredByTheSuccessor,
          "the seeks §4.4.2 decides about are the ones answered by the successor; a shape that stops reaching them "
              + "would make the window assertions vacuous");
    } finally {
      close(shared);
    }
  }

  /**
   * §4.4.2 for one probe of one shape of
   * {@link #everyShapeOfASixBitRightSpineHintsWhereTheSpecificationSays()}, derived from the
   * fixture's own bit choices: does the seek hand the backend the siblings past the successor it
   * answers?
   *
   * <p>
   * The spine's bits are the route, so the routed leaf follows from them alone; the differing bit is
   * the specification's own, counted MSB-first under zero padding; and every spine level on the route
   * is popped on the way out, because the answer being the successor means every key of the spine
   * sorts below the probe. The span root, whose next child the step takes, is not popped and does not
   * count. Nothing here asks the reader anything.
   * </p>
   */
  private static boolean seekHintsTheWindowPastTheSuccessor(final int[] spineBits, final int[] spineValues,
      final int probeByte, final byte[] logical, final boolean lower) {
    if (probeByte >= SUCCESSOR_ROUTING_FLOOR) {
      // Routed straight into the successor leaf: an exact lower bound answers inside it, and every
      // other probe here sorts below it and is placed by the below-leaf walk, which never hints.
      return false;
    }
    int level = 0;
    while (level < spineBits.length && bitAt(logical, spineBits[level]) == 1) {
      level++; // this level's bit is set in the probe, so the route continues down the right child
    }
    final byte[] minimum = {(byte) spineValues[level]};
    if (Arrays.equals(minimum, logical)) {
      // The probe is that leaf's only entry: the lower bound answers it where it lies, while the
      // upper bound steps past it onto the successor — a cursor's own step, window and all.
      return !lower;
    }
    final int differingBit = firstDifferingBit(minimum, logical);
    if (differingBit == NO_DIFFERING_BIT) {
      return true; // the minimum under zero padding, decided inside every subtree it was routed into
    }
    for (int popped = 0; popped <= Math.min(level, spineBits.length - 1); popped++) {
      if (differingBit >= spineBits[popped]) {
        return true; // that spent level decided the probe's place, so the step out of it walks on
      }
    }
    return false; // only the ancestors' routing bits placed it there: the seek re-positions
  }

  /** The absolute, MSB-first bit of a key, zero beyond its logical length (specification §4.4.2). */
  private static int bitAt(final byte[] key, final int bit) {
    final int index = bit / Byte.SIZE;
    return index >= key.length
        ? 0
        : (key[index] >> (7 - bit % Byte.SIZE)) & 1;
  }

  /**
   * The first bit at which two keys differ under zero padding, or {@link #NO_DIFFERING_BIT} when one
   * is the other followed only by zero bytes.
   */
  private static int firstDifferingBit(final byte[] minimum, final byte[] key) {
    final int bits = Byte.SIZE * Math.max(minimum.length, key.length);
    for (int bit = 0; bit < bits; bit++) {
      if (bitAt(minimum, bit) != bitAt(key, bit)) {
        return bit;
      }
    }
    return NO_DIFFERING_BIT;
  }

  /** The absolute, MSB-first bit each level of {@code mask}'s right spine splits on, deepening. */
  private static int[] spineBits(final int mask) {
    final int[] bits = new int[Integer.bitCount(mask)];
    int level = 0;
    for (int position = SPINE_MASK_BITS - 1; position >= 0; position--) {
      if ((mask >>> position & 1) == 1) {
        bits[level++] = Byte.SIZE - 1 - position;
      }
    }
    return bits;
  }

  /**
   * The key each leaf of {@code mask}'s right spine holds: {@code 00}, then one more of the mask's
   * bits per level, the deepest being the mask itself.
   */
  private static int[] spineValues(final int mask) {
    final int[] values = new int[Integer.bitCount(mask) + 1];
    int level = 0;
    for (int position = SPINE_MASK_BITS - 1; position >= 0; position--) {
      if ((mask >>> position & 1) == 1) {
        values[level + 1] = values[level] | 1 << position;
        level++;
      }
    }
    return values;
  }

  /**
   * The right spine itself, built from its deepest level up: every node keeps the value so far as its
   * left leaf and continues right with one more bit set.
   */
  private static PageReference spine(final List<HOTLeafPage> pages, final int[] spineBits, final int[] spineValues) {
    final int levels = spineBits.length;
    PageReference child = ref(leaf(pages, 10L + levels, spineValues[levels]));
    for (int level = levels - 1; level >= 0; level--) {
      child = ref(HOTIndirectPage.createBiNode(20L + level, 1, spineBits[level],
          ref(leaf(pages, 10L + level, spineValues[level])), child, levels - level));
    }
    return child;
  }

  /**
   * Both bounds of one logical probe, each on a reader that has never walked this trie: the answer an
   * independent {@link TreeSet} gives, and the advisory window the seek hands the backend on its way
   * there. The probe's geometry is asserted first, so a fixture that stops reaching the case cannot
   * pass silently. Bytes of {@code search} past {@code searchKeyLen} are a stale serialization tail:
   * the logical key is what routes, answers and decides the hint.
   */
  private static void assertFreshSeekWindow(final HintRecordingReader hints, final PageReference root,
      final TreeSet<byte[]> reference, final HOTLeafPage routed, final byte[] search, final int searchKeyLen,
      final List<Long> window) {
    final byte[] logical = Arrays.copyOf(search, searchKeyLen);
    final String probe = HEX.formatHex(logical);
    for (final boolean lower : new boolean[] {true, false}) {
      final String arm = probe + (lower
          ? " lower"
          : " upper");
      try (HOTTrieReader trie = new HOTTrieReader(hints)) {
        assertSame(routed, trie.navigateToLeaf(root, logical), arm + ": the probe must route to the leaf of the case");
        assertEquals(-(routed.getEntryCount() + 1), routed.findEntry(search, searchKeyLen),
            arm + ": the probe must be absent and sort above every entry of that leaf");
        hints.reset();
        assertArrayEquals(lower
            ? reference.ceiling(logical)
            : reference.higher(logical),
            boundKey(lower
                ? trie.lowerBound(root, search, searchKeyLen)
                : trie.upperBound(root, search, searchKeyLen)),
            arm + ": the bound must be what the reference answers");
        assertEquals(window, hints.hinted().stream().map(PageReference::getKey).toList(),
            arm + ": a seek that continues the walk the probe was already on hands the backend the siblings past the "
                + "child it steps into, and nothing else; any other seek hands over nothing");
        assertEquals(window.isEmpty()
            ? 0
            : 1, hints.batches(), arm + ": that window is one batch, or there is none");
      }
    }
  }

  /**
   * The window a hinting seek hands over is the one the walk it continues would have scheduled: the
   * first advance from the seek's own answer delivers the first sibling that window named and adds no
   * second batch, because the per-level watermark the seek set survives the step.
   */
  private static void assertNoSecondBatchOnTheStepTheWindowNames(final HintRecordingReader hints,
      final PageReference root, final byte[] search, final int searchKeyLen, final HOTLeafPage answer,
      final HOTLeafPage stepped, final List<Long> window) {
    try (HOTTrieReader trie = new HOTTrieReader(hints)) {
      hints.reset();
      assertSame(answer, trie.lowerBound(root, search, searchKeyLen).leaf,
          "the seek must answer the first entry of the child it steps into");
      assertEquals(window, hints.hinted().stream().map(PageReference::getKey).toList(),
          "the seek must hand over the siblings past that child");
      assertSame(stepped, trie.advanceToNextLeaf(), "the first advance must deliver the first sibling it named");
      assertEquals(1, hints.batches(), "the step the window already named must not hand over a second batch");
      assertEquals(window, hints.hinted().stream().map(PageReference::getKey).toList(),
          "and no sibling may be hinted twice: the watermark the seek set survives the step it positioned for");
    }
  }

  /**
   * The mirror of {@link #assertNoSecondBatchOnTheStepTheWindowNames}: the window a re-positioning
   * seek refuses is not lost but the cursor's, so the first advance from that same answer delivers
   * the next sibling and hands over the siblings past it — every per-level watermark the seek touched
   * is still zero.
   */
  private static void assertTheAdvanceHandsOverTheWindowTheSeekRefused(final HintRecordingReader hints,
      final PageReference root, final byte[] search, final int searchKeyLen, final HOTLeafPage answer,
      final HOTLeafPage stepped, final List<Long> window) {
    try (HOTTrieReader trie = new HOTTrieReader(hints)) {
      hints.reset();
      assertSame(answer, trie.lowerBound(root, search, searchKeyLen).leaf,
          "the seek must answer the first entry of the child it steps into");
      assertEquals(0, hints.batches(), "a seek that re-positions hands the backend nothing");
      assertSame(stepped, trie.advanceToNextLeaf(), "the first advance must deliver the next sibling");
      assertEquals(window, hints.hinted().stream().map(PageReference::getKey).toList(),
          "that advance hands over the siblings past the leaf it delivers — the window the seek refused");
      assertEquals(1, hints.batches(), "and it is one batch");
    }
  }

  /** The stored key set a hand-built trie holds, as the independent oracle for every bound. */
  private static TreeSet<byte[]> storedKeys(final int... oneByteKeys) {
    final TreeSet<byte[]> reference = new TreeSet<>(Arrays::compareUnsigned);
    for (final int stored : oneByteKeys) {
      reference.add(new byte[] {(byte) stored});
    }
    return reference;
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
        // Full pages, as this fixture always had: the aggregates themselves split their leaves earlier
        // (FMT-604).
        try (TemporalAggregateStorage storage =
            TemporalAggregateStorage.withFullPagesForTesting(transaction.getStorageEngineWriter(), 0)) {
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
