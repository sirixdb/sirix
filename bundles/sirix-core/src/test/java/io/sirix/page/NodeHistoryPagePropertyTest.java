/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.NodeKind;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.LongRange;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;

import static io.sirix.page.NodeHistoryImage.REMOVED;
import static io.sirix.page.NodeHistoryPageFixture.SLOTS;
import static io.sirix.page.NodeHistoryPageFixture.UNSALTED;
import static io.sirix.page.NodeHistoryPageFixture.assertSays;
import static io.sirix.page.NodeHistoryPageFixture.read;
import static io.sirix.page.NodeHistoryPageFixture.workingPage;
import static io.sirix.page.NodeHistoryPageFixture.write;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-241 and FMT-243: arbitrary pages and fragments against a plain array of what each slot says.
 */
@Verifies("FMT-241")
@Verifies("FMT-243")
final class NodeHistoryPagePropertyTest {

  private static final long PAGE_KEY = 3;

  /** An entry that lives in an overflow page with this key. */
  private record Overflow(long key) {
  }

  /** Lists of 1 to 60 revisions, small and huge gaps mixed. */
  @Provide
  Arbitrary<int[]> histories() {
    final Arbitrary<Integer> first =
        Arbitraries.oneOf(Arbitraries.integers().between(0, 40), Arbitraries.integers().between(0, 1 << 30));
    final Arbitrary<List<Integer>> gaps = Arbitraries.oneOf(Arbitraries.integers().between(1, 4).list().ofMaxSize(12),
        Arbitraries.integers().between(1, 1 << 24).list().ofMaxSize(59),
        Arbitraries.integers().between(1, 1 << 29).list().ofMaxSize(2));
    return Combinators.combine(first, gaps).as((start, steps) -> {
      final int[] list = new int[steps.size() + 1];
      list[0] = start;
      for (int i = 0; i < steps.size(); i++) {
        list[i + 1] = list[i] + steps.get(i);
      }
      return list;
    }).filter(list -> list[list.length - 1] >= 0);
  }

  /** Slots filled by runs that name one of a few lists, are removed, or have no entry. */
  @Provide
  Arbitrary<Object[]> pages() {
    final Arbitrary<List<int[]>> pools = histories().list().ofMinSize(1).ofMaxSize(30);
    final Arbitrary<Integer> lengths = Arbitraries.oneOf(Arbitraries.just(1), Arbitraries.integers().between(1, 300));
    final Arbitrary<List<int[]>> runs = Combinators.combine(lengths, Arbitraries.integers().between(-3, 60))
                                                   .as((length, says) -> new int[] {length, says})
                                                   .list()
                                                   .ofMaxSize(1024);
    return Combinators.combine(pools, runs).as((pool, spans) -> {
      final Object[] entries = new Object[SLOTS];
      int slot = 0;
      for (final int[] span : spans) {
        final Object entry = span[1] < 0
            ? null
            : span[1] == 0
                ? REMOVED
                : pool.get(span[1] % pool.size());
        for (int i = 0; i < span[0] && slot < SLOTS; i++) {
          entries[slot++] = entry;
        }
      }
      return entries;
    });
  }

  @Property(tries = 300)
  void aPageSaysWhatWasWritten(@ForAll("pages") final Object[] entries, @ForAll final boolean descending) {
    final byte[] expected = NodeHistoryImage.of(PAGE_KEY, 12, 0, entries, new TreeMap<>()).bytes();
    final KeyValueLeafPage written = workingPage(UNSALTED, PAGE_KEY, 12, entries, descending);
    try {
      assertArrayEquals(expected, write(UNSALTED, written));
    } finally {
      written.close();
    }
    final KeyValueLeafPage page = read(UNSALTED, expected);
    try {
      assertSays(entries, page);
    } finally {
      page.close();
    }
  }

  /**
   * A working page that takes entries from a page that was read holds them as if it had written them:
   * the slots asked for say what the read page says, every other slot what it said before, and the
   * heap counts no byte of a replaced record as used.
   */
  @Property(tries = 150)
  void entriesMoveFromAReadPageIntoAWorkingPage(@ForAll("pages") final Object[] entries,
      @ForAll("pages") final Object[] before, @ForAll final long seed, @ForAll final boolean deweyIds) {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder("history").saltRecordPages(false).useDeweyIDs(deweyIds).build();
    final Random random = new Random(seed);
    final long[] wanted = new long[SLOTS / Long.SIZE];
    for (int word = 0; word < wanted.length; word++) {
      wanted[word] = switch (random.nextInt(4)) {
        case 0 -> 0L;
        case 1 -> random.nextLong();
        default -> -1L;
      };
    }
    final Object[] expected = before.clone();
    for (int slot = 0; slot < SLOTS; slot++) {
      if ((wanted[slot >>> 6] >>> slot & 1) != 0 && entries[slot] != null) {
        expected[slot] = entries[slot];
      }
    }
    final KeyValueLeafPage page = read(config, NodeHistoryImage.of(PAGE_KEY, 12, 0, entries, new TreeMap<>()).bytes());
    final KeyValueLeafPage working = workingPage(config, PAGE_KEY, 12, before, false);
    try {
      working.addReferences(config);
      final long untouched = random.nextInt(SLOTS);
      working.markSlotForPreservation((int) untouched);
      working.copyNodeHistoryRuns(page, wanted);
      int populated = 0;
      int used = 0;
      for (int slot = 0; slot < SLOTS; slot++) {
        assertEquals(expected[slot] != null, working.hasSlot(slot), "slot " + slot);
        if (expected[slot] != null) {
          populated++;
          used += PageLayout.getDirDataLength(working.getSlottedPage(), slot);
          final DataRecord said = config.recordPersister.deserialize(new MemorySegmentBytesIn(working.getSlot(slot)),
              PAGE_KEY * SLOTS + slot, null, config);
          if (expected[slot] == REMOVED) {
            assertEquals(NodeKind.DELETE, said.getKind(), "slot " + slot);
          } else {
            assertArrayEquals((int[]) expected[slot],
                assertInstanceOf(RevisionReferencesNode.class, said).getRevisions(), "slot " + slot);
          }
        }
      }
      assertEquals(populated, working.populatedSlotCount());
      assertEquals(used, PageLayout.getHeapUsed(working.getSlottedPage()));
      final boolean replaced =
          (wanted[(int) untouched >>> 6] >>> untouched & 1) != 0 && entries[(int) untouched] != null;
      assertEquals(!replaced, PageLayout.isSlotPreserved(working.getSlottedPage(), (int) untouched));
      assertArrayEquals(NodeHistoryImage.of(PAGE_KEY, 12, 0, expected, new TreeMap<>()).bytes(),
          write(config, working));
    } finally {
      working.close();
      page.close();
    }
  }

  /**
   * The working page grows while the entries move into it, wherever the end of its memory falls in
   * the image of a list.
   */
  @Property(tries = 2)
  void aWorkingPageGrowsForEntriesThatMove(@ForAll final boolean deweyIds) {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder("history").saltRecordPages(false).useDeweyIDs(deweyIds).build();
    final Object[] entries = new Object[SLOTS];
    for (int slot = 0; slot < SLOTS; slot++) {
      // About 20 KB in long lists, then 46 KB in lists of ten: together more than 64 KB.
      final int[] list = new int[slot < 20
          ? 390
          : 10];
      for (int i = 0; i < list.length; i++) {
        list[i] = slot + (i << 20);
      }
      entries[slot] = list;
    }
    // The image of a list of ten has 46 bytes: each growth moves the end by two or three of them.
    for (int length = 300; length < 330; length++) {
      final int[] list = new int[length];
      for (int i = 0; i < length; i++) {
        list[i] = i << 20;
      }
      entries[0] = list;
      final KeyValueLeafPage page =
          read(config, NodeHistoryImage.of(PAGE_KEY, 12, 0, entries, new TreeMap<>()).bytes());
      final KeyValueLeafPage working = workingPage(config, PAGE_KEY, 12);
      try {
        final long before = working.getSlottedPage().byteSize();
        working.copyNodeHistoryRuns(page, page.getSlotBitmap());
        assertTrue(working.getSlottedPage().byteSize() > before, "fixture: the page grows");
        for (int slot = 0; slot < SLOTS; slot++) {
          assertArrayEquals((int[]) entries[slot],
              assertInstanceOf(RevisionReferencesNode.class, config.recordPersister.deserialize(
                  new MemorySegmentBytesIn(working.getSlot(slot)), PAGE_KEY * SLOTS + slot, null, config))
                      .getRevisions(),
              "slot " + slot);
        }
      } finally {
        working.close();
        page.close();
      }
    }
  }

  /** An entry that comes inline replaces the overflow page an older entry of the node had. */
  @Example
  void anEntryThatMovesReplacesAnOverflowPage() {
    final Object[] entries = new Object[SLOTS];
    entries[7] = new int[] {1, 2};
    final KeyValueLeafPage page =
        read(UNSALTED, NodeHistoryImage.of(PAGE_KEY, 12, 0, entries, new TreeMap<>()).bytes());
    final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 12);
    try {
      working.setPageReference(PAGE_KEY * SLOTS + 7, new PageReference().setKey(77));
      working.setPageReference(PAGE_KEY * SLOTS + 8, new PageReference().setKey(88));
      working.copyNodeHistoryRuns(page, page.getSlotBitmap());
      assertNull(working.getPageReference(PAGE_KEY * SLOTS + 7));
      assertNotNull(working.getPageReference(PAGE_KEY * SLOTS + 8));
      assertTrue(working.hasSlot(7));
    } finally {
      working.close();
      page.close();
    }
  }

  /** Runs go one way, between pages of the same key; anything else is refused and changes nothing. */
  @Example
  void runsMoveOnlyFromAnEncodedPageIntoSlots() {
    final Object[] entries = new Object[SLOTS];
    entries[7] = new int[] {1, 2};
    final byte[] image = NodeHistoryImage.of(PAGE_KEY, 12, 0, entries, new TreeMap<>()).bytes();
    final long[] all = new long[SLOTS / Long.SIZE];
    Arrays.fill(all, -1L);
    final KeyValueLeafPage page = read(UNSALTED, image);
    final KeyValueLeafPage other = read(UNSALTED, image);
    final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 12);
    final KeyValueLeafPage elsewhere = workingPage(UNSALTED, PAGE_KEY + 1, 12);
    try {
      assertThrows(IllegalArgumentException.class, () -> page.copyNodeHistoryRuns(other, all));
      assertThrows(IllegalArgumentException.class, () -> elsewhere.copyNodeHistoryRuns(working, all));
      assertThrows(IllegalArgumentException.class, () -> elsewhere.copyNodeHistoryRuns(page, all));
      assertThrows(IllegalArgumentException.class, () -> working.copySlotFromPage(page, 7));
      assertFalse(working.hasSlot(7));
      assertFalse(elsewhere.hasSlot(7));
    } finally {
      elsewhere.close();
      working.close();
      other.close();
      page.close();
    }
  }

  @Provide
  Arbitrary<List<Object[]>> fragments() {
    final Arbitrary<long[]> overflows = Arbitraries.longs().between(1, 1L << 40).array(long[].class).ofMaxSize(12);
    return Combinators.combine(pages(), overflows).as((entries, keys) -> {
      final Object[] says = entries.clone();
      for (final long key : keys) {
        says[(int) (key % SLOTS)] = new Overflow(key);
      }
      return says;
    }).list().ofMinSize(1).ofMaxSize(5);
  }

  /**
   * For every node the newest fragment that says something wins, and the merged page is in memory
   * byte for byte the page that a reader gets when the same entries were written as one page.
   */
  @Property(tries = 150)
  void mergedFragmentsSayWhatTheNewestOfThemSays(@ForAll("fragments") final List<Object[]> newestFirst,
      @ForAll @LongRange(min = 1, max = 1000) final long revision) {
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    final Object[] expected = new Object[SLOTS];
    KeyValueLeafPage merged = null;
    try {
      for (final Object[] fragment : newestFirst) {
        final Object[] inline = new Object[SLOTS];
        final TreeMap<Integer, Long> overflow = new TreeMap<>();
        for (int slot = 0; slot < SLOTS; slot++) {
          if (fragment[slot] instanceof final Overflow reference) {
            overflow.put(slot, reference.key());
          } else {
            inline[slot] = fragment[slot];
          }
          if (expected[slot] == null) {
            expected[slot] = fragment[slot];
          }
        }
        pages.add(read(UNSALTED, NodeHistoryImage.of(PAGE_KEY, 12, 0, inline, overflow).bytes()));
      }
      merged = KeyValueLeafPage.mergeNodeHistory(pages, (int) revision);
    } finally {
      pages.forEach(KeyValueLeafPage::close);
    }
    try {
      assertTrue(merged.holdsNodeHistoryRuns());
      assertEquals(PAGE_KEY, merged.getPageKey());
      assertEquals(revision, merged.getRevision());
      assertEquals(IndexType.RECORD_TO_REVISIONS, merged.getIndexType());
      final TreeMap<Integer, Long> references = new TreeMap<>();
      for (int slot = 0; slot < SLOTS; slot++) {
        final long key = PAGE_KEY * SLOTS + slot;
        if (expected[slot] instanceof final Overflow overflow) {
          references.put(slot, overflow.key());
          assertEquals(overflow.key(), assertNotNullReference(merged.getPageReference(key)).getKey(), "slot " + slot);
          assertNull(merged.readNodeHistory(key), "slot " + slot);
          expected[slot] = null;
        } else {
          assertNull(merged.getPageReference(key), "slot " + slot);
        }
      }
      assertEquals(references.size(), merged.getReferencesMap().size());
      assertSays(expected, merged);
      final KeyValueLeafPage whole =
          read(UNSALTED, NodeHistoryImage.of(PAGE_KEY, (int) revision, 0, expected, references).bytes());
      try {
        final long used = NodeHistoryFrame.LANES + PageLayout.getHeapEnd(whole.getSlottedPage());
        assertEquals(-1, whole.getSlottedPage().asSlice(0, used).mismatch(merged.getSlottedPage().asSlice(0, used)));
      } finally {
        whole.close();
      }
    } finally {
      merged.close();
    }
  }

  private static PageReference assertNotNullReference(final PageReference reference) {
    assertNotNull(reference);
    return reference;
  }

  /**
   * Fragments that together exceed the largest page frame still merge; the page then holds records.
   */
  @Property(tries = 2)
  void fragmentsThatExceedTheLargestFrameTogetherMerge(@ForAll final boolean deweyIds) {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder("history").saltRecordPages(false).useDeweyIDs(deweyIds).build();
    final Object[] expected = new Object[SLOTS];
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    KeyValueLeafPage merged = null;
    try {
      for (int fragment = 0; fragment < 4; fragment++) {
        final Object[] entries = new Object[SLOTS];
        for (int slot = 256 * fragment; slot < 256 * fragment + 230; slot++) {
          // Gaps of 20 bits: a bit less than the 1,017 bytes that a long list may have.
          final int[] list = new int[395];
          for (int i = 0; i < list.length; i++) {
            list[i] = slot + (i << 20);
          }
          entries[slot] = list;
          expected[slot] = list;
        }
        pages.add(read(config, NodeHistoryImage.of(PAGE_KEY, 12, 0, entries, new TreeMap<>()).bytes()));
      }
      merged = KeyValueLeafPage.mergeNodeHistory(pages, 13);
    } finally {
      pages.forEach(KeyValueLeafPage::close);
    }
    try {
      assertFalse(merged.holdsNodeHistoryRuns(), "fixture: the lanes exceed the largest frame");
      int spilled = 0;
      for (int slot = 0; slot < SLOTS; slot++) {
        final long key = PAGE_KEY * SLOTS + slot;
        final PageReference reference = merged.getPageReference(key);
        if (reference == null) {
          final MemorySegment inline = merged.getSlot(slot);
          final DataRecord said = inline == null
              ? null
              : config.recordPersister.deserialize(new MemorySegmentBytesIn(inline), key, null, config);
          if (expected[slot] == null) {
            assertNull(said);
          } else {
            assertEquals(NodeHistoryPageFixture.record(key, expected[slot]), said);
          }
        } else {
          spilled++;
          assertNotNull(expected[slot]);
          assertNotNull(reference.getPage(), "the entry stays readable without a page of its own on disk");
        }
      }
      assertTrue(spilled > 0, "fixture: the merged page overflows");
      assertTrue(merged.populatedSlotCount() > 200);
    } finally {
      merged.close();
    }
  }
}
