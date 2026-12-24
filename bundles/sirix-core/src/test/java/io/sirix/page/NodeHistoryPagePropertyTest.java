/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.LongRange;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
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
   * A working page that takes entries from a page that was read holds them as if it had written them.
   */
  @Property(tries = 60)
  void entriesMoveFromAReadPageIntoAWorkingPage(@ForAll("pages") final Object[] entries,
      @ForAll final boolean deweyIds) {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder("history").saltRecordPages(false).useDeweyIDs(deweyIds).build();
    final byte[] image = NodeHistoryImage.of(PAGE_KEY, 12, 0, entries, new TreeMap<>()).bytes();
    final KeyValueLeafPage page = read(config, image);
    final KeyValueLeafPage working = workingPage(config, PAGE_KEY, 12);
    try {
      for (int slot = 0; slot < SLOTS; slot++) {
        working.copySlotFromPage(page, slot);
        assertEquals(entries[slot] != null, working.hasSlot(slot));
      }
      assertArrayEquals(image, write(config, working));
    } finally {
      working.close();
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
      int references = 0;
      for (int slot = 0; slot < SLOTS; slot++) {
        final long key = PAGE_KEY * SLOTS + slot;
        if (expected[slot] instanceof final Overflow overflow) {
          references++;
          assertEquals(overflow.key(), assertNotNullReference(merged.getPageReference(key)).getKey(), "slot " + slot);
          assertNull(merged.readNodeHistory(key), "slot " + slot);
          expected[slot] = null;
        } else {
          assertNull(merged.getPageReference(key), "slot " + slot);
        }
      }
      assertEquals(references, merged.getReferencesMap().size());
      assertSays(expected, merged);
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
          // Gaps of about 2^20 in every block of 32: hardly any compression.
          final int[] list = new int[300];
          list[0] = slot;
          for (int i = 1; i < list.length; i++) {
            list[i] = list[i - 1] + (i % 8 == 0
                ? (1 << 19) + slot
                : 1 + i % 3);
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
