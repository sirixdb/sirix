/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.NodeKind;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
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
import static io.sirix.page.NodeHistoryPageFixture.record;
import static io.sirix.page.NodeHistoryPageFixture.workingPage;
import static io.sirix.page.NodeHistoryPageFixture.write;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-244 for arbitrary groups of nodes that change together, with missed and extra changes, among
 * nodes that do not: a page, a merge of fragments and a page under modification say what a plain
 * map says, and joining never makes a page longer.
 */
@Verifies("FMT-244")
final class NodeHistoryJoinedListsPropertyTest {

  private static final long PAGE_KEY = 3;

  /**
   * @param groups groups of nodes, each with commits of its own
   * @param strays how many of a hundred changes a member misses or has alone
   */
  private static Object[] entries(final Random random, final int groups, final int members, final int strays) {
    final Object[] entries = new Object[SLOTS];
    for (int group = 0; group < groups; group++) {
      final int commits = 12 + random.nextInt(200);
      final int widest = 1 + random.nextInt(12);
      final int[] shared = new int[commits];
      int revision = random.nextInt(100);
      for (int i = 0; i < commits; i++) {
        revision += 1 + random.nextInt(widest);
        shared[i] = revision;
      }
      for (int member = 0; member < members; member++) {
        final int first = random.nextInt(revision);
        final int[] list = new int[2 * commits + 2];
        list[0] = first;
        int count = 1;
        for (final int common : shared) {
          if (common <= first) {
            continue;
          }
          final int stray = random.nextInt(100);
          if (stray < strays && common - 1 > list[count - 1]) {
            list[count++] = common - 1;
          }
          if (stray < 100 - strays) {
            list[count++] = common;
          }
        }
        entries[random.nextInt(SLOTS)] = Arrays.copyOf(list, count);
      }
    }
    for (int i = random.nextInt(20); i > 0; i--) {
      entries[random.nextInt(SLOTS)] = REMOVED;
    }
    return entries;
  }

  private static byte[] written(final Object[] entries) {
    final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 12, entries, false);
    try {
      return write(UNSALTED, working);
    } finally {
      working.close();
    }
  }

  private static int lengthAlone(final Object[] entries) {
    return NodeHistoryImage.of(PAGE_KEY, 12, 0, entries, new TreeMap<>()).bytes().length;
  }

  @Property(tries = 200)
  void aPageSaysWhatWasWrittenAndIsNeverLonger(@ForAll final long seed,
      @ForAll @IntRange(min = 1, max = 4) final int groups, @ForAll @IntRange(min = 1, max = 120) final int members,
      @ForAll @IntRange(max = 40) final int strays) {
    final Object[] entries = entries(new Random(seed), groups, members, strays);
    final byte[] image = written(entries);
    assertTrue(image.length <= lengthAlone(entries), image.length + " bytes, alone " + lengthAlone(entries));
    final KeyValueLeafPage page = read(UNSALTED, image);
    try {
      assertSays(entries, page);
    } finally {
      page.close();
    }
  }

  @Property(tries = 100)
  void mergedFragmentsSayWhatTheNewestOfThemSays(@ForAll final long seed,
      @ForAll @IntRange(min = 2, max = 5) final int fragments, @ForAll @IntRange(max = 15) final int strays) {
    final Random random = new Random(seed);
    final Object[] all = entries(random, 2, 150, strays);
    final Object[] expected = new Object[SLOTS];
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    KeyValueLeafPage merged = null;
    try {
      for (int fragment = 0; fragment < fragments; fragment++) {
        // Fragments repeat lists and common lists of each other, and bring their own.
        final Object[] says = random.nextBoolean()
            ? entries(random, 1, 60, strays)
            : new Object[SLOTS];
        for (int slot = 0; slot < SLOTS; slot++) {
          if (random.nextInt(3) == 0) {
            says[slot] = all[slot];
          }
          if (expected[slot] == null) {
            expected[slot] = says[slot];
          }
        }
        pages.add(read(UNSALTED, written(says)));
      }
      merged = KeyValueLeafPage.mergeNodeHistory(pages, 12);
      assertTrue(merged.holdsNodeHistoryRuns());
      assertSays(expected, merged);
      assertSlotsSay(expected, merged, random);
    } finally {
      pages.forEach(KeyValueLeafPage::close);
      if (merged != null) {
        merged.close();
      }
    }
  }

  /** Move a merged page into slots, change some nodes, write the page and read it again. */
  private static void assertSlotsSay(final Object[] entries, final KeyValueLeafPage page, final Random random) {
    final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 5_000);
    try {
      working.copyNodeHistoryRuns(page, page.getSlotBitmap());
      for (int slot = 0; slot < SLOTS; slot++) {
        if (entries[slot] == null) {
          continue;
        }
        final long key = PAGE_KEY * SLOTS + slot;
        final DataRecord said =
            UNSALTED.recordPersister.deserialize(new MemorySegmentBytesIn(working.getSlot(slot)), key, null, UNSALTED);
        if (entries[slot] == REMOVED) {
          assertEquals(NodeKind.DELETE, said.getKind());
        } else {
          final int[] list = assertInstanceOf(RevisionReferencesNode.class, said).getRevisions();
          assertArrayEquals((int[]) entries[slot], list, "slot " + slot);
          if (random.nextInt(4) == 0) {
            final int[] longer = Arrays.copyOf(list, list.length + 1);
            longer[list.length] = 5_000;
            entries[slot] = longer;
            working.setRecord(record(key, longer));
          }
        }
      }
      final KeyValueLeafPage written = read(UNSALTED, write(UNSALTED, working));
      assertSays(entries, written);
      written.close();
    } finally {
      working.close();
    }
  }
}
