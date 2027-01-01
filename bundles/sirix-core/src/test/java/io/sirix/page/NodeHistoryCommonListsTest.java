/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.exception.SirixIOException;
import io.sirix.node.RevisionListCodec;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import static io.sirix.page.NodeHistoryPageFixture.UNSALTED;
import static io.sirix.page.NodeHistoryPageFixture.read;
import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-244: a loaded page decodes each of its common lists once, within a limit that its size
 * contains.
 */
@Verifies("FMT-244")
final class NodeHistoryCommonListsTest {

  private static final long PAGE_KEY = 5;

  private static final int LIMIT = 65_536;
  private static final int LIST_BYTES = 24;

  /** The own part of the node in {@code slot}: it joins late and changes once by itself. */
  private static int[] own(final int slot) {
    return new int[] {slot + 1, 200_000 + slot};
  }

  private static int[] ascending(final int first, final int count) {
    final int[] list = new int[count];
    Arrays.setAll(list, i -> first + 2 * i);
    return list;
  }

  /** A page whose node {@code slot} joins common list {@code slot % commons.size()}. */
  private static NodeHistoryImage image(final int nodes, final List<int[]> commons) {
    final Object[] entries = new Object[NodeHistoryPageFixture.SLOTS];
    final List<int[]> owns = new ArrayList<>();
    final int[] numbers = new int[nodes];
    for (int slot = 0; slot < nodes; slot++) {
      owns.add(own(slot));
      numbers[slot] = slot % commons.size();
      entries[slot] = revisions(slot, commons);
    }
    final NodeHistoryImage image = NodeHistoryImage.of(PAGE_KEY, 300_000, 0, entries, new TreeMap<>());
    image.setJoinedLists(List.of(), owns, commons, numbers);
    return image;
  }

  private static int[] revisions(final int slot, final List<int[]> commons) {
    final int[] own = own(slot);
    final int[] common = commons.get(slot % commons.size());
    final int[] list = new int[common.length + 2];
    int count = 0;
    list[count++] = own[0];
    for (final int revision : common) {
      if (revision > own[0]) {
        list[count++] = revision;
      }
    }
    list[count++] = own[1];
    return Arrays.copyOf(list, count);
  }

  private static int[] lookup(final KeyValueLeafPage page, final int slot) {
    return assertInstanceOf(RevisionReferencesNode.class,
        page.readNodeHistory(PAGE_KEY * NodeHistoryPageFixture.SLOTS + slot)).getRevisions();
  }

  /** Overwrite the bytes of a common list, so that whoever decodes it again is refused. */
  private static void overwrite(final KeyValueLeafPage page, final int common) {
    final MemorySegment frame = page.getSlottedPage();
    final long range = NodeHistoryFrame.longListRange(frame,
        NodeHistoryFrame.longLists(frame) + NodeHistoryFrame.joinedLists(frame) + common);
    frame.asSlice(range & 0xFFFF_FFFFL, NodeHistoryFrame.rangeLength(range)).fill((byte) 0);
  }

  /** The lookups among those of all nodes that have to decode one of the overwritten lists. */
  private static int lookupsThatDecodeACommonList(final KeyValueLeafPage page, final int nodes,
      final List<int[]> commons) {
    int decoding = 0;
    for (int slot = 0; slot < nodes; slot++) {
      try {
        assertArrayEquals(revisions(slot, commons), lookup(page, slot), "slot " + slot);
      } catch (final SirixIOException _) {
        decoding++;
      }
    }
    return decoding;
  }

  @Test
  void onlyTheFirstLookupThatNeedsACommonListDecodesIt() {
    final List<int[]> commons = List.of(ascending(1, 300), ascending(2, 200));
    try (KeyValueLeafPage page = read(UNSALTED, image(40, commons).bytes())) {
      assertArrayEquals(revisions(0, commons), lookup(page, 0));
      overwrite(page, 0);
      assertArrayEquals(revisions(1, commons), lookup(page, 1), "the first lookup leaves the other list alone");
      overwrite(page, 1);
      assertEquals(0, lookupsThatDecodeACommonList(page, 40, commons));
    }
  }

  @Test
  void aMergedPageAndACopyDecodeForThemselves() {
    final List<int[]> commons = List.of(ascending(1, 300), ascending(2, 200));
    try (KeyValueLeafPage page = read(UNSALTED, image(40, commons).bytes())) {
      lookup(page, 0);
      try (KeyValueLeafPage merged = KeyValueLeafPage.mergeNodeHistory(List.of(page), 300_000);
          KeyValueLeafPage copy = (KeyValueLeafPage) page.deepCopy()) {
        overwrite(page, 0);
        overwrite(page, 1);
        for (final KeyValueLeafPage own : List.of(merged, copy)) {
          assertEquals(page.getActualMemorySize(), own.getActualMemorySize());
          lookup(own, 0);
          lookup(own, 1);
          overwrite(own, 0);
          overwrite(own, 1);
          assertEquals(0, lookupsThatDecodeACommonList(own, 40, commons));
        }
      }
    }
  }

  @Test
  void aDamagedCommonListIsRefusedByEveryLookup() {
    final List<int[]> commons = List.of(ascending(1, 300), ascending(2, 200));
    try (KeyValueLeafPage page = read(UNSALTED, image(40, commons).bytes())) {
      overwrite(page, 0);
      for (int round = 0; round < 2; round++) {
        assertThrows(SirixIOException.class, () -> lookup(page, 0));
        assertArrayEquals(revisions(1, commons), lookup(page, 1));
      }
    }
  }

  @Test
  void theSizeOfAPageContainsItsCommonListsBeforeTheyAreDecoded() {
    final List<int[]> commons = List.of(ascending(1, 300), ascending(2, 200));
    try (KeyValueLeafPage page = read(UNSALTED, image(40, commons).bytes())) {
      final long kept = 2 * LIST_BYTES + 500 * Integer.BYTES;
      final long size = page.getActualMemorySize();
      assertEquals(kept, page.nonFrameRetainedBytes());
      assertEquals(page.getSlottedPage().byteSize() + kept, size);
      lookup(page, 0);
      assertEquals(size, page.getActualMemorySize());
      assertEquals(kept, page.nonFrameRetainedBytes());
    }
  }

  @Test
  void aPageWithoutJoinedListsKeepsNothing() {
    final Object[] entries = new Object[NodeHistoryPageFixture.SLOTS];
    entries[3] = ascending(1, 300);
    try (KeyValueLeafPage page =
        read(UNSALTED, NodeHistoryImage.of(PAGE_KEY, 300_000, 0, entries, new TreeMap<>()).bytes())) {
      assertEquals(0, page.nonFrameRetainedBytes());
      assertEquals(page.getSlottedPage().byteSize(), page.getActualMemorySize());
    }
  }

  /** Lists of equal distances are short on disk, so a page can have many revisions in few bytes. */
  @Test
  void aPageKeepsNoMoreThanTheLimit() {
    final int first = 10_000;
    final int rest = (LIMIT - 2 * LIST_BYTES) / Integer.BYTES - first;
    for (final int beyond : new int[] {0, 1}) {
      final List<int[]> commons = List.of(ascending(1, first), ascending(2, rest + beyond), ascending(3, 100));
      try (KeyValueLeafPage page = read(UNSALTED, image(9, commons).bytes())) {
        assertEquals(beyond == 0
            ? LIMIT
            : LIST_BYTES + first * Integer.BYTES, page.nonFrameRetainedBytes());
        for (int slot = 0; slot < 9; slot++) {
          assertArrayEquals(revisions(slot, commons), lookup(page, slot));
        }
        for (int common = 0; common < 3; common++) {
          overwrite(page, common);
        }
        assertEquals(beyond == 0
            ? 3
            : 6, lookupsThatDecodeACommonList(page, 9, commons), "nodes of the lists behind the limit");
      }
    }
  }

  @Test
  void threadsThatLookUpAPageTogetherFindTheSameRevisions() throws Exception {
    final List<int[]> commons = List.of(ascending(1, 300), ascending(2, 200), ascending(3, 250));
    final byte[] bytes = image(60, commons).bytes();
    final int threads = 4;
    try (ExecutorService workers = Executors.newFixedThreadPool(threads)) {
      for (int round = 0; round < 200; round++) {
        try (KeyValueLeafPage page = read(UNSALTED, bytes)) {
          final CyclicBarrier start = new CyclicBarrier(threads);
          final List<Future<?>> all = new ArrayList<>();
          for (int thread = 0; thread < threads; thread++) {
            all.add(workers.submit(() -> {
              start.await();
              for (int slot = 0; slot < 60; slot++) {
                assertArrayEquals(revisions(slot, commons), lookup(page, slot));
              }
              return null;
            }));
          }
          for (final Future<?> one : all) {
            one.get();
          }
          for (int common = 0; common < 3; common++) {
            overwrite(page, common);
          }
          assertEquals(0, lookupsThatDecodeACommonList(page, 60, commons), "every list is kept");
        }
      }
    }
  }

  /** The page that a transaction modifies: the entries of an encoded page in slots. */
  private static KeyValueLeafPage inSlots(final KeyValueLeafPage page) {
    final KeyValueLeafPage working = NodeHistoryPageFixture.workingPage(UNSALTED, PAGE_KEY, 300_001);
    final long[] all = new long[16];
    Arrays.fill(all, -1L);
    working.copyNodeHistoryRuns(page, all);
    return working;
  }

  /** Look every slot up and count the common lists that were decoded for it. */
  private static int listsDecodedInSlots(final KeyValueLeafPage working, final int nodes, final List<int[]> commons) {
    final Set<Object> decoded = Collections.newSetFromMap(new IdentityHashMap<>());
    for (int slot = 0; slot < nodes; slot++) {
      final DataRecord dataRecord = working.readLongNodeHistory(PAGE_KEY * NodeHistoryPageFixture.SLOTS + slot);
      assertArrayEquals(revisions(slot, commons),
          assertInstanceOf(RevisionReferencesNode.class, dataRecord, "slot " + slot).getRevisions(), "slot " + slot);
      decoded.add(commonListInSlot(working, slot));
    }
    return decoded.size();
  }

  /** The decoded common list that the page has for the slot now. */
  private static int[] commonListInSlot(final KeyValueLeafPage working, final int slot) {
    final MemorySegment frame = working.getSlottedPage();
    final long at = PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(frame, slot));
    final int length = PageLayout.getRecordOnlyLength(frame, slot);
    final int ownAt = NodeHistoryFrame.REVISIONS_IMAGE_HEADER + Short.BYTES;
    final int own = frame.get(ValueLayout.JAVA_SHORT_UNALIGNED, at + ownAt - Short.BYTES);
    return working.commonListOfSlots(at + ownAt + own, length - ownAt - own);
  }

  @Test
  void lookupsInAPageUnderModificationDecodeACommonListOnce() {
    final List<int[]> commons = List.of(ascending(1, 300), ascending(2, 200), ascending(1, 299));
    try (KeyValueLeafPage page = read(UNSALTED, image(60, commons).bytes()); KeyValueLeafPage working = inSlots(page)) {
      assertEquals(3, listsDecodedInSlots(working, 60, commons));
      assertEquals(3, listsDecodedInSlots(working, 60, commons));
    }
  }

  /** A ninth list, and the bytes beyond the limit, start anew; every answer stays right. */
  @Test
  void aPageUnderModificationKeepsFewLists() {
    final List<int[]> nine = new ArrayList<>();
    for (int common = 0; common < SlottedCommonLists.MOST_LISTS + 1; common++) {
      nine.add(ascending(common + 1, 100 + common));
    }
    final List<int[]> large = List.of(ascending(1, 7_000), ascending(2, 7_000), ascending(3, 7_000));
    final List<int[]> tooLarge = List.of(ascending(1, 17_000), ascending(2, 100));
    for (final List<int[]> commons : List.of(nine, large, tooLarge)) {
      try (KeyValueLeafPage page = read(UNSALTED, image(36, commons).bytes());
          KeyValueLeafPage working = inSlots(page)) {
        final long frame = working.getSlottedPage().byteSize();
        assertEquals(frame, working.getActualMemorySize());
        for (int round = 0; round < 2; round++) {
          listsDecodedInSlots(working, 36, commons);
          final long kept = working.nonFrameRetainedBytes();
          assertTrue(kept > 0 && kept <= LIMIT, kept + " bytes are kept");
          assertEquals(frame + kept, working.getActualMemorySize());
        }
      }
    }
  }

  /** A list that takes the whole of the limit is kept, and none that takes more. */
  @Test
  void aPageUnderModificationKeepsAListUpToTheLimit() {
    int atTheLimit = 0;
    int beyondIt = 0;
    for (int own = 0; own < 4; own++) {
      final int[] start = Arrays.copyOf(new int[] {1, 90, 101, 230}, 1 + own);
      for (int count = 16_250; count < 16_380; count++) {
        final int[] common = IntStream.concat(Arrays.stream(start), Arrays.stream(ascending(1_000, count))).toArray();
        final int bytes =
            LIST_BYTES + 4 * common.length + NodeHistoryImage.packed(common).length + RevisionListCodec.SLACK;
        if (bytes < LIMIT || bytes > LIMIT + 4) {
          continue;
        }
        try (KeyValueLeafPage page = read(UNSALTED, image(2, List.of(common)).bytes());
            KeyValueLeafPage working = inSlots(page)) {
          for (int slot = 0; slot < 2; slot++) {
            assertArrayEquals(revisions(slot, List.of(common)), assertInstanceOf(RevisionReferencesNode.class,
                working.readLongNodeHistory(PAGE_KEY * NodeHistoryPageFixture.SLOTS + slot)).getRevisions());
          }
          if (bytes == LIMIT) {
            atTheLimit++;
            assertEquals(LIMIT, working.nonFrameRetainedBytes());
          } else {
            beyondIt++;
            assertEquals(0, working.nonFrameRetainedBytes(), bytes + " bytes are beyond the limit");
          }
        }
      }
    }
    assertTrue(atTheLimit > 0 && beyondIt > 0, "fixture: lists at the limit and beyond it");
  }

  /** The limit contains the stored bytes of the lists; the list that ends at it is kept as well. */
  @Test
  void theListsOfAPageUnderModificationMayReachTheLimit() {
    final int[] first = ascending(1, 8_000);
    final SlottedCommonLists one = with(SlottedCommonLists.NONE, first);
    assertEquals(LIST_BYTES + 4 * first.length + NodeHistoryImage.packed(first).length + RevisionListCodec.SLACK,
        one.bytes());
    boolean reached = false;
    for (int own = 0; own < 4; own++) {
      // Each change at another distance takes a byte more, so one of these lists ends at the limit.
      final int[] start = Arrays.copyOf(new int[] {1, 90, 101, 230}, 1 + own);
      for (int count = 8_300; count < 8_400 && !reached; count++) {
        final int[] second = IntStream.concat(Arrays.stream(start), Arrays.stream(ascending(1_000, count))).toArray();
        final int bytes =
            LIST_BYTES + 4 * second.length + NodeHistoryImage.packed(second).length + RevisionListCodec.SLACK;
        if (one.bytes() + bytes == LIMIT) {
          reached = true;
          assertEquals(LIMIT, with(one, second).bytes(), "both are kept");
          final int[] longer = Arrays.copyOf(second, second.length + 1);
          longer[second.length] = second[second.length - 1] + 2;
          final SlottedCommonLists alone = with(one, longer);
          assertTrue(alone.bytes() < LIMIT - one.bytes() + 16, "the first is gone");
          assertArrayEquals(longer, alone.newest());
        }
      }
    }
    assertTrue(reached, "fixture: a list that ends at the limit");
  }

  private static SlottedCommonLists with(final SlottedCommonLists lists, final int[] list) {
    final byte[] packed = NodeHistoryImage.packed(list);
    return requireNonNull(lists.with(MemorySegment.ofArray(packed), 0, packed.length));
  }

  @Test
  void onlyLongListsAreReadFromASlotThisWay() {
    final List<int[]> commons = List.of(ascending(1, 300));
    final long firstKey = PAGE_KEY * NodeHistoryPageFixture.SLOTS;
    final Object[] entries = {new int[] {4, 5}, NodeHistoryImage.REMOVED, ascending(1, 300)};
    try (KeyValueLeafPage page = read(UNSALTED, image(5, commons).bytes());
        KeyValueLeafPage working = inSlots(page);
        KeyValueLeafPage plain = read(UNSALTED, NodeHistoryImage
                                                                .of(PAGE_KEY, 300_000, 0,
                                                                    Arrays.copyOf(entries,
                                                                        NodeHistoryPageFixture.SLOTS),
                                                                    new TreeMap<>())
                                                                .bytes());
        KeyValueLeafPage others = inSlots(plain)) {
      assertNull(working.readLongNodeHistory(firstKey + 5), "no entry");
      assertNull(page.readLongNodeHistory(firstKey), "an encoded page");
      assertNull(others.readLongNodeHistory(firstKey), "a short list");
      assertNull(others.readLongNodeHistory(firstKey + 1), "a removed node");
      assertArrayEquals(ascending(1, 300),
          assertInstanceOf(RevisionReferencesNode.class, others.readLongNodeHistory(firstKey + 2)).getRevisions());
      assertEquals(0, others.nonFrameRetainedBytes(), "a list of its own is not kept");
    }
  }

  /** What is no history is left to the general way, which refuses it. */
  @Test
  void aDamagedCommonListInASlotIsNotReadThisWay() {
    final List<int[]> commons = List.of(ascending(1, 300), ascending(2, 200));
    try (KeyValueLeafPage page = read(UNSALTED, image(4, commons).bytes()); KeyValueLeafPage working = inSlots(page)) {
      final MemorySegment frame = working.getSlottedPage();
      final long firstKey = PAGE_KEY * NodeHistoryPageFixture.SLOTS;
      final int ownAt = NodeHistoryFrame.REVISIONS_IMAGE_HEADER + Short.BYTES;
      final long first = PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(frame, 0)) + ownAt;
      final int ownBytes = frame.get(ValueLayout.JAVA_SHORT_UNALIGNED, first - Short.BYTES);
      frame.set(ValueLayout.JAVA_BYTE, first + ownBytes, (byte) 0);
      assertNull(working.readLongNodeHistory(firstKey), "a common list without a revision");
      final long second = PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(frame, 1)) + ownAt;
      frame.set(ValueLayout.JAVA_BYTE, second, (byte) 0);
      assertNull(working.readLongNodeHistory(firstKey + 1), "an own part without a revision");
      assertArrayEquals(revisions(2, commons),
          assertInstanceOf(RevisionReferencesNode.class, working.readLongNodeHistory(firstKey + 2)).getRevisions());
    }
  }
}
