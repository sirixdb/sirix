/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.exception.SirixIOException;
import io.sirix.node.DeletedNode;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.spec.Verifies;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static io.sirix.page.NodeHistoryImage.REMOVED;
import static io.sirix.page.NodeHistoryPageFixture.SLOTS;
import static io.sirix.page.NodeHistoryPageFixture.UNSALTED;
import static io.sirix.page.NodeHistoryPageFixture.read;
import static io.sirix.page.NodeHistoryPageFixture.wide;
import static io.sirix.page.NodeHistoryPageFixture.workingPage;
import static io.sirix.page.NodeHistoryPageFixture.write;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * FMT-243: the slotted page that takes the entries of an encoded one is as small as they allow,
 * only an entry without room goes to an overflow page, and nothing of a replaced entry stays.
 */
@Isolated("counts the memory frames of the process")
@Verifies("FMT-243")
final class NodeHistoryIntoSlotsConformanceTest {

  private static final long PAGE_KEY = 3;

  private static final int LONGEST_IMAGE = 1023;

  private static ResourceConfiguration config(final boolean deweyIds) {
    return ResourceConfiguration.newBuilder("history").saltRecordPages(false).useDeweyIDs(deweyIds).build();
  }

  private static KeyValueLeafPage encoded(final ResourceConfiguration config, final Object[] entries) {
    return read(config, NodeHistoryImage.of(PAGE_KEY, 12, 0, entries, new TreeMap<>()).bytes());
  }

  /** The bytes of a packed list in a slot: its kind, its form, its length and the packed gaps. */
  private static int imageLength(final int[] list) {
    return NodeHistoryFrame.REVISIONS_IMAGE_HEADER + NodeHistoryImage.packed(list).length;
  }

  private static Object entryOf(final ResourceConfiguration config, final KeyValueLeafPage page, final int slot) {
    final long key = PAGE_KEY * SLOTS + slot;
    final PageReference reference = page.getPageReference(key);
    final MemorySegment image = reference == null
        ? page.getSlot(slot)
        : ((OverflowPage) reference.getPage()).getData();
    final var dataRecord = config.recordPersister.deserialize(new MemorySegmentBytesIn(image), key, null, config);
    return dataRecord instanceof DeletedNode
        ? REMOVED
        : assertInstanceOf(RevisionReferencesNode.class, dataRecord).getRevisions();
  }

  private static void assertSays(final ResourceConfiguration config, final Object[] entries,
      final KeyValueLeafPage page) {
    for (int slot = 0; slot < SLOTS; slot++) {
      if (entries[slot] == null) {
        assertFalse(page.hasSlot(slot), "slot " + slot);
      } else if (entries[slot] == REMOVED) {
        assertEquals(REMOVED, entryOf(config, page, slot), "slot " + slot);
      } else {
        assertArrayEquals((int[]) entries[slot], (int[]) entryOf(config, page, slot), "slot " + slot);
      }
    }
  }

  /**
   * Entries whose images fill a frame to the last byte stay in it. One byte more takes the next
   * frame, or an overflow page when there is no larger one.
   */
  @ParameterizedTest
  @CsvSource({"64, 0", "64, 1", "128, 0", "128, 1", "256, 0", "256, 1"})
  void aFrameIsFilledToItsLastByte(final int kibibytes, final int beyond) {
    final int capacity = kibibytes * 1024;
    final int[] large = wide(1, 390);
    final int[] small = {2, 4};
    final int smallLength = NodeHistoryFrame.REVISIONS_IMAGE_HEADER + small.length * Integer.BYTES;
    int room = capacity - PageLayout.HEAP_START;
    final Object[] entries = new Object[SLOTS];
    int slot = 5;
    for (; room >= imageLength(large); room -= imageLength(large)) {
      entries[slot++] = large;
    }
    for (; room >= smallLength; room -= smallLength) {
      entries[slot++] = small;
    }
    Arrays.fill(entries, slot, slot + room + beyond, REMOVED); // an image of one byte
    try (KeyValueLeafPage page = encoded(UNSALTED, entries);
        KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 12)) {
      working.copyNodeHistoryRuns(page, page.getSlotBitmap());
      final boolean largest = capacity == KeyValueLeafPage.MAX_SLOTTED_PAGE_CAPACITY;
      assertEquals(beyond == 0 || largest
          ? capacity
          : 2 * capacity, working.getSlottedPage().byteSize(), "the frame");
      assertEquals(largest
          ? beyond
          : 0, working.getReferencesMap().size(), "entries in overflow pages");
      assertEquals(capacity - PageLayout.HEAP_START + (largest
          ? 0
          : beyond), PageLayout.getHeapUsed(working.getSlottedPage()));
      assertSays(UNSALTED, entries, working);
    }
  }

  /** MEM-204: an entry that takes a slot releases what the slot kept of an overflow page. */
  @Test
  @Verifies("MEM-204")
  void anEntryReleasesTheOverflowPageOfItsSlot() {
    final Object[] entries = new Object[SLOTS];
    Arrays.fill(entries, 60, 70, new int[] {2, 4});
    try (KeyValueLeafPage page = encoded(UNSALTED, entries);
        KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 12)) {
      final PageReference[] references = new PageReference[12];
      final OverflowPage[] payloads = new OverflowPage[references.length];
      for (int at = 0; at < references.length; at++) {
        final long key = PAGE_KEY * SLOTS + 59 + at;
        references[at] = new PageReference().setKey(at);
        payloads[at] = new OverflowPage(new byte[32]);
        working.setPageReference(key, references[at]);
        StoredOverflowPages.GLOBAL.retain(references[at], payloads[at], working, key, 1, 1);
        assertSame(payloads[at], references[at].getPage());
      }
      working.copyNodeHistoryRuns(page, page.getSlotBitmap());
      for (int at = 0; at < references.length; at++) {
        final long key = PAGE_KEY * SLOTS + 59 + at;
        final boolean replaced = entries[59 + at] != null;
        assertSame(replaced
            ? null
            : payloads[at], references[at].getPage(), "slot " + (59 + at));
        assertSame(replaced
            ? null
            : references[at], working.getPageReference(key), "slot " + (59 + at));
      }
    }
  }

  /**
   * The longest image of a slot has 1,023 bytes, those for a Dewey ID among them. A list of a stored
   * page is at most as long as that without a Dewey ID.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void anImageThatFillsASlotStaysInThePage(final boolean deweyIds) {
    final int longest = LONGEST_IMAGE - (deweyIds
        ? PageLayout.DEWEY_ID_TRAILER_SIZE
        : 0);
    final Object[] entries = new Object[SLOTS];
    // A list grows by two or three bytes, and by none or one with a smaller first revision.
    for (int length = 300; length < 420; length++) {
      for (final int first : new int[] {1, 1 << 8, 1 << 15}) {
        final int[] list = wide(first, length);
        if (imageLength(list) == longest) {
          entries[7] = list;
        } else if (deweyIds && imageLength(list) == longest + 1) {
          entries[9] = list;
        }
      }
    }
    assertNotNull(entries[7], "fixture: a list at the limit");
    assertEquals(deweyIds, entries[9] != null, "fixture: a list one byte beyond it");
    final ResourceConfiguration config = config(deweyIds);
    try (KeyValueLeafPage page = encoded(config, entries);
        KeyValueLeafPage working = workingPage(config, PAGE_KEY, 12)) {
      working.copyNodeHistoryRuns(page, page.getSlotBitmap());
      assertEquals(deweyIds
          ? Set.of(PAGE_KEY * SLOTS + 9)
          : Set.of(), working.getReferencesMap().keySet());
      assertEquals(LONGEST_IMAGE, PageLayout.getHeapUsed(working.getSlottedPage()));
      assertSays(config, entries, working);
    }
  }

  /**
   * An entry that takes the place of one in an overflow page leaves nothing of it; its neighbours
   * stay.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void anEntryReplacesOneInAnOverflowPage(final boolean deweyIds) {
    final ResourceConfiguration config = config(deweyIds);
    final Object[] before = new Object[SLOTS];
    before[70] = wide(1, 900);
    before[71] = wide(2, 900);
    before[72] = new int[] {3, 9};
    before[73] = new int[] {4, 9};
    final Object[] entries = new Object[SLOTS];
    entries[70] = new int[] {5, 6};
    entries[72] = new int[] {5, 6, 7};
    final Object[] expected = before.clone();
    expected[70] = entries[70];
    expected[72] = entries[72];
    try (KeyValueLeafPage page = encoded(config, entries);
        KeyValueLeafPage working = workingPage(config, PAGE_KEY, 12, before, false)) {
      write(config, working); // which moves the long lists to overflow pages
      assertEquals(2, working.getReferencesMap().size(), "fixture");
      assertEquals(deweyIds, working.hasSideSlot(70), "fixture: the place of a Dewey ID beside the heap");
      working.copyNodeHistoryRuns(page, page.getSlotBitmap());
      assertEquals(Set.of(PAGE_KEY * SLOTS + 71), working.getReferencesMap().keySet());
      assertFalse(working.hasSideSlot(70));
      assertEquals(deweyIds, working.hasSideSlot(71));
      int used = 0;
      for (final int slot : new int[] {70, 72, 73}) {
        used += PageLayout.getDirDataLength(working.getSlottedPage(), slot);
      }
      assertEquals(used, PageLayout.getHeapUsed(working.getSlottedPage()));
      assertEquals(3, PageLayout.getPopulatedCount(working.getSlottedPage()));
      assertSays(config, expected, working);
    }
  }

  /** The page knows the last slot that it took. */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 63, 64, 100, 127, 128, 1023})
  void thePageKnowsTheLastSlotItTook(final int last) {
    final Object[] entries = new Object[SLOTS];
    Arrays.fill(entries, last / 2, last + 1, new int[] {5, 6});
    try (KeyValueLeafPage page = encoded(UNSALTED, entries);
        KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 12)) {
      working.copyNodeHistoryRuns(page, page.getSlotBitmap());
      assertEquals(last, working.getLastSlotIndex());
    }
  }

  /** A merge beyond the largest frame that meets a damaged list gives its memory back. */
  @Test
  void aMergeThatFailsKeepsNoFrame() {
    final Object[][] fragments = new Object[2][SLOTS];
    for (int slot = 0; slot < 500; slot++) {
      fragments[slot / 250][slot] = wide(slot, 390);
    }
    try (KeyValueLeafPage newer = encoded(UNSALTED, fragments[0]);
        KeyValueLeafPage older = encoded(UNSALTED, fragments[1])) {
      final MemorySegment frame = older.getSlottedPage();
      for (int list = 0; list < NodeHistoryFrame.longLists(frame); list++) {
        final int at = (int) NodeHistoryFrame.longListRange(frame, list);
        frame.set(ValueLayout.JAVA_BYTE, at, (byte) 0);
      }
      final long before = framesInUse();
      final var listValue = List.of(newer, older);
      assertThrows(SirixIOException.class, () -> KeyValueLeafPage.mergeNodeHistory(listValue, 13));
      assertEquals(before, framesInUse());
    }
  }

  private static long framesInUse() {
    final FrameSlotAllocator allocator = (FrameSlotAllocator) Allocators.getInstance();
    long frames = 0;
    for (int size = 0; size < FrameSlotAllocator.SIZE_CLASSES.length; size++) {
      frames += allocator.liveSlotCount(size);
    }
    return frames;
  }
}
