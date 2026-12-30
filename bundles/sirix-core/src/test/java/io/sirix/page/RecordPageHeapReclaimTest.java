package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.index.IndexType;
import io.sirix.node.DeletedNode;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.delegates.NodeDelegate;
import io.sirix.node.json.JsonDocumentRootNode;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TXN-314: when a full record page moves its records, and what it leaves behind. */
@Verifies("TXN-314")
final class RecordPageHeapReclaimTest {

  private static final int FRAME = 256 * 1024;
  private static final int EIGHTH = FRAME / 8;
  private static final int LARGEST_FRAME_CLASS = FrameSlotAllocator.indexForSize(FRAME);

  private static final int REPLACED_SLOT = 5;
  private static final int FIRST_LIVE_SLOT = 6;
  private static final int PLACED_SLOT = Constants.NDP_NODE_COUNT - 1;

  private final ResourceConfiguration configuration = new ResourceConfiguration.Builder("reclaim").build();
  private FrameSlotAllocator frames;
  private KeyValueLeafPage page;

  @BeforeEach
  void setUp() {
    frames = (FrameSlotAllocator) Allocators.getInstance();
    frames.init(256L * 1024 * 1024);
    page = new KeyValueLeafPage(0L, IndexType.DOCUMENT, configuration, 1, null, null, false);
  }

  @AfterEach
  void tearDown() {
    page.close();
  }

  @ParameterizedTest
  @CsvSource({"32768, 2045, true", "32768, 0, true", "200000, 2045, true", "32767, 2045, false", "0, 0, false",
      "32768, 2046, false", "200000, 5000, false"})
  void aFullHeapWithAnEighthOfGarbageIsReclaimed(final int garbage, final int room, final boolean moves) {
    final int liveSlots = fill(garbage, room);
    final long frame = page.getSlottedPage().address();
    final int framesBefore = frames.liveSlotCount(LARGEST_FRAME_CLASS);
    final int liveBytes = PageLayout.getHeapUsed(page.getSlottedPage());

    page.setRecord(deleted(PLACED_SLOT));
    page.addReferences(configuration);

    assertEquals(moves, page.getSlottedPage().address() != frame);
    assertEquals(FRAME, page.getSlottedPage().byteSize());
    assertEquals(framesBefore, frames.liveSlotCount(LARGEST_FRAME_CLASS), "the page has one frame");
    assertLiveRecords(liveSlots);
    if (moves) {
      final int placed = PageLayout.getDirDataLength(page.getSlottedPage(), PLACED_SLOT);
      assertTrue(placed > 0);
      assertEquals(liveBytes + placed, PageLayout.getHeapUsed(page.getSlottedPage()));
      assertEquals(liveBytes + placed, PageLayout.getHeapEnd(page.getSlottedPage()), "no garbage is left");
    }
  }

  @Test
  void aNodeOfThePageDoesNotStayBoundToTheFormerFrame() {
    final JsonDocumentRootNode root = new JsonDocumentRootNode(0L, 17L, 17L, 1L, 3L, LongHashFunction.xx3());
    try {
      page.setRecord(root);
      page.addReferences(configuration);
      assertTrue(root.isBound());
      final MemorySegment former = page.getSlottedPage();
      fill(EIGHTH, 0);
      page.records()[0] = root;
      if (!root.isBoundTo(page.getSlottedPage())) {
        root.bind(page.getSlottedPage(),
            PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(page.getSlottedPage(), 0)), 0L, 0);
      }
      final MemorySegment full = page.getSlottedPage();

      page.setRecord(deleted(PLACED_SLOT));
      page.addReferences(configuration);

      assertFalse(root.isBoundTo(full));
      assertFalse(root.isBoundTo(former));
      assertEquals(17L, root.getFirstChildKey());
      assertEquals(3L, root.getDescendantCount());
      assertTrue(PageLayout.isSlotPopulated(page.getSlottedPage(), 0));
    } finally {
      root.clearBinding();
    }
  }

  @Test
  void aDamagedDirectoryLeavesThePageAndItsFrameAsTheyWere() {
    fill(EIGHTH, 0);
    final MemorySegment frame = page.getSlottedPage();
    PageLayout.setDirEntry(frame, FIRST_LIVE_SLOT, FRAME, 500, 0);
    final byte[] before = frame.toArray(ValueLayout.JAVA_BYTE);
    final int framesBefore = frames.liveSlotCount(LARGEST_FRAME_CLASS);

    page.setRecord(deleted(PLACED_SLOT));
    assertThrows(IndexOutOfBoundsException.class, () -> page.addReferences(configuration));

    assertEquals(frame.address(), page.getSlottedPage().address());
    assertArrayEquals(before, page.getSlottedPage().toArray(ValueLayout.JAVA_BYTE));
    assertEquals(framesBefore, frames.liveSlotCount(LARGEST_FRAME_CLASS), "the frame that was not used goes back");
  }

  /**
   * Fill the heap up to {@code room} bytes: first {@code garbage} bytes that one slot leaves behind,
   * then live records.
   *
   * @return the number of live records
   */
  private int fill(final int garbage, final int room) {
    int left = garbage;
    while (left > 0) {
      final int length = Math.min(left, 1_000);
      write(REPLACED_SLOT, length);
      left -= length;
    }
    write(REPLACED_SLOT, 0);
    int slot = FIRST_LIVE_SLOT;
    int end = PageLayout.getHeapEnd(page.getSlottedPage());
    while (end < FRAME - PageLayout.HEAP_START - room) {
      final int length = Math.min(500, FRAME - PageLayout.HEAP_START - room - end);
      write(slot++, length);
      end += length;
    }
    assertEquals(garbage, end - PageLayout.getHeapUsed(page.getSlottedPage()));
    assertEquals(FRAME, page.getSlottedPage().byteSize());
    return slot - FIRST_LIVE_SLOT;
  }

  private void write(final int slot, final int length) {
    final long offset = page.prepareHeapForDirectWriteOrOverflow(length, 0);
    assertNotEquals(KeyValueLeafPage.DIRECT_WRITE_OVERFLOW, offset);
    page.getSlottedPage().asSlice(offset, length).fill((byte) slot);
    page.completeDirectWrite(0, slot, slot, length, null);
  }

  private void assertLiveRecords(final int count) {
    final MemorySegment frame = page.getSlottedPage();
    for (int slot = FIRST_LIVE_SLOT; slot < FIRST_LIVE_SLOT + count; slot++) {
      final int length = PageLayout.getDirDataLength(frame, slot);
      final byte[] expected = new byte[length];
      Arrays.fill(expected, (byte) slot);
      assertTrue(length > 0 && length <= 500);
      assertArrayEquals(expected,
          frame.asSlice(PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(frame, slot)), length)
               .toArray(ValueLayout.JAVA_BYTE),
          "slot " + slot);
    }
  }

  private static DeletedNode deleted(final int slot) {
    return new DeletedNode(new NodeDelegate(slot, -1, null, -1, 1, (SirixDeweyID) null));
  }
}
