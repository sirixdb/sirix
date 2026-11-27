/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.index.IndexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

import static io.sirix.cache.MemorySegmentAllocator.SIXTYFOUR_KB;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * MEM-103 slot relief asks a cached page whether evicting it recycles a frame of the requesting size
 * class. For a {@link KeyValueLeafPage} that frame is its slotted page, whatever else its weight
 * counts: exactly the slotted page's class answers yes, and a page without a slotted page holds no
 * frame.
 */
final class KeyValueLeafPageFrameClassTest {

  private KeyValueLeafPage page;
  private Arena arena;

  @BeforeEach
  @SuppressWarnings("MustBeClosedChecker") // fixture-scoped arena, closed in teardown
  void setUp() {
    arena = Arena.ofConfined();
    page = new KeyValueLeafPage(1L, IndexType.DOCUMENT, new ResourceConfiguration.Builder("testResource").build(), 1,
        arena.allocate(SIXTYFOUR_KB), null);
  }

  @AfterEach
  void tearDown() {
    if (page != null) {
      page.close();
    }
    if (arena != null) {
      arena.close();
    }
  }

  @Test
  @DisplayName("MEM-103: a page holds a frame of exactly its slotted page's size class")
  void thePageHoldsExactlyTheSlottedPagesClass() {
    page.setSlot(new byte[] {1, 2, 3, 4}, 0);
    final MemorySegment slotted = page.getSlottedPage();
    assertNotNull(slotted, "writing a slot materializes the slotted page");
    final int expected = FrameSlotAllocator.indexForSize(slotted.byteSize());
    int holding = 0;
    for (int classIdx = 0; classIdx < FrameSlotAllocator.SIZE_CLASSES.length; classIdx++) {
      if (page.holdsFrameOfClass(classIdx)) {
        assertEquals(expected, classIdx, "only the slotted page's class");
        holding++;
      }
    }
    assertEquals(1, holding, "the page holds exactly one frame class");
  }

  @Test
  @DisplayName("MEM-103: a closed page holds no frame")
  void aClosedPageHoldsNoFrame() {
    page.setSlot(new byte[] {1, 2, 3, 4}, 0);
    page.close();
    for (int classIdx = 0; classIdx < FrameSlotAllocator.SIZE_CLASSES.length; classIdx++) {
      assertFalse(page.holdsFrameOfClass(classIdx), "class " + classIdx);
    }
    page = null;
  }
}
