/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * MEM-103 slot relief asks a cached page whether evicting it recycles a frame of the requesting
 * class. By default a page's weight is its one frame: it holds exactly the class that serves its
 * weight, and a page that weighs nothing, or more than the largest class, holds no frame.
 */
final class CacheablePageTest {

  private static CacheablePage weighing(final long bytes) {
    final CacheablePage page = mock(CacheablePage.class, Answers.CALLS_REAL_METHODS);
    when(page.getActualMemorySize()).thenReturn(bytes);
    return page;
  }

  private static int classesHeld(final CacheablePage page) {
    int held = 0;
    for (int classIdx = 0; classIdx < FrameSlotAllocator.SIZE_CLASSES.length; classIdx++) {
      if (page.holdsFrameOfClass(classIdx)) {
        held++;
      }
    }
    return held;
  }

  @Test
  @DisplayName("MEM-103: a page holds exactly the size class serving its weight")
  void aPageHoldsTheClassOfItsWeight() {
    for (int classIdx = 0; classIdx < FrameSlotAllocator.SIZE_CLASSES.length; classIdx++) {
      final CacheablePage page = weighing(FrameSlotAllocator.SIZE_CLASSES[classIdx]);
      assertEquals(1, classesHeld(page), "class " + classIdx);
      assertTrue(page.holdsFrameOfClass(classIdx), "class " + classIdx);
    }
  }

  @Test
  @DisplayName("MEM-103: a weightless page and one beyond the largest class hold no frame")
  void weightlessAndOversizedPagesHoldNoFrame() {
    assertFalse(weighing(0L).holdsFrameOfClass(0), "nothing to recycle");
    assertEquals(0, classesHeld(weighing(0L)));
    assertEquals(0, classesHeld(weighing(FrameSlotAllocator.SIZE_CLASSES[6] + 1L)));
  }
}
