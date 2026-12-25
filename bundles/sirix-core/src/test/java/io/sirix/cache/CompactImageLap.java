/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.cache.CompactImagePool.Relief;

/**
 * One lap of the relief around a block class of the process-wide pool (MEM-304).
 *
 * <p>
 * The engine relieves a class only when all of its blocks are taken. A test that asks for a relief
 * while the shared pool still has free blocks leaves the few images it cached somewhere among them,
 * and one relief examines 32 blocks. What the requirement promises such a test is that one lap
 * reaches every image, wherever earlier tests left the ring.
 */
public final class CompactImageLap {

  private static final int EXAMINED_BLOCKS = 32;

  private CompactImageLap() {}

  /** The successive reliefs of class {@code classIndex} that examine every block of it. */
  public static int reliefs(final int classIndex) {
    return Math.ceilDiv(FrameSlotAllocator.getInstance().compactImages().blocksOfClass(classIndex), EXAMINED_BLOCKS);
  }

  /** Whether {@code relief} evicts an image of class {@code classIndex} within one lap. */
  public static boolean evictsOne(final Relief relief, final int classIndex) {
    for (int reliefs = reliefs(classIndex); reliefs > 0; reliefs--) {
      if (relief.evictOneImageOfClass(classIndex)) {
        return true;
      }
    }
    return false;
  }
}
