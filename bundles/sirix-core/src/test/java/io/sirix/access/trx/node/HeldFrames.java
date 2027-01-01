/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.cache.FrameSlotAllocator;

/** What the page pool has handed out and not got back. */
public final class HeldFrames {

  /** The frame classes of the pool: 4 KiB and each following one twice as large. */
  private static final int CLASSES = 7;
  private static final int SMALLEST_SHIFT = 12;

  private HeldFrames() {}

  /** @return the bytes of all frames in use; take it with empty caches */
  public static long bytes() {
    final FrameSlotAllocator pool = FrameSlotAllocator.getInstance();
    long bytes = 0;
    if (pool.isInitialized()) {
      for (int i = 0; i < CLASSES; i++) {
        bytes += (long) pool.liveSlotCount(i) << (SMALLEST_SHIFT + i);
      }
    }
    return bytes;
  }
}
