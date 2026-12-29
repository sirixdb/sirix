/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import java.util.Arrays;

/** Arrays that a thread keeps for the next page. */
public final class ScratchBytes {

  private ScratchBytes() {}

  /**
   * An array with room for {@code needed} bytes: the one given if it is large enough, otherwise a new one of at
   * least twice its size that has its content.
   */
  public static byte[] withRoom(final byte[] bytes, final int needed) {
    return bytes.length >= needed
        ? bytes
        : Arrays.copyOf(bytes, Math.max(needed, 2 * bytes.length));
  }
}
