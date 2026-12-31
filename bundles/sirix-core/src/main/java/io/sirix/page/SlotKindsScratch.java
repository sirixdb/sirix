/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.BytesIn;
import io.sirix.page.pax.RegionTable;
import io.sirix.settings.Constants;

/**
 * Reads the slot directory from the front of a record page's encoded body without decoding the
 * body: the kinds of the values are there, and in no column (QRY-208). One per thread, reused for
 * each page.
 */
final class SlotKindsScratch {

  /** The region whose negative answer is worth nothing without the kinds. */
  private static final int SKETCH = RegionTable.maskOf(RegionTable.KIND_STRING_DICT_SKETCH);

  /**
   * The body codec that can be decoded from its front; pages of the others have their kinds unknown.
   */
  private static final int CODEC_LZ77 = 3;

  private static final int MAX_DIRECTORY_BYTES = Constants.NDP_NODE_COUNT * PageLayout.COMPACT_DIR_ENTRY_SIZE;

  /**
   * Encoded bytes that always suffice for a directory: literals are the least dense form, with one
   * byte of length for 255 of them, and a page has few literal runs shorter than a match.
   */
  private static final int WINDOW_BYTES = MAX_DIRECTORY_BYTES + MAX_DIRECTORY_BYTES / 8;

  private static final ThreadLocal<SlotKindsScratch> LOCAL = ThreadLocal.withInitial(SlotKindsScratch::new);

  private final byte[] window = new byte[WINDOW_BYTES];
  private final byte[] directory = new byte[MAX_DIRECTORY_BYTES];

  /** Slots described by {@link #directory}, or {@code -1} if it holds nothing. */
  private int slots;

  private SlotKindsScratch() {}

  static SlotKindsScratch get() {
    return LOCAL.get();
  }

  /** Whether a read of these regions needs the kinds of the values as well. */
  static boolean isNeededFor(final int regionKindMask) {
    return (regionKindMask & SKETCH) != 0;
  }

  /** The kinds of this page are not to be had; forget those of the page before. */
  void clear() {
    slots = -1;
  }

  /**
   * Take the directory of a body, in place of what is known of the page before.
   *
   * @param source at the first encoded byte; it may end before the body does, and is left anywhere
   * @param encodedBytes length of the encoded body
   * @param codec its codec
   * @param populatedSlots the page's slots
   */
  void read(final BytesIn<?> source, final int encodedBytes, final int codec, final int populatedSlots) {
    slots = -1;
    if (codec != CODEC_LZ77 || populatedSlots < 0 || populatedSlots > Constants.NDP_NODE_COUNT) {
      return;
    }
    final int bytes = (int) Math.max(0, Math.min(Math.min(encodedBytes, window.length), source.remaining()));
    source.read(window, 0, bytes);
    if (SirixLZ77Codec.decodePrefix(window, bytes, directory, populatedSlots * PageLayout.COMPACT_DIR_ENTRY_SIZE)) {
      slots = populatedSlots;
    }
  }

  /** Take the kinds of a page in memory. */
  void read(final KeyValueLeafPage page) {
    slots = page.slotKindsInto(directory);
  }

  /** Give the kinds to the regions of the same page, if they are known, and forget them. */
  void noteIn(final RegionTable regions) {
    if (slots >= 0) {
      regions.noteValueKinds(directory, slots);
      slots = -1;
    }
  }
}
