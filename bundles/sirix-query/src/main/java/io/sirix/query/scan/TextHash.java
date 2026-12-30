/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import it.unimi.dsi.fastutil.HashCommon;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/**
 * A number of 64 bits for a text, by which a scan counts different texts. It is the same for the same bytes, in an array or in the memory of a
 * page, so a text of a page need not be copied.
 *
 * <p>
 * Eight bytes are taken at a time. A step can be undone by who knows its eight bytes, so two texts of one length that differ in one step only have
 * different numbers. The last eight bytes are taken as they stand, also when some of them had their turn before, so nothing behind a text is read.
 */
final class TextHash {

  private static final ValueLayout.OfLong LONG = ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
  private static final ValueLayout.OfInt INT = ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle LONGS = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
  private static final VarHandle INTS = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
  private static final long FACTOR = 0x9E37_79B9_7F4A_7C15L;

  private TextHash() {}

  /** The number of the text at a place of a page. */
  static long of(final MemorySegment memory, final long at, final int length) {
    long hash = length * FACTOR;
    if (length < Long.BYTES) {
      return length == 0
          ? hash
          : step(hash, length < Integer.BYTES
              ? few(memory.get(ValueLayout.JAVA_BYTE, at), memory.get(ValueLayout.JAVA_BYTE, at + (length >>> 1)),
                  memory.get(ValueLayout.JAVA_BYTE, at + length - 1))
              : both(memory.get(INT, at), memory.get(INT, at + length - Integer.BYTES)));
    }
    final long end = at + length - Long.BYTES;
    for (long next = at; next < end; next += Long.BYTES) {
      hash = step(hash, memory.get(LONG, next));
    }
    return step(hash, memory.get(LONG, end));
  }

  /** The number of a text in an array. */
  static long of(final byte[] bytes, final int at, final int length) {
    long hash = length * FACTOR;
    if (length < Long.BYTES) {
      return length == 0
          ? hash
          : step(hash, length < Integer.BYTES
              ? few(bytes[at], bytes[at + (length >>> 1)], bytes[at + length - 1])
              : both((int) INTS.get(bytes, at), (int) INTS.get(bytes, at + length - Integer.BYTES)));
    }
    final int end = at + length - Long.BYTES;
    for (int next = at; next < end; next += Long.BYTES) {
      hash = step(hash, (long) LONGS.get(bytes, next));
    }
    return step(hash, (long) LONGS.get(bytes, end));
  }

  /** One to three bytes: the first, the middle and the last one are all of them. */
  private static long few(final byte first, final byte middle, final byte last) {
    return first & 0xFF | (middle & 0xFF) << 8 | (last & 0xFF) << 16;
  }

  private static long both(final int first, final int last) {
    return first & 0xFFFF_FFFFL | (long) last << 32;
  }

  /**
   * All bits of the number so far and of the next eight bytes go into all bits of the next number. With one multiplication the highest bit of a byte
   * went into two bits only, and that of a byte behind it could undo it.
   */
  private static long step(final long hash, final long word) {
    return HashCommon.murmurHash3(hash ^ word);
  }
}
