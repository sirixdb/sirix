/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.LE;
import io.sirix.page.pax.HeapBits;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

/** Bytes that grow, written from front to back. The array is kept for the next page. */
final class RowBytes {

  private static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  byte[] bytes;
  int size;

  RowBytes(final int bytes) {
    this.bytes = new byte[bytes];
  }

  /** Make room for {@code more} bytes, and 8 more so that a whole word may be stored. */
  void reserve(final long more) {
    final long needed = size + more + Long.BYTES;
    if (needed > bytes.length) {
      bytes = Arrays.copyOf(bytes, Math.toIntExact(Math.max(needed, 2L * bytes.length)));
    }
  }

  /** Append the low {@code count} bytes of a value, 0 to 8. The caller has made room. */
  void append(final long value, final int count) {
    LONG_LE.set(bytes, size, value);
    size += count;
  }

  /** Eight bytes, the lowest first. */
  static long longAt(final byte[] bytes, final int offset) {
    return (long) LONG_LE.get(bytes, offset);
  }

  /** Overwrite the low {@code count} bytes of a value, 1 to 8, in front of the end. */
  void set(final int offset, final long value, final int count) {
    long rest = value;
    for (int i = 0; i < count; i++, rest >>>= Byte.SIZE) {
      bytes[offset + i] = (byte) rest;
    }
  }

  /** Append a lane. The caller has made room. */
  void appendLane(final long[] values, final int from, final int count, final int width) {
    size = HeapBits.pack(bytes, size, values, from, count, 0, width);
  }

  void appendText(final MemorySegment source, final long offset, final int length) {
    MemorySegment.copy(source, ValueLayout.JAVA_BYTE, offset, bytes, size, length);
    size += length;
  }

  /** Append bytes that another buffer has. The caller has made room. */
  void appendBytes(final byte[] source, final int from, final int count) {
    System.arraycopy(source, from, bytes, size, count);
    size += count;
  }

  /** A hash of a text. */
  static long hash(final MemorySegment source, final long offset, final int length) {
    long hash = length * 0x9E37_79B9_7F4A_7C15L;
    int at = 0;
    for (; at <= length - Long.BYTES; at += Long.BYTES) {
      hash = mix(hash ^ source.get(LE.LONG, offset + at));
    }
    long rest = 0;
    for (; at < length; at++) {
      rest = rest << Byte.SIZE | source.get(ValueLayout.JAVA_BYTE, offset + at) & 0xFF;
    }
    hash = mix(hash ^ rest);
    return hash ^ hash >>> 17;
  }

  private static long mix(final long value) {
    final long product = value * 0x9FB2_1C65_1E98_DF25L;
    return product ^ product >>> 32;
  }

  static boolean isEqual(final MemorySegment source, final long one, final long other, final int length) {
    return MemorySegment.mismatch(source, one, one + length, source, other, other + length) < 0;
  }
}
