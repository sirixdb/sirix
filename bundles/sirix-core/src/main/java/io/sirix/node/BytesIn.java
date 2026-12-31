package io.sirix.node;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigInteger;
import java.util.Objects;

/**
 * Custom BytesIn interface for reading data from various sources. This interface replaces the
 * Chronicle Bytes dependency and provides a clean abstraction for reading serialized data.
 * 
 * @param <T> the underlying data source type
 */
public interface BytesIn<T> {

  /**
   * Read an integer value.
   * 
   * @return the integer value
   */
  int readInt();

  /**
   * Read a long value.
   * 
   * @return the long value
   */
  long readLong();

  /**
   * Reads a little-endian unsigned integer stored in {@code width} bytes, from 1 to 8. The caller
   * validates the width once for a lane. A full-width load may overlap the following field but only
   * the requested bytes are consumed; at the end of the source use byte reads instead.
   */
  default long readUnsignedLong(final int width) {
    long value = 0;
    for (int i = 0; i < width; i++) {
      value |= (readByte() & 0xFFL) << (i * Byte.SIZE);
    }
    return value;
  }

  /**
   * Read a byte value.
   * 
   * @return the byte value
   */
  byte readByte();

  /**
   * Read a boolean value.
   * 
   * @return the boolean value
   */
  boolean readBoolean();

  /**
   * Read a double value.
   * 
   * @return the double value
   */
  double readDouble();

  /**
   * Read a float value.
   * 
   * @return the float value
   */
  float readFloat();

  /**
   * Read a short value.
   * 
   * @return the short value
   */
  short readShort();

  /**
   * Read a BigInteger value.
   * 
   * @return the BigInteger value
   */
  BigInteger readBigInteger();

  /**
   * Read a UTF-8 string.
   * 
   * @return the string value, or null if the string is null
   */
  String readUtf8();

  /**
   * Read a variable-length long value using stop-bit encoding.
   * 
   * @return the long value
   */
  long readStopBit();

  /**
   * Read a byte array.
   *
   * @param bytes the byte array to fill
   */
  void read(byte[] bytes);

  /**
   * Read a portion of a byte array.
   *
   * @param bytes the byte array to fill
   * @param offset the offset in the array
   * @param length the number of bytes to read
   */
  void read(byte[] bytes, int offset, int length);

  /**
   * Read bytes into a memory segment.
   *
   * @param target the segment to write to
   * @param offset the offset in the segment
   * @param length the number of bytes to read
   */
  default void read(MemorySegment target, long offset, int length) {
    final byte[] bytes = new byte[length];
    read(bytes, 0, length);
    MemorySegment.copy(bytes, 0, target, ValueLayout.JAVA_BYTE, offset, length);
  }

  /**
   * Bulk-read {@code len} little-endian {@code int}s into {@code dst[off..off+len)}. Default scalar
   * loop exists so non-segment-backed sources still work; memory-segment sources override with a
   * single memcpy, which collapses per-field VarHandle dispatch into one native copy (20× faster on
   * hot deserialize paths).
   *
   * @param dst destination int[] (must be pre-sized by caller)
   * @param off starting index in {@code dst}
   * @param len number of ints to read
   */
  default void readInts(int[] dst, int off, int len) {
    for (int i = 0; i < len; i++) {
      dst[off + i] = readInt();
    }
  }

  /**
   * Bulk-read {@code len} little-endian {@code long}s into {@code dst[off..off+len)}. Default scalar
   * loop exists so non-segment-backed sources still work; memory-segment sources override with a
   * single native copy. Decoders that would otherwise call {@link #readLong()} in a loop use this so
   * their loop runs over a primitive array only, with no interface dispatch (and no receiver-type
   * guard) inside the loop.
   *
   * @param dst destination long[] (must be pre-sized by caller)
   * @param off starting index in {@code dst}
   * @param len number of longs to read
   */
  default void readLongs(long[] dst, int off, int len) {
    Objects.checkFromIndexSize(off, len, dst.length);
    for (int i = 0; i < len; i++) {
      dst[off + i] = readLong();
    }
  }

  /**
   * Get the current read position.
   * 
   * @return the current position
   */
  long position();

  /**
   * Set the current read position.
   * 
   * @param newPosition the new position
   */
  void position(long newPosition);

  /**
   * Skip forward by the specified number of bytes. This is equivalent to
   * {@code position(position() + bytes)} but may be more efficient.
   * 
   * @param bytes number of bytes to skip (must be non-negative)
   * @throws IllegalArgumentException if bytes is negative
   * @throws IndexOutOfBoundsException if skip would exceed the data bounds
   */
  void skip(long bytes);

  /**
   * Get the remaining bytes from current position.
   * 
   * @return the number of remaining bytes
   */
  long remaining();

  /**
   * Get the underlying data source.
   * 
   * @return the data source
   */
  T getSource();

  /**
   * Get the underlying data destination.
   * 
   * @return the data destination
   */
  T getUnderlying();

  /**
   * Get an InputStream view of this BytesIn.
   * 
   * @return an InputStream that reads from this BytesIn
   */
  java.io.InputStream inputStream();

  /**
   * Convert remaining data to byte array.
   * 
   * @return byte array containing remaining data
   */
  byte[] toByteArray();
}
