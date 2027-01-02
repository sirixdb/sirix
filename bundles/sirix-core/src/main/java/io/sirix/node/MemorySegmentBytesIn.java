package io.sirix.node;

import java.io.InputStream;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigInteger;

/**
 * A MemorySegment-based implementation of BytesIn.
 */
public class MemorySegmentBytesIn implements BytesIn<MemorySegment> {
  private MemorySegment memorySegment;
  private long position;

  public MemorySegmentBytesIn(MemorySegment initialSegment) {
    this.memorySegment = initialSegment;
    this.position = 0;
  }

  /**
   * Reset this BytesIn to read from a new segment at the given offset. This allows reusing the
   * instance without allocation.
   *
   * @param segment the new MemorySegment to read from
   * @param offset the starting offset within the segment
   */
  public void reset(MemorySegment segment, long offset) {
    this.memorySegment = segment;
    this.position = offset;
  }

  @Override
  public int readInt() {
    int value = SegmentAccess.getIntLE(memorySegment, position);
    position += Integer.BYTES;
    return value;
  }

  @Override
  public long readLong() {
    long value = SegmentAccess.getLongLE(memorySegment, position);
    position += Long.BYTES;
    return value;
  }

  @Override
  public long readUnsignedLong(final int width) {
    if (memorySegment.byteSize() - position >= Long.BYTES) {
      final long value = SegmentAccess.getLongLE(memorySegment, position);
      position += width;
      return value & (-1L >>> ((Long.BYTES - width) * Byte.SIZE));
    }
    return BytesIn.super.readUnsignedLong(width);
  }

  @Override
  public byte readByte() {
    byte value = SegmentAccess.getByte(memorySegment, position);
    position += Byte.BYTES;
    return value;
  }

  @Override
  public boolean readBoolean() {
    return readByte() != 0;
  }

  @Override
  public double readDouble() {
    double value = SegmentAccess.getDoubleLE(memorySegment, position);
    position += Double.BYTES;
    return value;
  }

  @Override
  public float readFloat() {
    float value = SegmentAccess.getFloatLE(memorySegment, position);
    position += Float.BYTES;
    return value;
  }

  @Override
  public short readShort() {
    short value = SegmentAccess.getShortLE(memorySegment, position);
    position += Short.BYTES;
    return value;
  }

  @Override
  public BigInteger readBigInteger() {
    int length = readInt();
    if (length <= 0 || length > remaining()) {
      throw new IllegalStateException("Invalid BigInteger length: " + length);
    }
    byte[] bytes = new byte[length];
    read(bytes);
    return new BigInteger(bytes);
  }

  @Override
  public String readUtf8() {
    int length = readInt();
    if (length == -1) {
      return null;
    }
    if (length < 0 || length > remaining()) {
      throw new IllegalStateException("Invalid string length: " + length);
    }
    byte[] bytes = new byte[length];
    read(bytes);
    return new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
  }

  @Override
  public long readStopBit() {
    long result = 0;
    int shift = 0;
    byte b;
    do {
      b = readByte();
      result |= (long) (b & 0x7F) << shift;
      shift += 7;
    } while ((b & 0x80) != 0);
    return result;
  }

  @Override
  public void read(byte[] bytes) {
    read(bytes, 0, bytes.length);
  }

  @Override
  public void read(byte[] bytes, int offset, int length) {
    // Bulk copy from MemorySegment to byte array (10-50x faster than byte-by-byte)
    MemorySegment.copy(memorySegment, ValueLayout.JAVA_BYTE, position, bytes, offset, length);
    position += length;
  }

  @Override
  public void read(MemorySegment target, long offset, int length) {
    MemorySegment.copy(memorySegment, position, target, offset, length);
    position += length;
  }

  @Override
  public void readInts(final int[] dst, final int off, final int len) {
    // One native copy vs {@code len} VarHandle reads — used by the compact-dir
    // rebuild in PageKind.deserializeSlottedPage (hot path at cold-cache scan).
    MemorySegment.copy(memorySegment, LE.INT, position, dst, off, len);
    position += (long) len * Integer.BYTES;
  }

  @Override
  public void readLongs(final long[] dst, final int off, final int len) {
    // One native copy vs {@code len} VarHandle reads — used by the HOT-leaf side-trailer
    // decoder in PageKind.deserializeSegmentRefs (hot path at cold-cache lookups).
    MemorySegment.copy(memorySegment, LE.LONG, position, dst, off, len);
    position += (long) len * Long.BYTES;
  }

  @Override
  public long position() {
    return position;
  }

  @Override
  public void position(long newPosition) {
    this.position = newPosition;
  }

  @Override
  public void skip(long bytes) {
    if (bytes < 0) {
      throw new IllegalArgumentException("Cannot skip negative bytes: " + bytes);
    }
    long newPosition = position + bytes;
    if (newPosition > memorySegment.byteSize()) {
      throw new IndexOutOfBoundsException(
          String.format("Skip would exceed segment bounds: position=%d, skip=%d, size=%d", position, bytes,
              memorySegment.byteSize()));
    }
    position = newPosition;
  }

  @Override
  public long remaining() {
    return memorySegment.byteSize() - position;
  }

  @Override
  public MemorySegment getSource() {
    return memorySegment;
  }

  @Override
  public MemorySegment getUnderlying() {
    // Return a slice starting at the current position
    return memorySegment.asSlice(position);
  }

  @Override
  public InputStream inputStream() {
    return new InputStream() {
      private long streamPosition = position;

      @Override
      public int read() {
        if (streamPosition >= memorySegment.byteSize()) {
          return -1;
        }
        byte value = SegmentAccess.getByte(memorySegment, streamPosition);
        streamPosition++;
        return value & 0xFF;
      }

      @Override
      public int read(byte[] b, int off, int len) {
        long remaining = memorySegment.byteSize() - streamPosition;
        if (remaining <= 0) {
          return -1;
        }
        int toRead = Math.min(len, (int) remaining);
        // Bulk copy instead of byte-by-byte loop
        MemorySegment.copy(memorySegment, ValueLayout.JAVA_BYTE, streamPosition, b, off, toRead);
        streamPosition += toRead;
        return toRead;
      }
    };
  }

  @Override
  public byte[] toByteArray() {
    long remainingBytes = remaining();
    if (remainingBytes > Integer.MAX_VALUE) {
      throw new IllegalStateException("Too many bytes to convert to array: " + remainingBytes);
    }
    byte[] result = new byte[(int) remainingBytes];
    // Bulk copy instead of byte-by-byte loop (10-50x faster)
    MemorySegment.copy(memorySegment, ValueLayout.JAVA_BYTE, position, result, 0, (int) remainingBytes);
    return result;
  }
}
