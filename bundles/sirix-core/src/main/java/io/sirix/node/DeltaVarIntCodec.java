/*
 * Copyright (c) 2024, Sirix Contributors
 *
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *     * Redistributions of source code must retain the above copyright
 *       notice, this list of conditions and the following disclaimer.
 *     * Redistributions in binary form must reproduce the above copyright
 *       notice, this list of conditions and the following disclaimer in the
 *       documentation and/or other materials provided with the distribution.
 *     * Neither the name of the <organization> nor the
 *       names of its contributors may be used to endorse or promote products
 *       derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
 * DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE FOR ANY
 * DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
 * (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
 * LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
 * ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
 * SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.node;

import io.sirix.settings.Fixed;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

/**
 * High-performance codec for delta-encoded node keys using zigzag + varint encoding.
 * 
 * <p>
 * Inspired by Umbra-style storage optimization: instead of storing absolute 8-byte keys, we store
 * deltas relative to the current nodeKey. Since siblings are usually adjacent (delta = ±1) and
 * parents are nearby, deltas are small and compress well.
 * 
 * <h2>Encoding Strategy</h2>
 * <ul>
 * <li><b>NULL keys</b>: Encoded as a single byte 0x00 (zigzag of 0 with special meaning)</li>
 * <li><b>Delta encoding</b>: Store (targetKey - baseKey) instead of absolute key</li>
 * <li><b>Zigzag encoding</b>: Maps signed to unsigned (0→0, -1→1, 1→2, -2→3, 2→4, ...)</li>
 * <li><b>Varint encoding</b>: Variable-length unsigned integer (7 bits per byte, MSB =
 * continue)</li>
 * </ul>
 * 
 * <h2>Space Savings Example</h2>
 * 
 * <pre>
 * Absolute key 1000000 (8 bytes) → Delta +1 → Zigzag 2 → Varint 1 byte
 * Absolute key -1 (NULL, 8 bytes) → Special marker → 1 byte
 * </pre>
 * 
 * <h2>Performance</h2>
 * <ul>
 * <li>No allocations during encode/decode</li>
 * <li>Branchless zigzag encoding</li>
 * <li>Unrolled varint for common cases (1-2 bytes)</li>
 * </ul>
 * 
 * @author Johannes Lichtenberger
 */
public final class DeltaVarIntCodec {

  /**
   * Sentinel value for NULL node keys. We use 0 in zigzag encoding as the NULL marker since delta=0
   * (self-reference) is meaningless.
   */
  private static final int NULL_MARKER = 0;

  /**
   * Explicit little-endian unaligned layouts for the packed varint emitter: the byte SEQUENCE on disk
   * is identical to the historical per-byte writes on every platform, only the store WIDTH changes.
   */
  private static final ValueLayout.OfLong LONG_LE =
      ValueLayout.JAVA_LONG_UNALIGNED.withOrder(java.nio.ByteOrder.LITTLE_ENDIAN);
  private static final ValueLayout.OfInt INT_LE =
      ValueLayout.JAVA_INT_UNALIGNED.withOrder(java.nio.ByteOrder.LITTLE_ENDIAN);
  private static final ValueLayout.OfShort SHORT_LE =
      ValueLayout.JAVA_SHORT_UNALIGNED.withOrder(java.nio.ByteOrder.LITTLE_ENDIAN);

  /**
   * The actual NULL key value from the Fixed enum.
   */
  private static final long NULL_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();

  private DeltaVarIntCodec() {
    // Utility class
  }

  // ==================== ENCODING ====================

  /**
   * Encode a node key as a delta from a base key.
   * 
   * <p>
   * For structural pointers (siblings, children), the base is typically the current nodeKey. For
   * parent pointers, the base is also the current nodeKey.
   * 
   * @param sink output sink to write to
   * @param key the key to encode (may be NULL_NODE_KEY)
   * @param baseKey the reference key for delta calculation
   */
  public static void encodeDelta(BytesOut<?> sink, long key, long baseKey) {
    if (key == NULL_KEY) {
      // NULL key: write single byte marker
      sink.writeByte((byte) NULL_MARKER);
      return;
    }

    // Calculate delta
    long delta = key - baseKey;

    // Zigzag encode (signed → unsigned)
    // This maps small positive/negative values to small unsigned values:
    // 0 → 0, -1 → 1, 1 → 2, -2 → 3, 2 → 4, ...
    // But we reserve 0 for NULL, so we add 1 to shift everything up
    long zigzag = zigzagEncode(delta) + 1;

    // Varint encode
    writeVarLong(sink, zigzag);
  }

  /**
   * Encode an absolute key (no delta, used for nodeKey itself). Uses varint encoding directly for
   * unsigned values.
   * 
   * @param sink output sink
   * @param key the absolute key (must be non-negative)
   */
  public static void encodeAbsolute(BytesOut<?> sink, long key) {
    if (key < 0) {
      throw new IllegalArgumentException("Absolute key must be non-negative: " + key);
    }
    writeVarLong(sink, key);
  }

  /**
   * Encode a revision number which can be -1 (NULL_REVISION_NUMBER). Uses zigzag encoding to handle
   * the -1 case efficiently.
   * 
   * @param sink output sink
   * @param revision the revision number (can be -1)
   */
  public static void encodeRevision(BytesOut<?> sink, int revision) {
    // Use zigzag encoding: -1 → 1, 0 → 0, 1 → 2, etc.
    // Then varint encode
    long zigzag = zigzagEncode(revision);
    writeVarLong(sink, zigzag);
  }

  /**
   * Decode a revision number which can be -1 (NULL_REVISION_NUMBER).
   * 
   * @param source input source
   * @return the decoded revision number
   */
  public static int decodeRevision(BytesIn<?> source) {
    long zigzag = readVarLong(source);
    return (int) zigzagDecode(zigzag);
  }

  /**
   * Encode a signed integer (like nameKey which is a hash and can be negative). Uses zigzag encoding
   * to handle negative values efficiently.
   * 
   * @param sink output sink
   * @param value the signed integer value
   */
  public static void encodeSigned(BytesOut<?> sink, int value) {
    long zigzag = zigzagEncode(value);
    writeVarLong(sink, zigzag);
  }

  /**
   * Decode a signed integer.
   * 
   * @param source input source
   * @return the decoded signed integer
   */
  public static int decodeSigned(BytesIn<?> source) {
    long zigzag = readVarLong(source);
    return (int) zigzagDecode(zigzag);
  }

  /**
   * Encode a signed long value using zigzag + varint encoding. Optimized for small values: values -64
   * to 63 use 1 byte, -8192 to 8191 use 2 bytes.
   * 
   * <p>
   * This is ideal for JSON numbers which are often small integers stored as long.
   * 
   * @param sink output sink
   * @param value the signed long value
   */
  public static void encodeSignedLong(BytesOut<?> sink, long value) {
    long zigzag = zigzagEncode(value);
    writeVarLong(sink, zigzag);
  }

  /**
   * Decode a signed long value from zigzag + varint encoding.
   * 
   * @param source input source
   * @return the decoded signed long
   */
  public static long decodeSignedLong(BytesIn<?> source) {
    long zigzag = readVarLong(source);
    return zigzagDecode(zigzag);
  }

  /**
   * Encode an unsigned long value using varint encoding. Optimized for small values: values 0-127 use
   * 1 byte, 128-16383 use 2 bytes.
   * 
   * @param sink output sink
   * @param value the unsigned long value (must be non-negative)
   */
  public static void encodeUnsignedLong(BytesOut<?> sink, long value) {
    writeVarLong(sink, value);
  }

  /**
   * Decode an unsigned long value from varint encoding.
   * 
   * @param source input source
   * @return the decoded unsigned long
   */
  public static long decodeUnsignedLong(BytesIn<?> source) {
    return readVarLong(source);
  }

  // ==================== DECODING ====================

  /**
   * Decode a delta-encoded node key.
   * 
   * @param source input source to read from
   * @param baseKey the reference key for delta calculation
   * @return the decoded absolute key, or NULL_NODE_KEY if null marker
   */
  public static long decodeDelta(BytesIn<?> source, long baseKey) {
    long zigzag = readVarLong(source);

    if (zigzag == NULL_MARKER) {
      return NULL_KEY;
    }

    // Undo the +1 shift and zigzag decode
    long delta = zigzagDecode(zigzag - 1);

    return baseKey + delta;
  }

  /**
   * Decode an absolute key (no delta).
   * 
   * @param source input source
   * @return the absolute key
   */
  public static long decodeAbsolute(BytesIn<?> source) {
    return readVarLong(source);
  }

  // ==================== ZIGZAG ENCODING ====================

  /**
   * Zigzag encode a signed long to unsigned. Maps: 0→0, -1→1, 1→2, -2→3, 2→4, ...
   * 
   * <p>
   * This is branchless and uses arithmetic shift.
   */
  private static long zigzagEncode(long value) {
    return (value << 1) ^ (value >> 63);
  }

  /**
   * Zigzag decode an unsigned long to signed. Inverse of zigzagEncode.
   */
  private static long zigzagDecode(long encoded) {
    return (encoded >>> 1) ^ -(encoded & 1);
  }

  // ==================== VARINT ENCODING ====================

  /**
   * Write a variable-length unsigned long. Uses 7 bits per byte, MSB indicates continuation.
   * 
   * <p>
   * Optimized for small values (1-2 bytes for values 0-16383).
   */
  private static void writeVarLong(BytesOut<?> sink, long value) {
    // Fast path for small values (fits in 1 byte: 0-127)
    if ((value & ~0x7FL) == 0) {
      sink.writeByte((byte) value);
      return;
    }

    // Fast path for 2-byte values (128-16383)
    if ((value & ~0x3FFFL) == 0) {
      sink.writeByte((byte) ((value & 0x7F) | 0x80));
      sink.writeByte((byte) (value >>> 7));
      return;
    }

    // General case for larger values
    while ((value & ~0x7FL) != 0) {
      sink.writeByte((byte) ((value & 0x7F) | 0x80));
      value >>>= 7;
    }
    sink.writeByte((byte) value);
  }

  /**
   * Read a variable-length unsigned long.
   * 
   * <p>
   * Optimized with fast paths for common 1-byte and 2-byte cases. Most delta-encoded values (siblings
   * ±1, nearby parents) fit in 1-2 bytes.
   */
  private static long readVarLong(BytesIn<?> source) {
    byte b = source.readByte();

    // Fast path: 1 byte (0-127) - most common case for small deltas
    if ((b & 0x80) == 0) {
      return b;
    }

    long result = b & 0x7F;
    b = source.readByte();

    // Fast path: 2 bytes (128-16383) - second most common
    if ((b & 0x80) == 0) {
      return result | ((long) b << 7);
    }

    // General case for larger values (rare for structural keys)
    result |= (long) (b & 0x7F) << 7;
    int shift = 14;
    do {
      b = source.readByte();
      result |= (long) (b & 0x7F) << shift;
      shift += 7;

      if (shift > 70) {
        throw new IllegalStateException("Varint too long (more than 10 bytes)");
      }
    } while ((b & 0x80) != 0);

    return result;
  }

  // ==================== SIZE ESTIMATION ====================

  /**
   * Calculate the number of bytes needed for a varint.
   */
  private static int varLongSize(long value) {
    int size = 1;
    while ((value & ~0x7FL) != 0) {
      size++;
      value >>>= 7;
    }
    return size;
  }

  // ==================== DIRECT SEGMENT WRITE METHODS ====================
  // These methods eliminate per-byte ensureCapacity() overhead by using direct segment writes

  /**
   * Encode a node key as a delta from a base key, writing directly to a GrowingMemorySegment. This is
   * the high-performance variant that eliminates per-byte capacity checks.
   * 
   * @param seg the segment to write to
   * @param key the key to encode (may be NULL_NODE_KEY)
   * @param baseKey the reference key for delta calculation
   */
  public static void encodeDelta(GrowingMemorySegment seg, long key, long baseKey) {
    if (key == NULL_KEY) {
      // NULL key: write single byte marker
      seg.writeByte((byte) NULL_MARKER);
      return;
    }

    // Calculate delta and zigzag encode (add 1 to reserve 0 for NULL)
    long delta = key - baseKey;
    long zigzag = zigzagEncode(delta) + 1;

    // Use direct varint write (single ensureCapacity call)
    seg.writeVarLong(zigzag);
  }

  /**
   * Encode a node key as a delta from a base key, writing directly to a PooledGrowingSegment. This is
   * the high-performance variant that eliminates per-byte capacity checks.
   * 
   * @param seg the segment to write to
   * @param key the key to encode (may be NULL_NODE_KEY)
   * @param baseKey the reference key for delta calculation
   */
  public static void encodeDelta(PooledGrowingSegment seg, long key, long baseKey) {
    if (key == NULL_KEY) {
      // NULL key: write single byte marker
      seg.writeByte((byte) NULL_MARKER);
      return;
    }

    // Calculate delta and zigzag encode (add 1 to reserve 0 for NULL)
    long delta = key - baseKey;
    long zigzag = zigzagEncode(delta) + 1;

    // Use direct varint write (single ensureCapacity call)
    seg.writeVarLong(zigzag);
  }

  /**
   * Encode an absolute key directly to a GrowingMemorySegment.
   * 
   * @param seg the segment to write to
   * @param key the absolute key (must be non-negative)
   */
  public static void encodeAbsolute(GrowingMemorySegment seg, long key) {
    if (key < 0) {
      throw new IllegalArgumentException("Absolute key must be non-negative: " + key);
    }
    seg.writeVarLong(key);
  }

  /**
   * Encode an absolute key directly to a PooledGrowingSegment.
   * 
   * @param seg the segment to write to
   * @param key the absolute key (must be non-negative)
   */
  public static void encodeAbsolute(PooledGrowingSegment seg, long key) {
    if (key < 0) {
      throw new IllegalArgumentException("Absolute key must be non-negative: " + key);
    }
    seg.writeVarLong(key);
  }

  /**
   * Encode a signed long value using zigzag + varint directly to a GrowingMemorySegment.
   * 
   * @param seg the segment to write to
   * @param value the signed long value
   */
  public static void encodeSignedLong(GrowingMemorySegment seg, long value) {
    long zigzag = zigzagEncode(value);
    seg.writeVarLong(zigzag);
  }

  /**
   * Encode a signed long value using zigzag + varint directly to a PooledGrowingSegment.
   * 
   * @param seg the segment to write to
   * @param value the signed long value
   */
  public static void encodeSignedLong(PooledGrowingSegment seg, long value) {
    long zigzag = zigzagEncode(value);
    seg.writeVarLong(zigzag);
  }

  /**
   * Encode an unsigned long value using varint directly to a GrowingMemorySegment.
   * 
   * @param seg the segment to write to
   * @param value the unsigned long value (must be non-negative)
   */
  public static void encodeUnsignedLong(GrowingMemorySegment seg, long value) {
    seg.writeVarLong(value);
  }

  /**
   * Encode an unsigned long value using varint directly to a PooledGrowingSegment.
   * 
   * @param seg the segment to write to
   * @param value the unsigned long value (must be non-negative)
   */
  public static void encodeUnsignedLong(PooledGrowingSegment seg, long value) {
    seg.writeVarLong(value);
  }

  // ==================== MEMORY SEGMENT SUPPORT ====================
  // These methods support zero-allocation access by reading directly from MemorySegment

  /**
   * Decode a delta-encoded key directly from MemorySegment. ZERO ALLOCATION - reads directly from
   * memory.
   *
   * @param segment the MemorySegment containing the data
   * @param offset the byte offset to start reading from
   * @param baseKey the reference key for delta calculation
   * @return the decoded key
   */
  public static long decodeDeltaFromSegment(MemorySegment segment, int offset, long baseKey) {
    long zigzag = readVarLongFromSegment(segment, offset);

    if (zigzag == NULL_MARKER) {
      return NULL_KEY;
    }

    // Undo the +1 shift and zigzag decode
    long delta = zigzagDecode(zigzag - 1);
    return baseKey + delta;
  }

  /**
   * {@link #decodeDeltaFromSegment(MemorySegment, long, long)} for loops over keys that are near
   * their base. A distance of up to three bytes takes one read, and the method is small enough to
   * become part of the loop, which the general one is not.
   *
   * @param segment the MemorySegment containing the data
   * @param offset the byte offset to start reading from
   * @param baseKey the base key
   * @return the decoded key
   */
  public static long decodeNearKeyFromSegment(final MemorySegment segment, final long offset, final long baseKey) {
    if (offset + Long.BYTES <= segment.byteSize()) {
      final long bytes = segment.get(LE.LONG, offset);
      long zigzag = bytes & 0x7FL;
      if ((bytes & 0x80L) != 0) {
        zigzag |= bytes >>> 1 & 0x3F80L;
        if ((bytes & 0x8000L) != 0) {
          zigzag |= bytes >>> 2 & 0x1F_C000L;
          if ((bytes & 0x80_0000L) == 0x80_0000L) {
            return decodeDeltaFromSegment(segment, offset, baseKey);
          }
        }
      }
      return zigzag == NULL_MARKER
          ? NULL_KEY
          : baseKey + zigzagDecode(zigzag - 1);
    }
    return decodeDeltaFromSegment(segment, offset, baseKey);
  }

  /**
   * The bytes that {@link #writeSignedToSegment} writes for a value, for a comparison with stored
   * ones.
   *
   * @param value the value
   * @return its one to five bytes, the first one lowest; the last one is zero only for the value 0
   */
  public static long encodedSigned(final int value) {
    long remaining = zigzagEncode(value);
    long encoded = 0;
    int shift = 0;
    while (remaining > 0x7F) {
      encoded |= (remaining & 0x7F | 0x80) << shift;
      remaining >>>= 7;
      shift += Byte.SIZE;
    }
    return encoded | remaining << shift;
  }

  /**
   * Read unsigned varint from MemorySegment. ZERO ALLOCATION - reads directly from memory.
   *
   * @param segment the MemorySegment containing the data
   * @param offset the byte offset to start reading from
   * @return the decoded unsigned long value
   */
  public static long readVarLongFromSegment(MemorySegment segment, int offset) {
    // Fast path: load up to 8 bytes in one unaligned long when safe. Single
    // cache line access + shifts replaces 1-8 byte-wise MemorySegment.get
    // calls (each with its own bounds check). Profile showed this method at
    // 12% leaf CPU during analytical scans.
    final long segSize = segment.byteSize();
    if (offset + 8 <= segSize) {
      final long w = segment.get(LE.LONG, offset);
      final int b0 = (int) (w & 0xFF);
      if ((b0 & 0x80) == 0)
        return b0;
      final int b1 = (int) ((w >>> 8) & 0xFF);
      if ((b1 & 0x80) == 0)
        return (b0 & 0x7FL) | ((long) b1 << 7);
      final int b2 = (int) ((w >>> 16) & 0xFF);
      if ((b2 & 0x80) == 0) {
        return (b0 & 0x7FL) | ((b1 & 0x7FL) << 7) | ((long) b2 << 14);
      }
      final int b3 = (int) ((w >>> 24) & 0xFF);
      if ((b3 & 0x80) == 0) {
        return (b0 & 0x7FL) | ((b1 & 0x7FL) << 7) | ((b2 & 0x7FL) << 14) | ((long) b3 << 21);
      }
      final int b4 = (int) ((w >>> 32) & 0xFF);
      if ((b4 & 0x80) == 0) {
        return (b0 & 0x7FL) | ((b1 & 0x7FL) << 7) | ((b2 & 0x7FL) << 14) | ((b3 & 0x7FL) << 21) | ((long) b4 << 28);
      }
      // Longer varints (rare) fall through to byte-wise tail below.
      long result =
          (b0 & 0x7FL) | ((b1 & 0x7FL) << 7) | ((b2 & 0x7FL) << 14) | ((b3 & 0x7FL) << 21) | ((b4 & 0x7FL) << 28);
      int pos = offset + 5;
      int shift = 35;
      byte b;
      do {
        b = segment.get(ValueLayout.JAVA_BYTE, pos++);
        result |= (long) (b & 0x7F) << shift;
        shift += 7;
        if (shift > 70) {
          throw new IllegalStateException("Varint too long (more than 10 bytes)");
        }
      } while ((b & 0x80) != 0);
      return result;
    }

    // Tail: unsafe 8-byte read would overflow segment. Byte-wise fallback.
    byte b = segment.get(ValueLayout.JAVA_BYTE, offset);
    if ((b & 0x80) == 0) {
      return b;
    }
    long result = b & 0x7F;
    int pos = offset + 1;
    int shift = 7;
    do {
      b = segment.get(ValueLayout.JAVA_BYTE, pos++);
      result |= (long) (b & 0x7F) << shift;
      shift += 7;
      if (shift > 70) {
        throw new IllegalStateException("Varint too long (more than 10 bytes)");
      }
    } while ((b & 0x80) != 0);
    return result;
  }

  /**
   * Read signed varint (zigzag decoded) from MemorySegment. ZERO ALLOCATION - reads directly from
   * memory.
   *
   * @param segment the MemorySegment containing the data
   * @param offset the byte offset to start reading from
   * @return the decoded signed integer value
   */
  public static int decodeSignedFromSegment(MemorySegment segment, int offset) {
    long zigzag = readVarLongFromSegment(segment, offset);
    return (int) zigzagDecode(zigzag);
  }

  /**
   * Read signed long (zigzag decoded) from MemorySegment. ZERO ALLOCATION - reads directly from
   * memory.
   *
   * @param segment the MemorySegment containing the data
   * @param offset the byte offset to start reading from
   * @return the decoded signed long value
   */
  public static long decodeSignedLongFromSegment(MemorySegment segment, int offset) {
    long zigzag = readVarLongFromSegment(segment, offset);
    return zigzagDecode(zigzag);
  }

  /**
   * Get the byte length of a varint at the given offset. Used for computing field offsets during
   * flyweight cursor parsing. ZERO ALLOCATION - reads directly from memory.
   *
   * @param segment the MemorySegment containing the data
   * @param offset the byte offset to start reading from
   * @return the number of bytes this varint occupies
   */
  public static int varintLength(MemorySegment segment, int offset) {
    int len = 0;
    while ((segment.get(ValueLayout.JAVA_BYTE, offset + len) & 0x80) != 0) {
      len++;
    }
    return len + 1;
  }

  /**
   * Get length of a delta-encoded value (includes NULL check). ZERO ALLOCATION - reads directly from
   * memory.
   *
   * @param segment the MemorySegment containing the data
   * @param offset the byte offset to start reading from
   * @return the number of bytes this delta-encoded value occupies
   */
  public static int deltaLength(MemorySegment segment, int offset) {
    byte first = segment.get(ValueLayout.JAVA_BYTE, offset);
    if (first == NULL_MARKER) {
      return 1; // NULL is single byte
    }
    return varintLength(segment, offset);
  }

  /**
   * Read a fixed 8-byte long value from MemorySegment. Used for hash values which are stored as
   * fixed-length. ZERO ALLOCATION - reads directly from memory.
   *
   * @param segment the MemorySegment containing the data
   * @param offset the byte offset to start reading from
   * @return the 8-byte long value
   */
  public static long readLongFromSegment(MemorySegment segment, int offset) {
    return segment.get(LE.LONG, offset);
  }

  // ==================== DIRECT SEGMENT WRITE METHODS (for in-place mutation) ====================

  /**
   * Write a fixed 8-byte long value directly to a MemorySegment. Used for hash values which are
   * always fixed-width, enabling in-place mutation. ZERO ALLOCATION.
   *
   * @param segment the MemorySegment to write to
   * @param offset the byte offset to write at
   * @param value the 8-byte long value
   */
  public static void writeLongToSegment(MemorySegment segment, long offset, long value) {
    segment.set(LE.LONG, offset, value);
  }

  /**
   * Compute the encoded byte width of a delta-encoded key. This is critical for in-place mutation: if
   * the new width matches the old width, we can overwrite in-place without re-serializing the record.
   *
   * @param key the key to encode
   * @param baseKey the reference key for delta calculation
   * @return the number of bytes this delta would occupy
   */
  public static int computeDeltaEncodedWidth(long key, long baseKey) {
    if (key == NULL_KEY) {
      return 1;
    }
    long delta = key - baseKey;
    long zigzag = zigzagEncode(delta) + 1;
    return varLongSize(zigzag);
  }

  /**
   * Compute the encoded byte width of a signed integer (zigzag + varint).
   *
   * @param value the signed integer value
   * @return the number of bytes this value would occupy
   */
  public static int computeSignedEncodedWidth(int value) {
    long zigzag = zigzagEncode(value);
    return varLongSize(zigzag);
  }

  /**
   * Compute the encoded byte width of a signed long (zigzag + varint).
   *
   * @param value the signed long value
   * @return the number of bytes this value would occupy
   */
  public static int computeSignedLongEncodedWidth(long value) {
    long zigzag = zigzagEncode(value);
    return varLongSize(zigzag);
  }

  /**
   * Write a delta-encoded key directly to a MemorySegment at the given offset. ZERO ALLOCATION -
   * writes directly to page memory.
   *
   * @param segment the MemorySegment to write to
   * @param offset the byte offset to start writing at
   * @param key the key to encode (may be NULL_NODE_KEY)
   * @param baseKey the reference key for delta calculation
   * @return the number of bytes written
   */
  public static int writeDeltaToSegment(MemorySegment segment, long offset, long key, long baseKey) {
    if (key == NULL_KEY) {
      segment.set(ValueLayout.JAVA_BYTE, offset, (byte) NULL_MARKER);
      return 1;
    }

    long delta = key - baseKey;
    long zigzag = zigzagEncode(delta) + 1;
    return writeVarLongToSegment(segment, offset, zigzag);
  }

  /**
   * Write a signed integer (zigzag + varint) directly to a MemorySegment. ZERO ALLOCATION.
   *
   * @param segment the MemorySegment to write to
   * @param offset the byte offset to start writing at
   * @param value the signed integer value
   * @return the number of bytes written
   */
  public static int writeSignedToSegment(MemorySegment segment, long offset, int value) {
    long zigzag = zigzagEncode(value);
    return writeVarLongToSegment(segment, offset, zigzag);
  }

  /**
   * Write a signed long (zigzag + varint) directly to a MemorySegment. ZERO ALLOCATION.
   *
   * @param segment the MemorySegment to write to
   * @param offset the byte offset to start writing at
   * @param value the signed long value
   * @return the number of bytes written
   */
  public static int writeSignedLongToSegment(MemorySegment segment, long offset, long value) {
    long zigzag = zigzagEncode(value);
    return writeVarLongToSegment(segment, offset, zigzag);
  }

  /**
   * Write an unsigned varint directly to a MemorySegment. ZERO ALLOCATION - optimized with fast paths
   * for 1-2 byte values.
   *
   * @param segment the MemorySegment to write to
   * @param offset the byte offset to start writing at
   * @param value the unsigned long value
   * @return the number of bytes written
   */
  public static int writeVarLongToSegment(MemorySegment segment, long offset, long value) {
    // Fast path for 1-byte values (0-127)
    if ((value & ~0x7FL) == 0) {
      segment.set(ValueLayout.JAVA_BYTE, offset, (byte) value);
      return 1;
    }
    // Pack the varint bytes little-endian into a long and emit with the MINIMAL number of exact-
    // width unaligned stores ({8,4,2,1} decomposition) — never a byte more than the varint needs,
    // so nothing beyond the encoding is touched and page-edge bounds behave exactly as before.
    // The historical per-byte writes paid VarHandle offset computation and alignment checking per
    // byte, measured at ~11% of bulk-load fill time; the byte SEQUENCE on disk is unchanged.
    long packed = 0;
    int pending = 0;
    int total = 0;
    long remaining = value;
    while (true) {
      final boolean more = (remaining & ~0x7FL) != 0;
      final long encoded = more
          ? ((remaining & 0x7F) | 0x80)
          : (remaining & 0x7F);
      packed |= encoded << (pending << 3);
      pending++;
      if (!more) {
        break;
      }
      remaining >>>= 7;
      if (pending == 8) {
        segment.set(LONG_LE, offset, packed);
        offset += 8;
        total += 8;
        packed = 0;
        pending = 0;
      }
    }
    if (pending == 8) {
      // An exactly-8-byte varint breaks out of the loop before the in-loop flush (which only
      // fires when a ninth byte follows); the {4,2,1} decomposition below covers 1-7 only.
      segment.set(LONG_LE, offset, packed);
      return total + 8;
    }
    if ((pending & 4) != 0) {
      segment.set(INT_LE, offset, (int) packed);
      packed >>>= 32;
      offset += 4;
    }
    if ((pending & 2) != 0) {
      segment.set(SHORT_LE, offset, (short) packed);
      packed >>>= 16;
      offset += 2;
    }
    if ((pending & 1) != 0) {
      segment.set(ValueLayout.JAVA_BYTE, offset, (byte) packed);
    }
    return total + pending;
  }

  /**
   * Read the encoded width (number of bytes) of a delta-encoded value at the given offset in a
   * MemorySegment. Equivalent to {@link #deltaLength} but uses long offset for large segments.
   *
   * @param segment the MemorySegment
   * @param offset the byte offset
   * @return the number of bytes this encoded value occupies
   */
  public static int readDeltaEncodedWidth(MemorySegment segment, long offset) {
    byte first = segment.get(ValueLayout.JAVA_BYTE, offset);
    if (first == NULL_MARKER) {
      return 1;
    }
    return readVarintWidth(segment, offset);
  }

  /**
   * Read the byte width of a varint at the given offset. Scans continuation bits without decoding the
   * value.
   *
   * @param segment the MemorySegment
   * @param offset the byte offset
   * @return number of bytes the varint occupies
   */
  public static int readVarintWidth(MemorySegment segment, long offset) {
    int len = 0;
    while ((segment.get(ValueLayout.JAVA_BYTE, offset + len) & 0x80) != 0) {
      len++;
    }
    return len + 1;
  }

  /**
   * Read the byte width of a signed varint at the given offset. Signed values use zigzag encoding,
   * but the byte-level representation is the same as unsigned varint.
   *
   * @param segment the MemorySegment
   * @param offset the byte offset
   * @return number of bytes the signed varint occupies
   */
  public static int readSignedVarintWidth(MemorySegment segment, long offset) {
    return readVarintWidth(segment, offset);
  }

  // ==================== RAW-COPY FIELD RESIZE ====================

  /**
   * Encoder for a single field during raw-copy resize. Called to write the new value of the changed
   * field into the target segment.
   */
  @FunctionalInterface
  public interface FieldEncoder {
    /**
     * Encode a field value into the target segment at the given absolute offset.
     *
     * @param target the target MemorySegment
     * @param offset absolute byte offset to write at
     * @return number of bytes written
     */
    int encode(MemorySegment target, long offset);
  }

  /**
   * Resize a single field in a record by raw-copying unchanged fields and re-encoding only the
   * changed field. This avoids the full unbind→re-serialize round-trip.
   *
   * <p>
   * Uses three bulk {@link MemorySegment#copy} calls (AVX/SSE intrinsics on x86) for unchanged
   * regions, plus one {@link FieldEncoder#encode} call for the changed field. The offset table is
   * patched in-place to reflect the new field sizes.
   *
   * <h3>Record Layout Assumed</h3>
   * 
   * <pre>
   * [nodeKind: 1 byte][offsetTable: fieldCount × 1 byte][data region: varint fields]
   * </pre>
   *
   * @param srcPage source page MemorySegment
   * @param srcRecordBase absolute offset of the source record start
   * @param srcRecordLen byte length of the source record (excluding DeweyID trailer)
   * @param fieldCount number of fields in the offset table
   * @param fieldIndex index of the field to change (0 to fieldCount-1)
   * @param dstPage destination page MemorySegment (may be same as srcPage for different offset)
   * @param dstRecordBase absolute offset to write the new record at
   * @param encoder encodes the new field value
   * @return total bytes written for the new record (excluding DeweyID trailer)
   */
  public static int resizeField(final MemorySegment srcPage, final long srcRecordBase, final int srcRecordLen,
      final int fieldCount, final int fieldIndex, final MemorySegment dstPage, final long dstRecordBase,
      final FieldEncoder encoder) {

    // Offset table starts at recordBase + 1 (after nodeKind byte)
    final long srcOffsetTable = srcRecordBase + 1;
    final long srcDataRegion = srcRecordBase + 1 + fieldCount;

    // Read old field offsets from source offset table
    final int oldFieldStart = srcPage.get(ValueLayout.JAVA_BYTE, srcOffsetTable + fieldIndex) & 0xFF;
    final int oldFieldEnd;
    if (fieldIndex + 1 < fieldCount) {
      oldFieldEnd = srcPage.get(ValueLayout.JAVA_BYTE, srcOffsetTable + fieldIndex + 1) & 0xFF;
    } else {
      // Last field: ends at record boundary
      oldFieldEnd = srcRecordLen - 1 - fieldCount; // subtract header (1) + offset table (fieldCount)
    }
    final int oldFieldLen = oldFieldEnd - oldFieldStart;

    // --- Step 1: Copy nodeKind byte ---
    dstPage.set(ValueLayout.JAVA_BYTE, dstRecordBase, srcPage.get(ValueLayout.JAVA_BYTE, srcRecordBase));

    // --- Step 2: Reserve space for offset table (written after field data) ---
    final long dstOffsetTable = dstRecordBase + 1;
    final long dstDataRegion = dstRecordBase + 1 + fieldCount;

    // --- Step 3: Copy data before changed field ---
    long dstPos = dstDataRegion;
    if (oldFieldStart > 0) {
      MemorySegment.copy(srcPage, srcDataRegion, dstPage, dstDataRegion, oldFieldStart);
      dstPos += oldFieldStart;
    }

    // --- Step 4: Encode the changed field ---
    final int newFieldLen = encoder.encode(dstPage, dstPos);
    dstPos += newFieldLen;

    // --- Step 5: Copy data after changed field ---
    final int dataRegionLen = srcRecordLen - 1 - fieldCount;
    final int tailLen = dataRegionLen - oldFieldEnd;
    if (tailLen > 0) {
      MemorySegment.copy(srcPage, srcDataRegion + oldFieldEnd, dstPage, dstPos, tailLen);
      dstPos += tailLen;
    }

    // --- Step 6: Patch offset table ---
    final int widthDelta = newFieldLen - oldFieldLen;

    // Copy offsets for fields before the changed field (unchanged)
    for (int i = 0; i < fieldIndex; i++) {
      dstPage.set(ValueLayout.JAVA_BYTE, dstOffsetTable + i, srcPage.get(ValueLayout.JAVA_BYTE, srcOffsetTable + i));
    }

    // Changed field offset is the same as old (data before it hasn't moved)
    dstPage.set(ValueLayout.JAVA_BYTE, dstOffsetTable + fieldIndex, (byte) oldFieldStart);

    // Shift offsets for fields after the changed field
    for (int i = fieldIndex + 1; i < fieldCount; i++) {
      final int oldOff = srcPage.get(ValueLayout.JAVA_BYTE, srcOffsetTable + i) & 0xFF;
      final int newOff = oldOff + widthDelta;
      if ((newOff & ~0xFF) != 0) {
        throw new IllegalStateException("Record field offset " + newOff + " for field " + i
            + " exceeds the 1-byte offset-table range (0-255) after resize");
      }
      dstPage.set(ValueLayout.JAVA_BYTE, dstOffsetTable + i, (byte) newOff);
    }

    return (int) (dstPos - dstRecordBase);
  }

  // ==================== LONG-OFFSET SEGMENT DECODE METHODS ====================

  /**
   * Decode a delta-encoded key from MemorySegment using long offset. ZERO ALLOCATION.
   *
   * @param segment the MemorySegment
   * @param offset the byte offset (long for large pages)
   * @param baseKey the reference key for delta calculation
   * @return the decoded absolute key
   */
  public static long decodeDeltaFromSegment(MemorySegment segment, long offset, long baseKey) {
    long zigzag = readVarLongFromSegment(segment, offset);

    if (zigzag == NULL_MARKER) {
      return NULL_KEY;
    }

    long delta = zigzagDecode(zigzag - 1);
    return baseKey + delta;
  }

  /**
   * Read unsigned varint from MemorySegment using long offset. ZERO ALLOCATION.
   *
   * @param segment the MemorySegment
   * @param offset the byte offset (long)
   * @return the decoded unsigned long value
   */
  public static long readVarLongFromSegment(MemorySegment segment, long offset) {
    byte b = segment.get(ValueLayout.JAVA_BYTE, offset);

    if ((b & 0x80) == 0) {
      return b;
    }

    long result = b & 0x7F;
    b = segment.get(ValueLayout.JAVA_BYTE, offset + 1);

    if ((b & 0x80) == 0) {
      return result | ((long) b << 7);
    }

    result |= (long) (b & 0x7F) << 7;
    long pos = offset + 2;
    int shift = 14;
    do {
      b = segment.get(ValueLayout.JAVA_BYTE, pos++);
      result |= (long) (b & 0x7F) << shift;
      shift += 7;

      if (shift > 70) {
        throw new IllegalStateException("Varint too long (more than 10 bytes)");
      }
    } while ((b & 0x80) != 0);

    return result;
  }

  /**
   * Read signed integer (zigzag decoded) from MemorySegment using long offset. ZERO ALLOCATION.
   *
   * @param segment the MemorySegment
   * @param offset the byte offset (long)
   * @return the decoded signed integer value
   */
  public static int decodeSignedFromSegment(MemorySegment segment, long offset) {
    long zigzag = readVarLongFromSegment(segment, offset);
    return (int) zigzagDecode(zigzag);
  }

  /**
   * Read signed long (zigzag decoded) from MemorySegment using long offset. ZERO ALLOCATION.
   *
   * @param segment the MemorySegment
   * @param offset the byte offset (long)
   * @return the decoded signed long value
   */
  public static long decodeSignedLongFromSegment(MemorySegment segment, long offset) {
    long zigzag = readVarLongFromSegment(segment, offset);
    return zigzagDecode(zigzag);
  }
}
