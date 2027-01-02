/*
 * Copyright (c) 2024, SirixDB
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
package io.sirix.index.hot;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.hot.reader.HOTRangeCursor;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.OverflowPage;
import io.sirix.page.PageReference;
import org.jspecify.annotations.Nullable;
import org.roaringbitmap.longlong.LongIterator;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;

/**
 * Serializer for {@link NodeReferences} (node key bitmaps).
 *
 * <p>
 * Uses a hybrid format optimized for both small and large sets:
 * </p>
 * <ul>
 * <li><b>Small sets (up to 64 entries):</b> Packed format - more compact, lower overhead</li>
 * <li><b>Large sets of a chunk:</b> packed gaps or a bitmap, see {@link PackedGaps}</li>
 * </ul>
 *
 * <h2>Inline payload formats</h2>
 * 
 * <pre>
 * Packed format:  [0x00][count:1][nodeKey0:8][nodeKey1:8]...[nodeKeyN:8]
 * Long formats:   [0x01][packed gaps...] or [0x02][bitmap...]
 * Tombstone:      [0xFE] (empty bitmap, marks deletion)
 * </pre>
 *
 * Referenced chunk markers ({@link #REFERENCED_FORMAT}) must be resolved through their owning
 * leaf's side map before decoding an inline payload.
 *
 * @author Johannes Lichtenberger
 */
public final class NodeReferencesSerializer {

  /**
   * Format marker for packed representation.
   */
  private static final byte PACKED_FORMAT = 0x00;

  /**
   * Format marker for tombstone (deleted entry).
   */
  private static final byte TOMBSTONE_FORMAT = (byte) 0xFE;

  /**
   * Format marker of a <em>referenced</em> chunk: the payload lives in an {@link OverflowPage} on the
   * leaf's side map. The marker layout is specified in docs/DISK_FORMAT.md, "CAS and VALIDTIME
   * posting chunks". A versioned leaf carries the marker so sliding carry-forward does not re-emit
   * chunk bytes. Readers resolve the page through the storage engine ({@code readSideOverflowPage});
   * every structural move of the owning entry routes the side reference by the marker
   * ({@link HOTLeafPage#findReferencedPostingOwner}).
   */
  public static final byte REFERENCED_FORMAT = (byte) 0xFD;
  /** Length of a referenced-chunk marker. */
  public static final int REFERENCED_LENGTH = 1 + Long.BYTES + Integer.BYTES + Long.BYTES;

  /** Encode a referenced-chunk marker. */
  public static byte[] encodeReferenced(final long refKey, final int payloadLength, final long payloadHash) {
    if (payloadLength <= 0 || payloadLength > 0xFFFF) {
      throw new IllegalArgumentException("referenced payload length must be in [1, 65535]: " + payloadLength);
    }
    final byte[] marker = new byte[REFERENCED_LENGTH];
    marker[0] = REFERENCED_FORMAT;
    for (int i = 0; i < Long.BYTES; i++) {
      marker[1 + i] = (byte) (refKey >>> (56 - 8 * i));
    }
    for (int i = 0; i < Integer.BYTES; i++) {
      marker[1 + Long.BYTES + i] = (byte) (payloadLength >>> (24 - 8 * i));
    }
    for (int i = 0; i < Long.BYTES; i++) {
      marker[1 + Long.BYTES + Integer.BYTES + i] = (byte) (payloadHash >>> (56 - 8 * i));
    }
    return marker;
  }

  /** Whether {@code bytes[offset..offset+length)} is a referenced-chunk marker. */
  public static boolean isReferenced(final byte[] bytes, final int offset, final int length) {
    return length == REFERENCED_LENGTH && bytes[offset] == REFERENCED_FORMAT;
  }

  /** Whether the slot value {@code ref} of {@code leaf} is a referenced-chunk marker. */
  public static boolean isReferenced(final HOTLeafPage leaf, final long ref) {
    return HOTLeafPage.refLength(ref) == REFERENCED_LENGTH && leaf.refByteAt(ref, 0) == REFERENCED_FORMAT;
  }

  /** The side-map key of a referenced-chunk marker held in a heap array. */
  public static long referencedKey(final byte[] marker, final int offset) {
    long key = 0L;
    for (int i = 0; i < Long.BYTES; i++) {
      key = (key << 8) | (marker[offset + 1 + i] & 0xFFL);
    }
    return key;
  }

  /** The payload length recorded in a referenced-chunk marker held in a heap array. */
  public static int referencedPayloadLength(final byte[] marker, final int offset) {
    int length = 0;
    for (int i = 0; i < Integer.BYTES; i++) {
      length = (length << 8) | (marker[offset + 1 + Long.BYTES + i] & 0xFF);
    }
    return length;
  }

  /** The side-map key of the referenced-chunk marker at slot value {@code ref}. */
  public static long referencedKey(final HOTLeafPage leaf, final long ref) {
    return leaf.refLongBEAt(ref, 1);
  }

  /** The payload length recorded in the referenced-chunk marker at slot value {@code ref}. */
  public static int referencedPayloadLength(final HOTLeafPage leaf, final long ref) {
    int length = 0;
    for (int i = 0; i < Integer.BYTES; i++) {
      length = (length << 8) | (leaf.refByteAt(ref, 1 + Long.BYTES + i) & 0xFF);
    }
    return length;
  }

  public static long referencedPayloadHash(final byte[] marker, final int offset) {
    return readKeyBE(marker, offset + 1 + Long.BYTES + Integer.BYTES);
  }

  public static long referencedPayloadHash(final HOTLeafPage leaf, final long ref) {
    return leaf.refLongBEAt(ref, 1 + Long.BYTES + Integer.BYTES);
  }

  /**
   * Resolve the payload of a referenced chunk through a side-page reader: the leaf's side reference
   * under the marker's key, read via {@code readSideOverflowPage}, length-checked and optionally
   * hash-checked against the marker.
   *
   * @throws IllegalStateException when the side reference or its page is missing or the length
   *         disagrees
   * @throws SirixCorruptionException when the resource verifies checksums and the payload hash
   *         disagrees
   */
  public static byte[] resolveReferencedPayload(final HOTLeafPage leaf, final long refKey, final int payloadLength,
      final long payloadHash, final ResourceConfiguration resource,
      final Function<PageReference, @Nullable OverflowPage> reader) {
    if (payloadLength <= 0 || payloadLength > 0xFFFF) {
      throw new IllegalStateException("Invalid referenced posting payload length: " + payloadLength);
    }
    final PageReference sideReference = leaf.getPageReference(refKey);
    if (sideReference == null) {
      throw new IllegalStateException(
          "referenced posting chunk " + refKey + " has no side reference on leaf " + leaf.getPageKey());
    }
    final OverflowPage page = reader.apply(sideReference);
    if (page == null) {
      throw new IllegalStateException(
          "referenced posting chunk " + refKey + " on leaf " + leaf.getPageKey() + " has an unresolvable side page");
    }
    if (page.dataLength() != payloadLength) {
      final SirixCorruptionException corruption = new SirixCorruptionException(sideReference.getKey(), resource,
          "referenced posting chunk " + refKey + " on leaf " + leaf.getPageKey() + " has " + page.dataLength()
              + " payload bytes but its marker records " + payloadLength,
          null);
      throw new IllegalStateException(corruption.getMessage(), corruption);
    }
    final byte[] payload = page.getDataBytes();
    if (resource.verifyChecksumsOnRead) {
      final long actualHash = ProjectionIndexColumnSegmentCodec.contentHash(payload);
      if (actualHash != payloadHash) {
        throw SirixCorruptionException.checksumMismatch(sideReference.getKey(), resource, payloadHash, actualHash);
      }
    }
    return payload;
  }

  /**
   * Read the one low-16 bit of a delta, or -1 for its tombstone. The caller guards/validates the
   * leaf.
   */
  static long readDeltaBit(final HOTLeafPage leaf, final long ref) {
    if (isTombstone(leaf, ref)) {
      return -1;
    }
    if (HOTLeafPage.refLength(ref) != 2 + Long.BYTES || leaf.refByteAt(ref, 0) != PACKED_FORMAT
        || leaf.refByteAt(ref, 1) != 1) {
      throw new IllegalArgumentException("a posting delta must contain exactly one packed chunk bit");
    }
    return requireChunkBit16(leaf.refLongBEAt(ref, 2));
  }

  /**
   * The most keys of the packed format. A stored leaf keeps such a list in its column of ordinals; a
   * longer one is a {@link PackedGaps} list of its own.
   */
  private static final int PACKED_THRESHOLD = 64;

  private NodeReferencesSerializer() {
    // Utility class
  }

  /**
   * Serializes NodeReferences to bytes.
   *
   * @param refs the node references to serialize
   * @return serialized bytes
   */
  public static byte[] serialize(NodeReferences refs) {
    requireNonNull(refs, "refs cannot be null");
    Roaring64Bitmap bitmap = refs.getNodeKeys();

    // Tombstone check
    if (bitmap.isEmpty()) {
      return new byte[] {TOMBSTONE_FORMAT};
    }

    long cardinality = bitmap.getLongCardinality();

    if (cardinality <= PACKED_THRESHOLD) {
      return serializePacked(bitmap, (int) cardinality);
    }
    final byte[] buffer = new byte[PackedGaps.bufferLength((int) cardinality)];
    return Arrays.copyOf(buffer, serializeLong(bitmap, (int) cardinality, buffer, 0));
  }

  /**
   * Serialize ascending keys of one chunk, with the bytes that {@link #serialize(NodeReferences)} gives
   * for the same set. The bulk build and every change of a stored chunk come here, without a set object
   * in between.
   *
   * @param keys the keys
   * @param count how many, 0 for a tombstone
   * @param dest receives the payload at its start, {@link #chunkBufferLength} bytes
   * @return the length of the payload
   */
  public static int serializeChunk(final char[] keys, final int count, final byte[] dest) {
    if (count == 0) {
      dest[0] = TOMBSTONE_FORMAT;
      return 1;
    }
    if (count > PACKED_THRESHOLD) {
      return PackedGaps.write(keys, 0, count, dest, 0);
    }
    dest[0] = PACKED_FORMAT;
    dest[1] = (byte) count;
    for (int i = 0; i < count; i++) {
      writeKeyBE(dest, 2 + i * Long.BYTES, keys[i]);
    }
    return 2 + count * Long.BYTES;
  }

  /**
   * The bytes that a chunk of up to {@code count} keys may take while it is written. Packed gaps of a few more than 64
   * keys are shorter than a plain posting of 64, so the longest chunk does not decide alone.
   */
  public static int chunkBufferLength(final long count) {
    return Math.max(MAX_PACKED_PAYLOAD_LENGTH, PackedGaps.bufferLength((int) Math.min(count, CHUNK_KEYS)));
  }

  /** The number of node keys that a chunk can hold. */
  public static final int CHUNK_KEYS = 1 << 16;

  /**
   * The ascending keys of a chunk payload in any of its forms.
   *
   * @param bytes holds the payload
   * @param offset where it begins
   * @param length its length
   * @param keys receives the keys at its start, {@link #chunkCount} of them
   * @return the number of keys, 0 for a tombstone
   * @throws IllegalArgumentException if the payload is malformed
   */
  public static int readChunk(final byte[] bytes, final int offset, final int length, final char[] keys) {
    if (length > 0 && PackedGaps.isLong(bytes[offset])) {
      return PackedGaps.read(bytes, offset, length, keys, 0);
    }
    requireValidChunkPayload(bytes, offset, length);
    final int count = chunkCount(bytes, offset, length);
    for (int i = 0; i < count; i++) {
      keys[i] = (char) readKeyBE(bytes, offset + 2 + i * Long.BYTES);
    }
    return count;
  }

  /** The number of keys that a chunk payload says it has. */
  public static int chunkCount(final byte[] bytes, final int offset, final int length) {
    if (length < 2) {
      return 0;
    }
    return PackedGaps.isLong(bytes[offset])
        ? PackedGaps.count(bytes, offset)
        : bytes[offset + 1] & 0xFF;
  }

  /** Whether a chunk payload has a key. A long list is read in one block only. */
  static boolean chunkContains(final byte[] bytes, final int offset, final int length, final int key) {
    if (PackedGaps.isLong(bytes[offset])) {
      return PackedGaps.contains(bytes, offset, length, key);
    }
    final int count = chunkCount(bytes, offset, length);
    int low = 0;
    int high = count;
    while (low != high) {
      final int middle = (low + high) >>> 1;
      if (readKeyBE(bytes, offset + 2 + middle * Long.BYTES) < key) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    return low != count && readKeyBE(bytes, offset + 2 + low * Long.BYTES) == key;
  }

  /** The greatest key of a chunk payload, -1 if it has none. */
  static int chunkLast(final byte[] bytes, final int offset, final int length) {
    if (PackedGaps.isLong(bytes[offset])) {
      return PackedGaps.last(bytes, offset, length);
    }
    final int count = chunkCount(bytes, offset, length);
    return count == 0
        ? -1
        : (int) readKeyBE(bytes, offset + 2 + (count - 1) * Long.BYTES);
  }

  /**
   * The union of two chunk payloads.
   *
   * @param existing the stored payload
   * @param incoming holds the payload that is added
   * @param incomingLength its length
   * @return the payload of the union, or {@code null} if {@code incoming} adds nothing
   */
  public static byte @Nullable [] union(final byte[] existing, final byte[] incoming, final int incomingLength) {
    final ChunkScratch scratch = ChunkScratch.ofThread();
    final int length = scratch.unite(existing, existing.length, incoming, incomingLength);
    return length == -1
        ? null
        : Arrays.copyOf(scratch.result(), length);
  }

  /** Changes of a chunk. They allocate nothing once the arrays have their size. */
  private static class ChunkChanges {
    /** The changed keys, strictly ascending, and for each of them whether it is removed. */
    char[] changes = new char[PACKED_THRESHOLD];
    boolean[] removals = new boolean[PACKED_THRESHOLD];
    int changed;

    final void forget() {
      changed = 0;
    }

    /** Add a change. A later one of the same key takes the place of an earlier one. */
    final void change(final int key, final boolean remove) {
      int place = changed;
      while (place > 0 && changes[place - 1] > key) {
        place--;
      }
      if (place == 0 || changes[place - 1] != key) {
        if (changed == changes.length) {
          changes = Arrays.copyOf(changes, changed * 2);
          removals = Arrays.copyOf(removals, changed * 2);
        }
        System.arraycopy(changes, place, changes, place + 1, changed - place);
        System.arraycopy(removals, place, removals, place + 1, changed - place);
        changed++;
        place++;
      }
      changes[place - 1] = (char) key;
      removals[place - 1] = remove;
    }

    final boolean removes(final int key) {
      for (int index = 0; index < changed; index++) {
        if (changes[index] >= key) {
          return changes[index] == key && removals[index];
        }
      }
      return false;
    }
  }

  /** What a {@link ChunkAccumulator} needs for long lists. Its arrays keep the size of the longest one seen. */
  private static final class LongList extends ChunkChanges {
    private static final byte[] NO_BYTES = new byte[0];
    private static final char[] NO_KEYS = new char[0];

    /** The copy of a list that lies in a leaf, and the keys of a list. */
    byte[] payload = NO_BYTES;
    char[] chunkKeys = NO_KEYS;
    /**
     * The long list of a chunk lookup, which is not read before its keys are asked for. The changes are the deltas to
     * it. While it is there, the run of the accumulator is empty.
     */
    byte @Nullable [] stored;
    int length;
    long high;
    /** How far {@link ChunkAccumulator#nextRun} has read: parts, keys, the last of them, and the deltas that went in. */
    int runPart;
    int runRead;
    int runLast;
    int runDelta;
    /** The keys of the part of a list that {@link ChunkAccumulator#nextPart} read. */
    char[] part = NO_KEYS;
    int partCount;
    private PackedGaps.@Nullable Walk walk;

    void keep(final byte[] bytes, final int lengthOfList, final long highBits) {
      stored = bytes;
      length = lengthOfList;
      high = highBits;
      forget();
      runPart = 0;
      runRead = 0;
      runLast = -1;
      runDelta = 0;
    }

    char[] ensureChunkKeys(final int size) {
      if (chunkKeys.length < size) {
        chunkKeys = new char[ChunkAccumulator.roomFor(size)];
      }
      return chunkKeys;
    }

    /** Room for the keys of a part and one place behind them, which {@link PackedGaps.Walk#meets} needs. */
    char[] partKeys(final int size) {
      if (part.length <= size) {
        part = new char[ChunkAccumulator.roomFor(Math.max(size, PackedGaps.MAX_BLOCK) + 1)];
      }
      return part;
    }

    PackedGaps.Walk walk() {
      if (walk == null) {
        walk = new PackedGaps.Walk();
      }
      return walk;
    }
  }

  /**
   * Arrays for a change of a chunk. One thread uses an instance at a time; a change allocates nothing
   * once they have their size.
   */
  static final class ChunkScratch extends ChunkChanges {
    private static final ThreadLocal<ChunkScratch> OF_THREAD = ThreadLocal.withInitial(ChunkScratch::new);

    private char[] keys = new char[PackedGaps.SCRATCH_LENGTH];
    private final byte[] result = new byte[PackedGaps.BUFFER_LENGTH];

    static ChunkScratch ofThread() {
      return OF_THREAD.get();
    }

    /** Forget the changes of the last use. */
    ChunkScratch clear() {
      forget();
      return this;
    }

    /** The payload that {@link #apply} or {@link #unite} has made. */
    byte[] result() {
      return result;
    }

    private char[] keys(final int count) {
      if (keys.length < count) {
        keys = new char[count];
      }
      return keys;
    }

    /**
     * Apply the changes to a chunk payload.
     *
     * @return the length of the new payload in {@link #result}; a tombstone if no key is left
     */
    int apply(final byte[] bytes, final int offset, final int length) {
      if (changed <= PackedGaps.MAX_CHANGES && PackedGaps.isLong(bytes[offset])) {
        final int changedLength =
            PackedGaps.change(bytes, offset, length, changes, removals, changed, result, keys, PACKED_THRESHOLD);
        if (changedLength > 0) {
          return changedLength;
        }
      }
      final int count = chunkCount(bytes, offset, length);
      final char[] all = keys(count + changed);
      // The keys are read behind the free places, so that the merge never writes over an unread one.
      final int read = PackedGaps.isLong(bytes[offset])
          ? PackedGaps.read(bytes, offset, length, all, changed)
          : readPacked(bytes, offset, length, all, changed);
      return serializeChunk(all, PackedGaps.merge(all, 0, changed, read, changes, removals, 0, changed), result);
    }

    private static int readPacked(final byte[] bytes, final int offset, final int length, final char[] keys,
        final int from) {
      requireValidChunkPayload(bytes, offset, length);
      final int count = chunkCount(bytes, offset, length);
      for (int i = 0; i < count; i++) {
        keys[from + i] = (char) readKeyBE(bytes, offset + 2 + i * Long.BYTES);
      }
      return count;
    }

    /**
     * Unite two chunk payloads.
     *
     * @return the length of the union in {@link #result}, or -1 if {@code incoming} adds nothing
     */
    int unite(final byte[] existing, final int existingLength, final byte[] incoming, final int incomingLength) {
      final int more = chunkCount(incoming, 0, incomingLength);
      if (changes.length < more) {
        changes = new char[more];
        removals = new boolean[more];
      }
      changed = readChunk(incoming, 0, incomingLength, changes);
      Arrays.fill(removals, 0, more, false);
      final int length = apply(existing, 0, existingLength);
      return chunkCount(result, 0, length) == chunkCount(existing, 0, existingLength)
          ? -1
          : length;
    }
  }

  /**
   * Serializes to a caller-provided buffer, returning bytes written.
   *
   * @param refs the node references to serialize
   * @param dest destination buffer with {@link #bufferLength} bytes
   * @param offset offset to write at
   * @return number of bytes written
   */
  public static int serialize(NodeReferences refs, byte[] dest, int offset) {
    requireNonNull(refs, "refs cannot be null");
    Roaring64Bitmap bitmap = refs.getNodeKeys();

    // Tombstone check
    if (bitmap.isEmpty()) {
      dest[offset] = TOMBSTONE_FORMAT;
      return 1;
    }

    long cardinality = bitmap.getLongCardinality();

    return cardinality <= PACKED_THRESHOLD
        ? serializePacked(bitmap, (int) cardinality, dest, offset)
        : serializeLong(bitmap, (int) cardinality, dest, offset);
  }

  /**
   * Deserializes NodeReferences from bytes.
   *
   * @param bytes the serialized bytes
   * @return the deserialized NodeReferences
   */
  public static NodeReferences deserialize(byte[] bytes) {
    return deserialize(bytes, 0, bytes.length);
  }

  /**
   * Deserializes NodeReferences from a byte range.
   *
   * @param bytes the byte array
   * @param offset offset to start reading
   * @param length number of bytes to read
   * @return the deserialized NodeReferences
   */
  public static NodeReferences deserialize(byte[] bytes, int offset, int length) {
    requireNonNull(bytes, "bytes cannot be null");
    if (offset < 0 || length < 0) {
      throw new IllegalArgumentException(
          "offset and length must be non-negative: offset=" + offset + ", length=" + length);
    }
    if (offset > bytes.length - length) {
      throw new IllegalArgumentException("offset + length exceeds array length: offset=" + offset + ", length=" + length
          + ", arrayLength=" + bytes.length);
    }

    if (length == 0) {
      return new NodeReferences();
    }

    byte format = bytes[offset];

    if (format == TOMBSTONE_FORMAT) {
      if (length != 1) {
        throw new IllegalArgumentException("Tombstone payload must be exactly one byte, but has " + length);
      }
      // Tombstone - return empty references
      return new NodeReferences();
    } else if (format == PACKED_FORMAT) {
      return deserializePacked(bytes, offset + 1, length - 1);
    } else if (PackedGaps.isLong(format)) {
      final char[] keys = new char[chunkCount(bytes, offset, length)];
      final int count = PackedGaps.read(bytes, offset, length, keys, 0);
      final long[] nodeKeys = new long[count];
      for (int i = 0; i < count; i++) {
        nodeKeys[i] = keys[i];
      }
      return NodeReferences.ofSortedArray(nodeKeys);
    } else if (format == REFERENCED_FORMAT) {
      throw new IllegalStateException("Resolve referenced posting payloads through their side pages before decoding");

    } else {
      throw new IllegalArgumentException("Unknown NodeReferences format: " + format);
    }
  }

  /**
   * Deserialize one chunk-local posting list and enforce its unsigned-16-bit value domain.
   *
   * <p>
   * The general {@link #deserialize(byte[], int, int)} method intentionally accepts arbitrary 64-bit
   * node keys. HOT secondary indexes store only the low 16 bits in each composite-key chunk, however;
   * accepting a wider value there either preserves corrupt storage or aliases it when the chunk index
   * is recombined. This contextual entry point keeps those semantics explicit.
   * </p>
   *
   * <p>
   * Validation is allocation-free after the ordinary deserialize: Roaring iterates in unsigned order,
   * so checking its last value proves the complete set is within {@code [0, 65535]} without creating
   * an iterator or copying the bitmap.
   * </p>
   *
   * @param bytes serialized chunk payload
   * @return deserialized, validated chunk references
   */
  public static NodeReferences deserializeChunk(final byte[] bytes) {
    requireNonNull(bytes, "bytes cannot be null");
    if (bytes.length == 0) {
      throw new IllegalArgumentException("Posting-list chunk payload must not be empty");
    }
    return deserializeChunk(bytes, 0, bytes.length);
  }

  /**
   * Range variant of {@link #deserializeChunk(byte[])}.
   *
   * @param bytes serialized payload backing array
   * @param offset first payload byte
   * @param length payload length
   * @return deserialized, validated chunk references
   */
  public static NodeReferences deserializeChunk(final byte[] bytes, final int offset, final int length) {
    requireNonNull(bytes, "bytes cannot be null");
    if (length <= 0) {
      throw new IllegalArgumentException("Posting-list chunk payload must not be empty: length=" + length);
    }
    final NodeReferences references = deserialize(bytes, offset, length);
    // A long list has no more than 16 bits for a key.
    return PackedGaps.isLong(bytes[offset])
        ? references
        : requireChunkReferences16(references);
  }

  /**
   * Validate a serialized chunk payload without materializing its common packed representation.
   *
   * <p>
   * This is for pass-through paths such as resurrection over a tombstone: they retain the incoming
   * bytes unchanged, but still must not publish malformed chunk-local values. Packed and tombstone
   * payloads are checked directly in the caller's array with no copy or allocation. A long list is
   * decoded block by block into scratch of the thread.
   * </p>
   *
   * @param bytes serialized payload backing array
   * @param offset first payload byte
   * @param length payload length
   */
  public static void requireValidChunkPayload(final byte[] bytes, final int offset, final int length) {
    requireNonNull(bytes, "bytes cannot be null");
    if (offset < 0 || length <= 0 || offset > bytes.length - length) {
      throw new IllegalArgumentException("Chunk payload range must be non-empty and within the array: offset=" + offset
          + ", length=" + length + ", arrayLength=" + bytes.length);
    }

    final byte format = bytes[offset];
    if (format == TOMBSTONE_FORMAT) {
      if (length != 1) {
        throw new IllegalArgumentException("Tombstone payload must be exactly one byte, but has " + length);
      }
      return;
    }
    if (PackedGaps.isLong(format)) {
      PackedGaps.requireWhole(bytes, offset, length, ChunkScratch.ofThread().keys);
      return;
    }
    if (format != PACKED_FORMAT) {
      // Also supplies the error for an unknown format.
      deserializeChunk(bytes, offset, length);
      return;
    }
    if (length < 2) {
      throw new IllegalArgumentException("Packed payload has no count byte");
    }

    final int count = bytes[offset + 1] & 0xFF;
    if (count == 0 || count > PACKED_THRESHOLD) {
      throw new IllegalArgumentException("Packed count must be in [1, " + PACKED_THRESHOLD + "]: " + count);
    }
    final int requiredLength = 2 + count * Long.BYTES;
    if (requiredLength != length) {
      throw new IllegalArgumentException(
          "Packed count " + count + " requires exactly " + requiredLength + " bytes but has " + length);
    }

    long previousBit16 = 0L;
    int position = offset + 2;
    for (int i = 0; i < count; i++) {
      final long bit16 = requireChunkBit16(readKeyBE(bytes, position));
      if (i > 0 && Long.compareUnsigned(previousBit16, bit16) >= 0) {
        throw new IllegalArgumentException(
            "Packed posting-list chunk bits must be strictly increasing at entries " + (i - 1) + " and " + i);
      }
      previousBit16 = bit16;
      position += Long.BYTES;
    }
  }

  /** The bytes that {@link #serialize(NodeReferences, byte[], int)} needs for the given references. */
  public static int bufferLength(final NodeReferences refs) {
    return chunkBufferLength(requireNonNull(refs, "refs cannot be null").cardinality());
  }

  /**
   * Checks if the serialized data represents a tombstone (deletion).
   *
   * @param bytes the serialized bytes
   * @param offset offset to check
   * @param length length of data
   * @return true if tombstone
   */
  public static boolean isTombstone(byte[] bytes, int offset, int length) {
    return length == 1 && bytes[offset] == TOMBSTONE_FORMAT;
  }

  /**
   * Drain a composite-bounded cursor sweep, merging every chunk slot whose composite key starts with
   * {@code prefixBuf[0..prefixLen)} into one bitmap of {@code (chunkIdx << 16) | bit16} node keys.
   * Shared by the CAS/NAME and primitive-long index writers' same-transaction {@code get} — the two
   * walks were hand-mirrored copies, and both read UNPINNED leaves under optimistic stamps, so the
   * torn-read discipline lives once, here: each slot's (composite, payload) copies are validated
   * against the cursor's leaf stamp BEFORE the payload reaches {@link #deserialize} or the merge, and
   * a torn read re-evaluates the SAME slot on a refreshed leaf copy.
   *
   * @param cursor a cursor positioned by the caller over the composite range of {@code prefixBuf}
   * @param prefixBuf buffer holding the serialized logical key
   * @param prefixLen serialized length of the logical key
   * @return the merged node keys, or {@code null} when no chunk holds a live reference
   */
  public static @Nullable Roaring64Bitmap mergeChunksInPrefixRange(final HOTRangeCursor cursor, final byte[] prefixBuf,
      final int prefixLen) {
    return mergeChunksInPrefixRange(cursor, prefixBuf, prefixLen, false);
  }

  /** Variant for prefix-free CAS/VALIDTIME keys, whose chunk ranges also contain delta slots. */
  public static @Nullable Roaring64Bitmap mergeChunksInPrefixRange(final HOTRangeCursor cursor, final byte[] prefixBuf,
      final int prefixLen, final boolean postingDeltas) {
    requireNonNull(cursor, "cursor cannot be null");
    requireNonNull(prefixBuf, "prefixBuf cannot be null");
    final int compositeLen = prefixLen + HOTKeySerializer.CHUNK_IDX_BYTES;
    final int deltaLen = compositeLen + PostingDeltas.SUFFIX_BYTES;
    Roaring64Bitmap merged = null;
    int tornRounds = 0;
    while (cursor.hasNext()) {
      final HOTLeafPage leaf = cursor.currentLeafPage();
      final int idx = cursor.currentEntryIndex();
      byte[] composite = null;
      byte[] chunkBytes = null;
      try {
        final byte[] candidate = leaf.getKey(idx);
        if (candidate != null
            && matchesPostingSlot(candidate, prefixBuf, prefixLen, compositeLen, deltaLen, postingDeltas)) {
          composite = candidate;
          // Preserve zero-length vs unreadable instead of letting getValue() collapse both to an
          // absent value. A matched composite slot must carry a canonical chunk payload.
          chunkBytes = leaf.copyStoredValue(idx);
          if (candidate.length == compositeLen && isReferenced(chunkBytes, 0, chunkBytes.length)) {
            chunkBytes =
                resolveReferencedPayload(leaf, referencedKey(chunkBytes, 0), referencedPayloadLength(chunkBytes, 0),
                    referencedPayloadHash(chunkBytes, 0), cursor.resourceConfig(), cursor::readSideOverflowPage);
          }
        }
      } catch (RuntimeException e) {
        if (cursor.validateLeaf()) {
          throw e; // stable bytes — genuine corruption, not a torn read
        }
        cursor.recoverTorn(++tornRounds);
        continue;
      }
      if (!cursor.validateLeaf()) {
        cursor.recoverTorn(++tornRounds);
        continue;
      }
      tornRounds = 0;
      if (composite != null && chunkBytes != null && !isTombstone(chunkBytes, 0, chunkBytes.length)) {
        // The copies are validated heap bytes now — safe to hand to the deserializer.
        merged = mergeChunkOrDelta(merged, composite, chunkBytes, compositeLen, deltaLen);
      }
      cursor.advance();
    }
    return merged;
  }

  /** Select only this logical key's base chunks and, when enabled, valid delta suffixes. */
  private static boolean matchesPostingSlot(final byte[] candidate, final byte[] prefixBuf, final int prefixLen,
      final int compositeLen, final int deltaLen, final boolean postingDeltas) {
    return (candidate.length == compositeLen || (postingDeltas && candidate.length == deltaLen))
        && Arrays.compareUnsigned(candidate, 0, prefixLen, prefixBuf, 0, prefixLen) == 0
        && (candidate.length == compositeLen
            || PostingDeltas.isDelta(HOTKeySerializer.readChunkIdx(candidate, 0, deltaLen) & 0xFFFFFFFFL));
  }

  /** Merge one stamp-validated base or delta payload, in the cursor's application order. */
  private static @Nullable Roaring64Bitmap mergeChunkOrDelta(@Nullable Roaring64Bitmap merged, final byte[] composite,
      final byte[] chunkBytes, final int compositeLen, final int deltaLen) {
    final long trailer = HOTKeySerializer.readChunkIdx(composite, 0, compositeLen) & 0xFFFFFFFFL;
    if (composite.length == deltaLen) {
      final long suffix = HOTKeySerializer.readChunkIdx(composite, 0, deltaLen) & 0xFFFFFFFFL;
      // A delta slot follows its base chunk in application order.
      final long deltaHigh = trailer << 16;
      final boolean remove = PostingDeltas.isRemove(suffix);
      if (chunkBytes.length != 2 + Long.BYTES || chunkBytes[0] != PACKED_FORMAT || chunkBytes[1] != 1) {
        throw new IllegalArgumentException("a posting delta must contain exactly one packed chunk bit");
      }
      final long nodeKey = deltaHigh | requireChunkBit16(readKeyBE(chunkBytes, 2));
      if (remove) {
        if (merged != null) {
          merged.removeLong(nodeKey);
        }
      } else {
        if (merged == null) {
          merged = new Roaring64Bitmap();
        }
        merged.addLong(nodeKey);
      }
    } else {
      final char[] keys = new char[chunkCount(chunkBytes, 0, chunkBytes.length)];
      final int count = readChunk(chunkBytes, 0, chunkBytes.length, keys);
      if (merged == null) {
        merged = new Roaring64Bitmap();
      }
      // chunkIdx is UNSIGNED (see ChunkAccumulator#addChunk): mask before widening, exactly as the
      // reader-side call sites do. Sign-extending here would make the writer's same-transaction
      // view reconstruct a different node key than the reader for the very same stored chunk.
      final long high = trailer << 16;
      for (int i = 0; i < count; i++) {
        merged.addLong(high | keys[i]);
      }
    }
    return merged;
  }

  /**
   * Accumulates a lookup's chunk payloads into the cheapest sufficient representation: a sorted
   * {@code long[]} for small packed chunks (the average CAS posting list holds one or two node keys),
   * spilling to a {@link Roaring64Bitmap} past {@link #COMPACT_LIMIT}. Callers that read
   * one chunk at a time take {@link #forChunkLookup()}, which never spills. The emitted
   * {@link NodeReferences#ofSortedArray} result costs one right-sized array + one wrapper instead of
   * a bitmap container tree per lookup — the single largest allocation the read path had left.
   *
   * <p>
   * Sortedness precondition: chunks must be appended in ascending composite-key order (the chunk
   * walk's natural order — chunkIdx-major, bit16-minor, duplicate-free), which makes every append
   * strictly ascending. Deltas may arrive out of posting order and use bounded sorted insertion. Not
   * thread-safe; pool per reader or per iterator.
   */
  public static final class ChunkAccumulator {

    private static final int COMPACT_LIMIT = 512;
    /** The keys of a run: as many as fill half of a cache of 32 KiB. */
    private static final int RUN = 2_048;
    private final int compactLimit;

    public ChunkAccumulator() {
      this(COMPACT_LIMIT);
    }

    private ChunkAccumulator(final int compactLimit) {
      this.compactLimit = compactLimit;
    }

    /** For one chunk at a time: all keys a chunk can have stay a run that is read in place. */
    public static ChunkAccumulator forChunkLookup() {
      return new ChunkAccumulator(CHUNK_KEYS);
    }

    private long[] keys = new long[8];
    private int count;
    /** Last appended key, kept as a scalar so the ordering guard needs no bounds-checked array read. */
    private long lastKey;
    private @Nullable Roaring64Bitmap bitmap;
    /** Made by the first long list: most lookups never meet one, and each of them makes an accumulator. */
    private @Nullable LongList longList;

    /** Drop all accumulated state (also called implicitly by {@link #toNodeReferencesAndReset}). */
    public void reset() {
      count = 0;
      bitmap = null;
      if (longList != null) {
        longList.stored = null;
      }
    }

    private LongList longList() {
      LongList list = longList;
      if (list == null) {
        list = new LongList();
        longList = list;
      }
      return list;
    }

    /** The long list that a chunk lookup kept as it is stored, with its deltas, or {@code null}. */
    private @Nullable LongList kept() {
      final LongList list = longList;
      return list == null || list.stored == null
          ? null
          : list;
    }

    /** Turns a long list that was kept as it is stored into the run of its keys. */
    private void readList() {
      final LongList list = kept();
      if (list != null) {
        final byte[] stored = list.stored;
        list.stored = null;
        final int changed = list.changed;
        final char[] decoded = list.ensureChunkKeys(PackedGaps.count(stored, 0) + changed);
        // The keys are read behind the free places, so that the merge never writes over an unread one.
        int merged = PackedGaps.read(stored, 0, list.length, decoded, changed);
        if (changed != 0) {
          merged = PackedGaps.merge(decoded, 0, changed, merged, list.changes, list.removals, 0, changed);
        }
        append(decoded, merged, list.high);
      }
    }

    /** The length of an array for a number of values: the next power of two, so that an array seldom grows. */
    static int roomFor(final int size) {
      return 1 << Integer.SIZE - Integer.numberOfLeadingZeros(size - 1);
    }

    /**
     * Read the next keys of a chunk lookup into {@link #run()}. A long list comes in runs of about {@link #RUN} keys, so
     * that what was decoded is still in the nearest cache when it is used; a shorter one comes as one run.
     *
     * @return the number of keys, 0 behind the last one
     */
    public int nextRun() {
      final LongList list = kept();
      if (list == null) {
        final int all = count;
        count = 0;
        return all;
      }
      final byte[] stored = list.stored;
      final int changed = list.changed;
      final char[] decoded = list.ensureChunkKeys(changed + RUN + PackedGaps.MAX_BLOCK);
      final int parts = PackedGaps.parts(stored, list.length);
      if (list.runPart == parts) {
        return 0;
      }
      int end = changed;
      do {
        PackedGaps.requireNext(stored, list.length, list.runPart, list.runRead, list.runLast);
        final int read = PackedGaps.readPart(stored, list.length, list.runPart++, decoded, end);
        if (read > 0) {
          end += read;
          list.runRead += read;
          list.runLast = decoded[end - 1];
        }
      } while (list.runPart < parts && end < changed + RUN);
      final boolean last = list.runPart == parts;
      if (last) {
        PackedGaps.requireNext(stored, list.length, parts, list.runRead, list.runLast);
      }
      int until = list.runDelta;
      while (until < changed && (last || list.changes[until] <= list.runLast)) {
        until++;
      }
      int from = changed;
      // A run has more keys than a chunk has deltas, so that only behind the last one nothing can be left.
      int size = end - changed;
      if (until != list.runDelta) {
        size = PackedGaps.merge(decoded, 0, changed, size, list.changes, list.removals, list.runDelta, until);
        from = 0;
        list.runDelta = until;
      }
      if (keys.length < size) {
        keys = new long[roomFor(size)];
      }
      final long[] target = keys;
      final long high = list.high;
      for (int index = 0; index != size; index++) {
        target[index] = high | decoded[from + index];
      }
      return size;
    }

    /** The ascending keys that {@link #nextRun} read, until its next call. They are not to be kept. */
    public long[] run() {
      return keys;
    }

    /** The number of keys of a chunk lookup. A long list is counted without reading its keys. */
    public int size() {
      final LongList list = kept();
      if (list == null) {
        return count;
      }
      final byte[] stored = list.stored;
      int size = PackedGaps.size(stored, list.length);
      for (int index = 0; index < list.changed; index++) {
        final boolean removal = list.removals[index];
        if (PackedGaps.contains(stored, 0, list.length, list.changes[index]) == removal) {
          size += removal
              ? -1
              : 1;
        }
      }
      return size;
    }

    /**
     * Whether two lookups of the same chunk have a key in common. Of a long list only those blocks are read that the
     * directory shows to reach a key of the other one.
     */
    public boolean intersects(final ChunkAccumulator other) {
      return addsKeyOf(other) || other.addsKeyOf(this) || sharesStored(other);
    }

    /** Whether one of the deltas adds a key that the other chunk has. */
    private boolean addsKeyOf(final ChunkAccumulator other) {
      final LongList list = kept();
      if (list != null) {
        for (int index = 0; index < list.changed; index++) {
          if (!list.removals[index] && other.has(list.changes[index])) {
            return true;
          }
        }
      }
      return false;
    }

    private boolean has(final int key) {
      final LongList list = kept();
      if (list == null) {
        for (int index = 0; index < count; index++) {
          if ((char) keys[index] == key) {
            return true;
          }
        }
        return false;
      }
      for (int index = 0; index < list.changed; index++) {
        if (list.changes[index] == key) {
          return !list.removals[index];
        }
      }
      return PackedGaps.contains(list.stored, 0, list.length, key);
    }

    /** Whether the lists without what the deltas add have a key in common. */
    private boolean sharesStored(final ChunkAccumulator other) {
      if (other.hasGaps()) {
        return meets(other);
      }
      return hasGaps()
          ? other.meets(this)
          : sharesPart(other);
    }

    private boolean hasGaps() {
      final LongList list = kept();
      return list != null && list.stored[0] == PackedGaps.GAPS_FORMAT;
    }

    /** {@link #sharesStored} with a list of packed gaps, whose keys are not written out. */
    private boolean meets(final ChunkAccumulator other) {
      int part = nextPart(-1, 0);
      if (part == -1) {
        return false;
      }
      final LongList parts = longList();
      final char[] keysOfPart = parts.part;
      final LongList otherList = other.longList();
      final PackedGaps.Walk walk = otherList.walk();
      walk.start(otherList.stored, otherList.length);
      boolean inBlock = walk.nextBlock(keysOfPart[0]);
      while (inBlock) {
        if (walk.meets(keysOfPart, parts.partCount)) {
          if (!removes(walk.key()) && !other.removes(walk.key())) {
            return true;
          }
          walk.at++;
        } else if (walk.at == parts.partCount) {
          part = nextPart(part, walk.key());
          if (part == -1) {
            return false;
          }
          walk.at = 0;
        } else {
          inBlock = walk.nextBlock(keysOfPart[walk.at]);
        }
      }
      return false;
    }

    private boolean removes(final int key) {
      final LongList list = kept();
      return list != null && list.removes(key);
    }

    private boolean sharesPart(final ChunkAccumulator other) {
      int part = nextPart(-1, 0);
      int otherPart = other.nextPart(-1, 0);
      final LongList parts = longList();
      final LongList otherParts = other.longList();
      final char[] keysOfPart = parts.part;
      final char[] otherKeys = otherParts.part;
      int count = parts.partCount;
      int otherCount = otherParts.partCount;
      int at = 0;
      int otherAt = 0;
      while (part != -1 && otherPart != -1) {
        int key = keysOfPart[at];
        int otherKey = otherKeys[otherAt];
        // One step for each key that is passed, without a look at the parts.
        while (true) {
          if (key < otherKey) {
            if (++at == count) {
              break;
            }
            key = keysOfPart[at];
          } else if (key > otherKey) {
            if (++otherAt == otherCount) {
              break;
            }
            otherKey = otherKeys[otherAt];
          } else {
            break;
          }
        }
        if (at == count) {
          part = nextPart(part, otherKey);
          count = parts.partCount;
          at = 0;
        } else if (otherAt == otherCount) {
          otherPart = other.nextPart(otherPart, key);
          otherCount = otherParts.partCount;
          otherAt = 0;
        } else if (!removes(key) && !other.removes(key)) {
          return true;
        } else if (++at == count) {
          part = nextPart(part, otherKey);
          count = parts.partCount;
          at = 0;
        }
      }
      return false;
    }

    /**
     * Read the next part behind one that has a key, and leave out those that end below a key from which on all are
     * wanted.
     *
     * @return the part, or -1 if there is none
     */
    private int nextPart(final int before, final int from) {
      final LongList list = longList();
      final byte[] stored = list.stored;
      if (stored == null) {
        // The run of a short list and its deltas is one part.
        if (before != -1 || count == 0) {
          return -1;
        }
        final char[] run = list.partKeys(count);
        for (int index = 0; index < count; index++) {
          run[index] = (char) keys[index];
        }
        list.partCount = count;
        return 0;
      }
      final char[] part = list.partKeys(PackedGaps.MAX_BLOCK);
      final int parts = PackedGaps.parts(stored, list.length);
      for (int next = before + 1; next < parts; next++) {
        if (next + 1 == parts || PackedGaps.firstOf(stored, next + 1) > from) {
          list.partCount = PackedGaps.readPart(stored, list.length, next, part, 0);
          if (list.partCount > 0) {
            return next;
          }
        }
      }
      return -1;
    }

    private void add(final long key) {
      Roaring64Bitmap spilled = bitmap;
      if (spilled != null) {
        spilled.addLong(key);
        return;
      }
      // The compact result is binary-searched by NodeReferences.contains, so the array MUST come
      // out strictly ascending. It does for a well-formed trie (chunkIdx-major slot order, ascending
      // bit16 within a payload), but that rests on the walk being lex-monotonic — the property the
      // detector/heal machinery exists because we do not assume everywhere. One compare per key buys
      // the guarantee unconditionally: a non-ascending append spills to a bitmap, which is
      // order-insensitive and de-duplicates.
      if (count > 0 && Long.compareUnsigned(key, lastKey) <= 0) {
        spillToBitmap().addLong(key);
        return;
      }
      if (count == keys.length) {
        if (count >= compactLimit) {
          spillToBitmap().addLong(key);
          return;
        }
        keys = Arrays.copyOf(keys, count * 2);
      }
      keys[count++] = key;
      lastKey = key;
    }

    /**
     * Append a posting read from an ordinal column, with the result {@link #add} gives key by key. It
     * is decoded in one pass behind the keys collected so far, or, once they are a bitmap, into the
     * then unused array.
     */
    private void addOrdinals(final HOTLeafPage leaf, final long ref, final long high, final int ordinals) {
      if (ordinals == 1) {
        add(high | leaf.firstPostingOrdinal(ref));
        return;
      }
      if (bitmap == null && count + ordinals > compactLimit) {
        spillToBitmap();
      }
      final int from = count;
      if (keys.length < from + ordinals) {
        keys = Arrays.copyOf(keys, Math.max(keys.length, Integer.highestOneBit(from + ordinals - 1) << 1));
      }
      final long[] target = keys;
      final int ascending = leaf.readPostingOrdinals(ref, high, target, from);
      if (ascending != ordinals) {
        throw new IllegalArgumentException("Posting ordinals must be strictly increasing at " + ascending);
      }
      Roaring64Bitmap spilled = bitmap;
      if (spilled == null && from > 0 && Long.compareUnsigned(target[from], lastKey) <= 0) {
        spilled = spillToBitmap();
      }
      if (spilled != null) {
        for (int i = 0; i < ordinals; i++) {
          spilled.addLong(target[from + i]);
        }
        return;
      }
      count = from + ordinals;
      lastKey = target[count - 1];
    }

    /** Delta order is chronological, so insert within the bounded compact run without spilling. */
    private void addDelta(final long key) {
      if (bitmap != null || count == 0 || Long.compareUnsigned(key, lastKey) > 0) {
        add(key);
        return;
      }
      int low = 0;
      int high = count - 1;
      while (low <= high) {
        final int mid = (low + high) >>> 1;
        final int cmp = Long.compareUnsigned(keys[mid], key);
        if (cmp < 0) {
          low = mid + 1;
        } else if (cmp > 0) {
          high = mid - 1;
        } else {
          return;
        }
      }
      if (count == keys.length) {
        if (count >= compactLimit) {
          spillToBitmap().addLong(key);
          return;
        }
        keys = Arrays.copyOf(keys, count * 2);
      }
      System.arraycopy(keys, low, keys, low + 1, count - low);
      keys[low] = key;
      count++;
      // This key is no greater than lastKey, which remains the sorted run's maximum.
    }

    /** Move everything accumulated so far into a bitmap and switch to it. */
    private Roaring64Bitmap spillToBitmap() {
      final Roaring64Bitmap spilled = new Roaring64Bitmap();
      for (int i = 0; i < count; i++) {
        spilled.addLong(keys[i]);
      }
      bitmap = spilled;
      count = 0;
      return spilled;
    }

    /**
     * Append one chunk payload, expanding each stored bit16 to {@code high | bit16}. Same format
     * handling as {@link #mergePackedSingleBitFromSlot(HOTLeafPage, long, byte[], int, int)}: packed
     * reads straight off slot memory, tombstones and empty payloads are skipped, the (rare) Roaring
     * format round-trips through a heap array.
     *
     * @param leaf the leaf page holding the chunk slot
     * @param ref the slot's packed value handle from {@link HOTLeafPage#valueRef(int)}
     * @param high the pre-shifted chunk base ({@code chunkIdx << 16}, chunkIdx treated unsigned)
     */
    public void addChunk(final HOTLeafPage leaf, final long ref, final long high) {
      // Kept for tests that build a leaf directly and have no reader. Deliberately NOT for
      // production use: with no trie to validate against, a torn slot read cannot be distinguished
      // from real corruption, so it is either merged or rethrown — never retried. Every production
      // caller passes the reader.
      addChunk(leaf, ref, high, null);
    }

    /**
     * Torn-read-aware variant of {@link #addChunk(HOTLeafPage, long, long)} for callers reading an
     * UNPINNED leaf under optimistic stamps. The slot's declared payload length is clamped against the
     * leaf's slot capacity before any allocation, a thrown read is distinguished from real corruption
     * by validating {@code trie}'s current-leaf stamp, and a long list is copied out before it is
     * read, so that its bytes do not change between a check and their use.
     *
     * <p>
     * A {@code false} return means the merge read torn bytes and this accumulator's state can no longer
     * be trusted: the caller must {@link #reset()} and re-walk its aggregate from a validated position.
     * {@code true} means the merge completed — subject to the caller's own batch validation, since the
     * packed fast path merges straight off slot memory.
     *
     * @param leaf the leaf page holding the chunk slot
     * @param ref the slot's packed value handle from {@link HOTLeafPage#valueRef(int)}
     * @param high the pre-shifted chunk base ({@code chunkIdx << 16}, chunkIdx treated unsigned)
     * @param trie the trie reader whose current leaf is {@code leaf}, or {@code null} when the caller
     *        pins pages and torn reads are impossible
     * @return {@code false} iff a torn read was detected and the accumulator must be reset
     */
    public boolean addChunk(final HOTLeafPage leaf, final long ref, final long high,
        final @Nullable HOTTrieReader trie) {
      try {
        return addChunkFromSlot(leaf, ref, high, trie);
      } catch (RuntimeException e) {
        if (trie == null || trie.validateCurrentLeaf()) {
          throw e; // stable bytes — genuine corruption, not a torn read
        }
        return false;
      }
    }

    /**
     * Apply one delta slot ({@code C ‖ suffix}): add or remove its node keys in chunk {@code chunkIdx}.
     *
     * @return {@code false} on a torn read (the caller restarts the walk)
     */
    public boolean applyDelta(final HOTLeafPage leaf, final long ref, final long chunkIdx, final long suffix,
        final @Nullable HOTTrieReader trie) {
      try {
        final long bit = readDeltaBit(leaf, ref);
        if (bit >= 0) {
          final long key = (chunkIdx << 16) | bit;
          final LongList list = kept();
          if (list != null) {
            list.change((int) bit, PostingDeltas.isRemove(suffix));
          } else if (PostingDeltas.isRemove(suffix)) {
            remove(key);
          } else {
            addDelta(key);
          }
        }
        return true;
      } catch (RuntimeException e) {
        if (trie == null || trie.validateCurrentLeaf()) {
          throw e;
        }
        return false;
      }
    }

    private void remove(final long key) {
      final Roaring64Bitmap spilled = bitmap;
      if (spilled != null) {
        spilled.removeLong(key);
        return;
      }
      int low = 0;
      int high = count - 1;
      while (low <= high) {
        final int mid = (low + high) >>> 1;
        final int cmp = Long.compareUnsigned(keys[mid], key);
        if (cmp < 0) {
          low = mid + 1;
        } else if (cmp > 0) {
          high = mid - 1;
        } else {
          System.arraycopy(keys, mid + 1, keys, mid, count - mid - 1);
          count--;
          if (count > 0) {
            lastKey = keys[count - 1];
          }
          return;
        }
      }
    }

    // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
    // Splitting it changes what the compiler inlines there.
    @SuppressWarnings("java:S3776")
    private boolean addChunkFromSlot(final HOTLeafPage leaf, final long ref, final long high,
        final @Nullable HOTTrieReader trie) {
      readList();
      final int length = HOTLeafPage.refLength(ref);
      if (length < 0) {
        throw new IllegalStateException("Chunk slot does not address a readable value");
      }
      if (length == 0) {
        throw new IllegalArgumentException("Posting-list chunk payload must not be empty");
      }
      final int ordinals = HOTLeafPage.postingOrdinalCount(ref);
      if (ordinals >= 0) {
        addOrdinals(leaf, ref, high, ordinals);
        return true;
      }
      if (length > leaf.slotCapacity()) {
        // A payload no slot can hold: on a torn read the wrapper's validation fails and the caller
        // retries; on stable bytes this escapes as the storage corruption it is.
        throw new IllegalStateException(
            "Chunk payload of " + length + " bytes exceeds the slot capacity of " + leaf.slotCapacity() + " bytes");
      }
      final byte format = leaf.refByteAt(ref, 0);
      if (format == TOMBSTONE_FORMAT) {
        if (length != 1) {
          throw new IllegalArgumentException("Tombstone payload must be exactly one byte, but slot has " + length);
        }
        return true;
      }
      if (format == PACKED_FORMAT) {
        if (length < 2) {
          throw new IllegalArgumentException("Packed payload has no count byte: length=" + length);
        }
        final int chunkCount = leaf.refByteAt(ref, 1) & 0xFF;
        if (chunkCount == 0 || chunkCount > PACKED_THRESHOLD) {
          throw new IllegalArgumentException("Packed count must be in [1, " + PACKED_THRESHOLD + "]: " + chunkCount);
        }
        final int requiredLength = 2 + chunkCount * Long.BYTES;
        if (requiredLength != length) {
          // Canonical slot payloads have neither truncation nor ignored trailing bytes. Treat both
          // as corruption: accepting the latter could let an interrupted rewrite hide postings.
          throw new IllegalArgumentException(
              "Packed count " + chunkCount + " requires exactly " + requiredLength + " bytes but slot has " + length);
        }
        long previousBit16 = 0L;
        for (int i = 0; i < chunkCount; i++) {
          final long bit16 = requireChunkBit16(leaf.refLongBEAt(ref, 2 + i * Long.BYTES));
          if (i > 0 && Long.compareUnsigned(previousBit16, bit16) >= 0) {
            throw new IllegalArgumentException(
                "Packed posting-list chunk bits must be strictly increasing at entries " + (i - 1) + " and " + i);
          }
          add(high | bit16);
          previousBit16 = bit16;
        }
        return true;
      }
      if (PackedGaps.isLong(format)) {
        final LongList list = longList();
        if (list.payload.length < length) {
          list.payload = new byte[roomFor(length)];
        }
        // The list is read from the copy, so that bytes of a torn read are refused like a damaged list.
        leaf.copyRefInto(ref, 0, list.payload, 0, length);
        addLong(list.payload, length, high);
        return true;
      }
      if (format == REFERENCED_FORMAT) {
        if (length != REFERENCED_LENGTH) {
          throw new IllegalArgumentException(
              "Referenced chunk marker must be " + REFERENCED_LENGTH + " bytes, but slot has " + length);
        }
        if (trie == null) {
          throw new IllegalStateException("a referenced posting chunk needs a trie reader to resolve its side page");
        }
        final long refKey = referencedKey(leaf, ref);
        final int payloadLength = referencedPayloadLength(leaf, ref);
        final byte[] payload = resolveReferencedPayload(leaf, refKey, payloadLength, referencedPayloadHash(leaf, ref),
            trie.resourceConfig(), trie::readSideOverflowPage);
        if (!trie.validateCurrentLeaf()) {
          return false; // the marker (and so the side reference) may have been torn — restart the walk
        }
        return addChunkFromBytes(payload, high);
      }
      throw new IllegalArgumentException("Unknown NodeReferences format: " + format);
    }

    /** The heap-array twin of {@code addChunkFromSlot} for a resolved referenced payload. */
    private boolean addChunkFromBytes(final byte[] bytes, final long high) {
      if (bytes.length == 0) {
        throw new IllegalArgumentException("Posting-list chunk payload must not be empty");
      }
      final byte format = bytes[0];
      if (format == TOMBSTONE_FORMAT) {
        if (bytes.length != 1) {
          throw new IllegalArgumentException("Referenced tombstone payload must be exactly one byte");
        }
        return true;
      }
      if (format == PACKED_FORMAT) {
        return addPackedChunkFromBytes(bytes, high);
      }
      if (PackedGaps.isLong(format)) {
        addLong(bytes, bytes.length, high);
        return true;
      }
      throw new IllegalArgumentException("Unknown NodeReferences format in a referenced payload: " + format);
    }

    /** Add a long list. A chunk lookup keeps it as it is stored until its keys are asked for. */
    private void addLong(final byte[] bytes, final int length, final long high) {
      if (compactLimit == CHUNK_KEYS && count == 0 && bitmap == null) {
        longList().keep(bytes, length, high);
        return;
      }
      final int stored = PackedGaps.count(bytes, 0);
      if (bitmap != null || count + stored > compactLimit) {
        addToBitmap(bytes, length, high, bitmap != null
            ? bitmap
            : spillToBitmap());
        return;
      }
      final char[] decoded = longList().ensureChunkKeys(stored);
      append(decoded, PackedGaps.read(bytes, 0, length, decoded, 0), high);
    }

    /** Block by block, so that the keys of a block are still in the nearest cache when they are added. */
    private void addToBitmap(final byte[] bytes, final int length, final long high, final Roaring64Bitmap target) {
      final char[] decoded = longList().partKeys(PackedGaps.MAX_BLOCK);
      final int parts = PackedGaps.parts(bytes, length);
      int read = 0;
      int last = -1;
      for (int next = 0; next < parts; next++) {
        PackedGaps.requireNext(bytes, length, next, read, last);
        final int size = PackedGaps.readPart(bytes, length, next, decoded, 0);
        for (int index = 0; index < size; index++) {
          target.addLong(high | decoded[index]);
        }
        if (size > 0) {
          last = decoded[size - 1];
          read += size;
        }
      }
      PackedGaps.requireNext(bytes, length, parts, read, last);
    }

    /** Append the keys of a long list that fit behind the compact run. Without the order of a run it becomes a bitmap. */
    private void append(final char[] decoded, final int stored, final long high) {
      if (stored == 0) {
        return;
      }
      final int from = count;
      if (from > 0 && Long.compareUnsigned(high | decoded[0], lastKey) <= 0) {
        final Roaring64Bitmap spilled = spillToBitmap();
        for (int i = 0; i != stored; i++) {
          spilled.addLong(high | decoded[i]);
        }
        return;
      }
      count = from + stored;
      if (keys.length < count) {
        keys = Arrays.copyOf(keys, roomFor(count));
      }
      final long[] target = keys;
      for (int i = 0; i < stored; i++) {
        target[from + i] = high | decoded[i];
      }
      lastKey = target[count - 1];
    }

    private boolean addPackedChunkFromBytes(final byte[] bytes, final long high) {
      if (bytes.length < 2) {
        throw new IllegalArgumentException("Packed referenced payload has no count byte");
      }
      final int chunkCount = bytes[1] & 0xFF;
      if (chunkCount == 0 || chunkCount > PACKED_THRESHOLD || 2 + chunkCount * Long.BYTES != bytes.length) {
        throw new IllegalArgumentException(
            "Packed referenced payload is malformed: count=" + chunkCount + ", length=" + bytes.length);
      }
      long previousBit16 = 0L;
      for (int i = 0; i < chunkCount; i++) {
        final long bit16 = requireChunkBit16(readKeyBE(bytes, 2 + i * Long.BYTES));
        if (i > 0 && Long.compareUnsigned(previousBit16, bit16) >= 0) {
          throw new IllegalArgumentException("Packed posting-list chunk bits must be strictly increasing");
        }
        add(high | bit16);
        previousBit16 = bit16;
      }
      return true;
    }

    /** Whether the accumulated chunk is still a compact ascending run rather than a spilled bitmap. */
    public boolean isCompact() {
      return bitmap == null; // the one list of a lookup has the order of a run
    }

    /** Number of keys in the compact run; meaningful only while {@link #isCompact()}. */
    public int compactCount() {
      readList();
      return count;
    }

    /**
     * The live compact run while {@link #isCompact()}, valid up to {@link #compactCount()} until the
     * next add or reset. Callers consume it in place instead of paying
     * {@link #toNodeReferencesAndReset}'s copy, order re-check and object per chunk; they must not
     * retain the array.
     */
    public long[] compactKeys() {
      readList();
      return keys;
    }

    /**
     * Emit the accumulated result — compact for small packed lists, otherwise bitmap-backed — and reset
     * for reuse. {@code null} when nothing live was accumulated.
     */
    public @Nullable NodeReferences toNodeReferencesAndReset() {
      readList();
      final Roaring64Bitmap spilled = bitmap;
      if (spilled != null) {
        reset();
        return spilled.isEmpty()
            ? null
            : NodeReferences.owning(spilled);
      }
      final int resultCount = count;
      if (resultCount == 0) {
        return null;
      }
      count = 0;
      return NodeReferences.ofSortedArray(Arrays.copyOf(keys, resultCount));
    }
  }

  /**
   * Identity sentinel returned by the allocating
   * {@link #mergePackedSingleBitFromSlot(HOTLeafPage, long, byte[], int, int)} API when the new bit
   * is already present in the slot's packed set — the caller skips the slot rewrite entirely. A
   * distinct sentinel is needed because the payload is still in slot memory: there is no existing
   * array to hand back by identity the way a copying merge would.
   */
  public static final byte[] MERGE_UNCHANGED = new byte[0];

  /** Largest canonical packed payload, including its format and count bytes. */
  public static final int MAX_PACKED_PAYLOAD_LENGTH = 2 + PACKED_THRESHOLD * Long.BYTES;

  /** The scratch-based packed merge did not see two qualifying packed payload shapes. */
  public static final int PACKED_MERGE_NOT_APPLICABLE = -1;

  /** The scratch-based packed merge found the incoming bit in the resident payload already. */
  public static final int PACKED_MERGE_UNCHANGED = 0;

  /** {@link #removePackedSingleBitFromSlot} did not see a packed payload. */
  public static final int PACKED_REMOVE_NOT_APPLICABLE = -1;

  /** The packed payload is valid, but does not contain the requested bit. */
  public static final int PACKED_REMOVE_ABSENT = -2;

  /** The requested bit was the packed payload's final entry; the caller must delete the slot. */
  public static final int PACKED_REMOVE_EMPTY = 0;

  /**
   * Single-bit packed merge against a payload still resident in its leaf slot: binary-search and
   * splice directly off slot memory via the leaf's value-ref accessors. This is the insert-time hot
   * path — every listener-driven index insert merges a single-bit payload into its chunk bucket, and
   * the copying variant first materialized the whole existing bucket (up to {@code 2 + 64*8} bytes)
   * just to read it.
   *
   * @param leaf the leaf holding the existing payload
   * @param ref the slot's packed value handle from {@link HOTLeafPage#valueRef(int)}
   * @param newValue buffer holding the new single-entry packed payload
   * @param newOffset offset of the payload in {@code newValue}
   * @param newLen length of the payload
   * @return {@link #MERGE_UNCHANGED} when the bit is already present; a freshly built merged payload
   *         otherwise; {@code null} when the shapes don't qualify (caller falls back to the copying
   *         slow path)
   */
  public static byte @Nullable [] mergePackedSingleBitFromSlot(final HOTLeafPage leaf, final long ref,
      final byte[] newValue, final int newOffset, final int newLen) {
    final int mergePlan = packedSingleBitMergePlan(leaf, ref, newValue, newOffset, newLen);
    if (mergePlan == PACKED_MERGE_NOT_APPLICABLE) {
      return null;
    }
    if (mergePlan == PACKED_MERGE_UNCHANGED) {
      return MERGE_UNCHANGED;
    }

    final int resultLen = HOTLeafPage.refLength(ref) + Long.BYTES;
    final byte[] merged = new byte[resultLen];
    writePackedSingleBitMerge(leaf, ref, newValue, newOffset, mergePlan - 1, merged, 0, resultLen);
    return merged;
  }

  /**
   * Allocation-free twin of
   * {@link #mergePackedSingleBitFromSlot(HOTLeafPage, long, byte[], int, int)}. A positive return is
   * the exact payload length written at {@code scratchOffset}; primitive status values distinguish a
   * non-qualifying shape and an unchanged set without allocating a carrier.
   *
   * <p>
   * The complete resident packed payload is range- and ordering-validated before the first scratch
   * byte is written. A corruption failure therefore leaves caller-owned scratch unchanged. Neither
   * input array is retained.
   * </p>
   *
   * @param leaf the leaf holding the existing payload
   * @param ref the slot's packed value handle from {@link HOTLeafPage#valueRef(int)}
   * @param newValue buffer holding the new single-entry packed payload
   * @param newOffset offset of the payload in {@code newValue}
   * @param newLen length of the payload
   * @param scratch caller-owned result buffer
   * @param scratchOffset first result byte in {@code scratch}
   * @return {@link #PACKED_MERGE_NOT_APPLICABLE}, {@link #PACKED_MERGE_UNCHANGED}, or the positive
   *         exact result length written into {@code scratch}
   * @throws IllegalArgumentException if the incoming bit or a resident packed payload is malformed
   * @throws IndexOutOfBoundsException if an input range is invalid or a required result does not fit
   */
  public static int mergePackedSingleBitFromSlot(final HOTLeafPage leaf, final long ref, final byte[] newValue,
      final int newOffset, final int newLen, final byte[] scratch, final int scratchOffset) {
    requireNonNull(scratch, "scratch cannot be null");
    if (scratchOffset < 0 || scratchOffset > scratch.length) {
      throw new IndexOutOfBoundsException("scratchOffset=" + scratchOffset + " scratch.length=" + scratch.length);
    }

    final int mergePlan = packedSingleBitMergePlan(leaf, ref, newValue, newOffset, newLen);
    if (mergePlan <= PACKED_MERGE_UNCHANGED) {
      return mergePlan;
    }

    final int resultLen = HOTLeafPage.refLength(ref) + Long.BYTES;
    if (scratchOffset > scratch.length - resultLen) {
      throw new IndexOutOfBoundsException("Packed merge result of " + resultLen
          + " bytes does not fit scratch at offset " + scratchOffset + " (length=" + scratch.length + ')');
    }
    writePackedSingleBitMerge(leaf, ref, newValue, newOffset, mergePlan - 1, scratch, scratchOffset, resultLen);
    return resultLen;
  }

  /**
   * Validate both merge inputs and return {@code insertionIndex + 1}, or a primitive merge status.
   * Returning the shifted index reserves zero for the unchanged result. Allocation-free, and writes
   * nothing: a caller which only asks whether the bit is new stops here.
   *
   * @param leaf the leaf holding the existing payload
   * @param ref the slot's packed value handle from {@link HOTLeafPage#valueRef(int)}
   * @param newValue buffer holding the new single-entry packed payload
   * @param newOffset offset of the payload in {@code newValue}
   * @param newLen length of the payload
   * @return {@link #PACKED_MERGE_NOT_APPLICABLE}, {@link #PACKED_MERGE_UNCHANGED}, or a positive
   *         value if the bit is new
   * @throws IllegalArgumentException if the incoming bit or a resident packed payload is malformed
   * @throws IndexOutOfBoundsException if an input range is invalid
   */
  public static int packedSingleBitMergePlan(final HOTLeafPage leaf, final long ref, final byte[] newValue,
      final int newOffset, final int newLen) {
    requireNonNull(leaf, "leaf cannot be null");
    requireNonNull(newValue, "newValue cannot be null");
    if (newOffset < 0 || newLen < 0 || newOffset > newValue.length - newLen) {
      throw new IndexOutOfBoundsException(
          "newOffset=" + newOffset + " newLen=" + newLen + " newValue.length=" + newValue.length);
    }

    // New value must be a single-entry packed payload: [PACKED][count=1][key:8] == 10 bytes.
    if (newLen != 2 + Long.BYTES || newValue[newOffset] != PACKED_FORMAT || newValue[newOffset + 1] != 1) {
      return PACKED_MERGE_NOT_APPLICABLE;
    }
    final int existingLen = HOTLeafPage.refLength(ref);
    if (existingLen < 2 || leaf.refByteAt(ref, 0) != PACKED_FORMAT) {
      return PACKED_MERGE_NOT_APPLICABLE;
    }
    final int count = leaf.refByteAt(ref, 1) & 0xFF;
    if (count == 0 || count > PACKED_THRESHOLD) {
      throw new IllegalArgumentException("Packed count must be in [1, " + PACKED_THRESHOLD + "]: " + count);
    }
    if (existingLen != 2 + count * Long.BYTES) {
      throw new IllegalArgumentException("Packed count " + count + " requires exactly " + (2 + count * Long.BYTES)
          + " bytes but slot has " + existingLen);
    }
    final long newKey = requireChunkBit16(readKeyBE(newValue, newOffset + 2));

    // Validate canonical strict ordering while locating the insertion point. Packed chunks contain
    // at most 64 entries, so this bounded linear pass is cheaper than letting a malformed ordering
    // make binary search silently miss an existing posting and is allocation-free on the hot path.
    int insertionIndex = count;
    boolean alreadyPresent = false;
    long previousKey = 0L;
    for (int i = 0; i < count; i++) {
      final long existingKey = requireChunkBit16(leaf.refLongBEAt(ref, 2 + i * Long.BYTES));
      if (i > 0 && Long.compareUnsigned(previousKey, existingKey) >= 0) {
        throw new IllegalArgumentException(
            "Packed posting keys must be strictly increasing at entries " + (i - 1) + " and " + i);
      }
      final int comparison = Long.compareUnsigned(existingKey, newKey);
      if (comparison == 0) {
        // Do not return until the bounded scan has validated the entire resident payload. A corrupt
        // suffix must not be hidden merely because the incoming bit happens to occur before it.
        alreadyPresent = true;
      }
      if (comparison > 0 && insertionIndex == count) {
        insertionIndex = i;
      }
      previousKey = existingKey;
    }

    if (alreadyPresent) {
      return PACKED_MERGE_UNCHANGED;
    }

    // A full bucket must switch representation, but only after its resident entries have passed
    // the same canonical/range validation as every smaller packed bucket. Returning early above the
    // scan would let a corrupt 64-entry payload escape into the copying fallback.
    if (count == PACKED_THRESHOLD) {
      return PACKED_MERGE_NOT_APPLICABLE;
    }

    return insertionIndex + 1;
  }

  /** Write one already-validated merge plan into caller-owned storage. */
  private static void writePackedSingleBitMerge(final HOTLeafPage leaf, final long ref, final byte[] newValue,
      final int newOffset, final int insertionIndex, final byte[] destination, final int destinationOffset,
      final int resultLen) {
    final int count = (HOTLeafPage.refLength(ref) - 2) / Long.BYTES;
    final long newKey = readKeyBE(newValue, newOffset + 2);
    destination[destinationOffset] = PACKED_FORMAT;
    destination[destinationOffset + 1] = (byte) (count + 1);
    final int insAt = destinationOffset + 2 + insertionIndex * Long.BYTES;
    if (insertionIndex > 0) {
      leaf.copyRefInto(ref, 2, destination, destinationOffset + 2, insertionIndex * Long.BYTES);
    }
    writeKeyBE(destination, insAt, newKey);
    if (insertionIndex < count) {
      leaf.copyRefInto(ref, 2 + insertionIndex * Long.BYTES, destination, insAt + Long.BYTES,
          (count - insertionIndex) * Long.BYTES);
    }
    assert resultLen == 2 + (count + 1) * Long.BYTES;
  }

  /**
   * Remove one posting bit from a packed payload while it is still resident in a HOT leaf slot.
   *
   * <p>
   * The applicable path is allocation-free: it validates the packed header, binary-searches the
   * sorted unsigned keys through {@link HOTLeafPage#refLongBEAt(long, int)}, and splices the two
   * surviving ranges directly into caller-owned scratch. The returned positive value is the exact
   * payload length written at {@code scratchOffset}. Primitive status constants distinguish a
   * different representation, an absent bit, and removal of the final bit without allocating a result
   * carrier.
   * </p>
   *
   * <p>
   * A payload bearing the packed marker must be canonical: its count is in
   * {@code [1, PACKED_THRESHOLD]} and its stored length is exactly {@code 2 + count * 8}. Violations
   * fail loudly instead of falling through to a copying path that could mistake corrupt postings for
   * an absent bit.
   * </p>
   *
   * @param leaf leaf holding the existing payload
   * @param ref packed value handle returned by {@link HOTLeafPage#valueRef(int)}
   * @param bit posting bit to remove, in the chunk-local unsigned-16-bit domain
   * @param scratch caller-owned destination for a non-empty result
   * @param scratchOffset first destination byte in {@code scratch}
   * @return {@link #PACKED_REMOVE_NOT_APPLICABLE}, {@link #PACKED_REMOVE_ABSENT},
   *         {@link #PACKED_REMOVE_EMPTY}, or the positive result length written to scratch
   * @throws IllegalArgumentException if {@code bit}, {@code ref}, or a packed payload is malformed
   * @throws IndexOutOfBoundsException if a required result does not fit in {@code scratch}
   */
  public static int removePackedSingleBitFromSlot(final HOTLeafPage leaf, final long ref, final long bit,
      final byte[] scratch, final int scratchOffset) {
    requireNonNull(leaf, "leaf cannot be null");
    requireNonNull(scratch, "scratch cannot be null");
    if ((bit & ~0xFFFFL) != 0L) {
      throw new IllegalArgumentException("posting-list chunk bit must be in [0, 65535]: " + bit);
    }
    if (scratchOffset < 0 || scratchOffset > scratch.length) {
      throw new IndexOutOfBoundsException("scratchOffset=" + scratchOffset + " scratch.length=" + scratch.length);
    }

    final int existingLen = HOTLeafPage.refLength(ref);
    if (existingLen < 0) {
      throw new IllegalArgumentException("Unreadable HOT leaf value reference");
    }
    if (existingLen == 0 || leaf.refByteAt(ref, 0) != PACKED_FORMAT) {
      return PACKED_REMOVE_NOT_APPLICABLE;
    }
    if (existingLen < 2) {
      throw new IllegalArgumentException("Packed payload has no count byte: length=" + existingLen);
    }

    final int count = leaf.refByteAt(ref, 1) & 0xFF;
    if (count == 0 || count > PACKED_THRESHOLD) {
      throw new IllegalArgumentException("Packed count must be in [1, " + PACKED_THRESHOLD + "]: " + count);
    }
    final int requiredLen = 2 + count * Long.BYTES;
    if (existingLen != requiredLen) {
      throw new IllegalArgumentException(
          "Packed count " + count + " requires exactly " + requiredLen + " bytes but slot has " + existingLen);
    }

    int removalIndex = -1;
    long previousKey = 0L;
    for (int i = 0; i < count; i++) {
      final long existingKey = requireChunkBit16(leaf.refLongBEAt(ref, 2 + i * Long.BYTES));
      if (i > 0 && Long.compareUnsigned(previousKey, existingKey) >= 0) {
        throw new IllegalArgumentException(
            "Packed posting keys must be strictly increasing at entries " + (i - 1) + " and " + i);
      }
      if (existingKey == bit) {
        removalIndex = i;
      }
      previousKey = existingKey;
    }
    if (removalIndex < 0) {
      return PACKED_REMOVE_ABSENT;
    }
    if (count == 1) {
      return PACKED_REMOVE_EMPTY;
    }

    final int resultLen = existingLen - Long.BYTES;
    if (scratchOffset > scratch.length - resultLen) {
      throw new IndexOutOfBoundsException("Packed removal result of " + resultLen
          + " bytes does not fit scratch at offset " + scratchOffset + " (length=" + scratch.length + ')');
    }
    scratch[scratchOffset] = PACKED_FORMAT;
    scratch[scratchOffset + 1] = (byte) (count - 1);

    final int prefixBytes = removalIndex * Long.BYTES;
    if (prefixBytes > 0) {
      leaf.copyRefInto(ref, 2, scratch, scratchOffset + 2, prefixBytes);
    }
    final int suffixEntries = count - removalIndex - 1;
    if (suffixEntries > 0) {
      leaf.copyRefInto(ref, 2 + (removalIndex + 1) * Long.BYTES, scratch, scratchOffset + 2 + prefixBytes,
          suffixEntries * Long.BYTES);
    }
    return resultLen;
  }

  /**
   * {@link #isTombstone(byte[], int, int)} against a payload still resident in its leaf slot.
   *
   * @param leaf the leaf holding the payload
   * @param ref the slot's packed value handle from {@link HOTLeafPage#valueRef(int)}
   * @return {@code true} iff the payload is the single-byte tombstone marker
   */
  public static boolean isTombstone(final HOTLeafPage leaf, final long ref) {
    return HOTLeafPage.refLength(ref) == 1 && leaf.refByteAt(ref, 0) == TOMBSTONE_FORMAT;
  }


  /**
   * {@link #isTombstone(byte[], int, int)} over a slot value still in off-heap memory.
   *
   * <p>
   * Allocation-free: the predicate reads one byte, so callers that only need to classify a value must
   * not copy the whole payload out first. The sliding-snapshot carry-forward runs this per entry of
   * an aging fragment on the default commit path, where values are serialized bitmaps or projection
   * descriptors — copying each one to test a single byte is pure garbage.
   * </p>
   *
   * @param value the slot value slice ({@code byteSize() == 0} for an absent value)
   * @return {@code true} if the slice is the single-byte tombstone marker
   */
  public static boolean isTombstone(final MemorySegment value) {
    return value.byteSize() == 1 && value.get(ValueLayout.JAVA_BYTE, 0) == TOMBSTONE_FORMAT;
  }

  /**
   * Validate the domain stored inside one posting-list chunk before combining it with the chunk
   * index. Silently masking a wider value would alias it to an unrelated posting.
   */
  private static long requireChunkBit16(final long bit16) {
    if ((bit16 & ~0xFFFFL) != 0L) {
      throw new IllegalArgumentException(
          "Posting-list chunk bit must be in [0, 65535]: " + Long.toUnsignedString(bit16));
    }
    return bit16;
  }

  /** Validate a deserialized chunk by its maximum unsigned value, without an iterator or copy. */
  private static NodeReferences requireChunkReferences16(final NodeReferences references) {
    final Roaring64Bitmap bitmap = references.getNodeKeys();
    if (!bitmap.isEmpty()) {
      requireChunkBit16(bitmap.last());
    }
    return references;
  }

  /**
   * Merges two NodeReferences (OR operation on bitmaps).
   *
   * <p>
   * <b>WARNING: This method mutates {@code a} in-place.</b> The bitmap of {@code a} is modified by
   * OR-ing in the entries from {@code b}. If you need both originals unchanged, clone {@code a}
   * before calling this method.
   * </p>
   *
   * @param a the references to merge INTO (modified in-place)
   * @param b the references to merge from (not modified)
   * @return {@code a} after modification
   */
  public static NodeReferences merge(NodeReferences a, NodeReferences b) {
    a.getNodeKeys().or(b.getNodeKeys());
    return a;
  }


  private static long readKeyBE(final byte[] b, final int p) {
    return ((long) (b[p] & 0xFF) << 56) | ((long) (b[p + 1] & 0xFF) << 48) | ((long) (b[p + 2] & 0xFF) << 40)
        | ((long) (b[p + 3] & 0xFF) << 32) | ((long) (b[p + 4] & 0xFF) << 24) | ((long) (b[p + 5] & 0xFF) << 16)
        | ((long) (b[p + 6] & 0xFF) << 8) | ((long) (b[p + 7] & 0xFF));
  }

  private static void writeKeyBE(final byte[] b, final int p, final long key) {
    b[p] = (byte) (key >>> 56);
    b[p + 1] = (byte) (key >>> 48);
    b[p + 2] = (byte) (key >>> 40);
    b[p + 3] = (byte) (key >>> 32);
    b[p + 4] = (byte) (key >>> 24);
    b[p + 5] = (byte) (key >>> 16);
    b[p + 6] = (byte) (key >>> 8);
    b[p + 7] = (byte) key;
  }

  // ==================== Private Methods ====================

  private static byte[] serializePacked(Roaring64Bitmap bitmap, int count) {
    // Format: [PACKED_FORMAT:1][count:1][nodeKey0:8]...[nodeKeyN:8]
    byte[] buf = new byte[2 + count * 8];
    serializePacked(bitmap, count, buf, 0);
    return buf;
  }

  private static int serializePacked(Roaring64Bitmap bitmap, int count, byte[] dest, int offset) {
    int start = offset;
    dest[offset++] = PACKED_FORMAT;
    dest[offset++] = (byte) count;

    LongIterator iter = bitmap.getLongIterator();
    while (iter.hasNext()) {
      long key = iter.next();
      // Write big-endian long
      dest[offset++] = (byte) (key >>> 56);
      dest[offset++] = (byte) (key >>> 48);
      dest[offset++] = (byte) (key >>> 40);
      dest[offset++] = (byte) (key >>> 32);
      dest[offset++] = (byte) (key >>> 24);
      dest[offset++] = (byte) (key >>> 16);
      dest[offset++] = (byte) (key >>> 8);
      dest[offset++] = (byte) key;
    }

    return offset - start;
  }

  private static int serializeLong(final Roaring64Bitmap bitmap, final int count, final byte[] dest,
      final int offset) {
    requireChunkBit16(bitmap.last());
    final char[] keys = new char[count];
    final LongIterator iterator = bitmap.getLongIterator();
    for (int i = 0; i < count; i++) {
      keys[i] = (char) iterator.next();
    }
    return PackedGaps.write(keys, 0, count, dest, offset);
  }

  private static NodeReferences deserializePacked(byte[] bytes, int offset, int length) {
    if (length < 1) {
      throw new IllegalArgumentException("Packed payload has no count byte");
    }

    final int count = bytes[offset] & 0xFF;
    if (count == 0 || count > PACKED_THRESHOLD) {
      throw new IllegalArgumentException("Packed count must be in [1, " + PACKED_THRESHOLD + "]: " + count);
    }

    // Canonical packed payloads have neither truncation nor ignored trailing bytes.
    final int requiredBytes = 1 + count * 8;
    if (requiredBytes != length) {
      throw new IllegalArgumentException(
          "Packed count " + count + " requires exactly " + requiredBytes + " bytes but has " + length);
    }

    final Roaring64Bitmap bitmap = new Roaring64Bitmap();

    int pos = offset + 1;
    long previousKey = 0L;
    for (int i = 0; i < count; i++) {
      final long key = readKeyBE(bytes, pos);
      if (i > 0 && Long.compareUnsigned(previousKey, key) >= 0) {
        throw new IllegalArgumentException(
            "Packed keys must be strictly increasing at entries " + (i - 1) + " and " + i);
      }
      bitmap.addLong(key);
      previousKey = key;
      pos += 8;
    }

    return NodeReferences.owning(bitmap);
  }
}
