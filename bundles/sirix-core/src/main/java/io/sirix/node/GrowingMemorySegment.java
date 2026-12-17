package io.sirix.node;

import io.sirix.cache.ScratchLease;
import io.sirix.cache.ScratchUse;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;

/**
 * A wrapper around MemorySegment that automatically grows when writes exceed the current capacity.
 * <p>
 * <b>Memory Management:</b> three backings, chosen at construction.
 * <ul>
 * <li><b>Heap</b> (the default): a {@code byte[]} behind {@link MemorySegment#ofArray}, for small
 * temporary encodes. Reclaimed by the GC; {@link #close()} does nothing.</li>
 * <li><b>Allocator scratch</b> ({@link #ofScratch}): native memory borrowed through a
 * {@link ScratchLease}, for buffers that are large or written to a file. Growth borrows the next
 * capacity, carries the written prefix over and returns the smaller buffer; {@link #close()}
 * returns the borrow, and nothing read from the segment may be used after it.</li>
 * <li><b>Arena</b>: native memory of an arena the caller manages.</li>
 * </ul>
 * <p>
 * All node classes use UNALIGNED ValueLayouts, so heap-backed segments work correctly without
 * alignment requirements.
 */
public class GrowingMemorySegment {
  private static final int INITIAL_CAPACITY = 1024; // 1KB initial size
  private static final int GROWTH_FACTOR = 2; // Double the size when growing
  private static final long ALIGNMENT = 8; // 8-byte alignment for arena-backed segments
  private static final MemorySegment EMPTY_SEGMENT = MemorySegment.ofArray(new byte[0]);

  /**
   * Exact used-length views up to this size are cached after a writer observes more than one length.
   * Sixteen covers every primitive number encoding (type byte plus at most ten varint bytes) while
   * keeping the lazily allocated cache small for general-purpose writers.
   */
  private static final int SMALL_USED_VIEW_CACHE_LIMIT = 16;

  private final Arena arena;

  /**
   * Holds the borrowed buffer of a scratch-backed segment; {@code null} for heap and arena backing.
   */
  private final @Nullable ScratchLease lease;

  private MemorySegment segment;

  /**
   * The array behind {@link #segment} of a heap-backed segment, {@code null} otherwise. Kept beside
   * the segment because asking the segment for it allocates an {@code Optional} per call, which a
   * hash computation would pay per record.
   */
  private byte @Nullable [] heapArray;

  private long position;
  private long capacity;

  /** Most recently requested exact used-length view. */
  private MemorySegment lastUsedView;

  /** Logical length represented by {@link #lastUsedView}. */
  private long lastUsedViewSize = -1;

  /**
   * Exact views for recurring small logical lengths. Allocated only after two different small lengths
   * are requested, so one-shot serializers pay no extra array allocation.
   */
  private MemorySegment[] smallUsedViews;

  // Flag to indicate if we're using heap-backed segments (no arena management needed)
  private final boolean heapBacked;

  /**
   * Create a new GrowingMemorySegment with default initial capacity. Uses heap-backed memory for
   * efficient GC reclamation.
   */
  public GrowingMemorySegment() {
    this(INITIAL_CAPACITY);
  }

  /**
   * Create a new GrowingMemorySegment with specified initial capacity. Uses heap-backed memory
   * (MemorySegment.ofArray) for efficient GC reclamation. This avoids Arena.ofAuto() proliferation
   * and direct buffer exhaustion.
   * 
   * @param initialCapacity the initial capacity in bytes
   */
  public GrowingMemorySegment(int initialCapacity) {
    this.arena = null; // No arena needed for heap-backed segments
    this.lease = null;
    this.heapBacked = true;
    this.capacity = initialCapacity;
    // Use heap-backed segment - no Arena needed, GC handles cleanup
    this.heapArray = new byte[initialCapacity];
    this.segment = MemorySegment.ofArray(heapArray);
    this.position = 0;
  }

  /**
   * Create a new GrowingMemorySegment with specified Arena and initial capacity. Uses off-heap memory
   * with 8-byte alignment. The caller is responsible for managing the arena's lifecycle.
   * 
   * @param arena the arena to use for memory allocation
   * @param initialCapacity the initial capacity in bytes
   */
  public GrowingMemorySegment(Arena arena, int initialCapacity) {
    this.arena = arena;
    this.lease = null;
    this.heapBacked = false;
    this.capacity = initialCapacity;
    // Allocate with explicit 8-byte alignment for optimal performance
    this.segment = arena.allocate(initialCapacity, ALIGNMENT);
    this.position = 0;
  }

  /**
   * Create a new GrowingMemorySegment from an existing MemorySegment. Copies data to a heap-backed
   * segment for efficient GC reclamation.
   * 
   * @param existingSegment the existing segment to copy data from
   */
  public GrowingMemorySegment(MemorySegment existingSegment) {
    long size = existingSegment.byteSize();
    if (size > Integer.MAX_VALUE) {
      throw new IllegalArgumentException("Segment too large to convert to growing segment");
    }

    this.arena = null;
    this.lease = null;
    this.heapBacked = true;
    this.capacity = size;
    // Use heap-backed segment
    this.heapArray = new byte[(int) size];
    this.segment = MemorySegment.ofArray(heapArray);
    this.position = 0;

    // Copy data from existing segment
    MemorySegment.copy(existingSegment, 0, this.segment, 0, size);
  }

  private GrowingMemorySegment(final ScratchLease lease) {
    this.arena = null;
    this.lease = lease;
    this.heapBacked = false;
    this.segment = lease.segment();
    this.capacity = segment.byteSize();
    this.position = 0;
  }

  /**
   * Create a GrowingMemorySegment in allocator scratch of at least {@code initialCapacity} bytes. The
   * memory is charged to the allocator's budget and must be returned with {@link #close()}.
   *
   * @param initialCapacity the bytes to borrow up front; positive
   * @param use what the buffer is borrowed for
   * @return the segment
   * @throws OutOfMemoryError when the allocator's budget cannot serve the borrow
   */
  // The returned segment owns the lease and returns it from close().
  @SuppressWarnings("java:S2095")
  public static GrowingMemorySegment ofScratch(final long initialCapacity, final ScratchUse use) {
    return new GrowingMemorySegment(new ScratchLease().acquire(initialCapacity, use));
  }

  /**
   * Ensure that the segment has at least the specified capacity. If the current capacity is
   * insufficient, the segment will be grown.
   * 
   * @param requiredCapacity the minimum required capacity
   */
  public void ensureCapacity(long requiredCapacity) {
    if (requiredCapacity > capacity) {
      grow(requiredCapacity);
    }
  }

  /**
   * Grow the segment to accommodate the required capacity.
   * 
   * @param requiredCapacity the minimum required capacity
   */
  private void grow(long requiredCapacity) {
    if (requiredCapacity > Integer.MAX_VALUE) {
      throw new OutOfMemoryError("Required capacity exceeds maximum segment size");
    }

    // Calculate new capacity - at least double the current size, or required capacity, whichever is
    // larger
    long newCapacity = Math.max(capacity * GROWTH_FACTOR, requiredCapacity);
    if (newCapacity > Integer.MAX_VALUE) {
      newCapacity = Integer.MAX_VALUE;
    }

    // Existing data to carry over (up to current position)
    long bytesToCopy = Math.min(position, capacity);

    if (lease != null) {
      // The lease borrows the larger buffer, copies the prefix, then returns the smaller one. A
      // closed segment has no lease to grow and fails here.
      lease.grow(newCapacity, bytesToCopy);
      this.segment = lease.segment();
      this.capacity = segment.byteSize();
      invalidateUsedViews();
      return;
    }

    // Allocate new larger segment
    MemorySegment newSegment;
    byte[] newHeapArray = null;
    if (heapBacked) {
      // Use heap-backed segment - old segment is GC'd automatically
      newHeapArray = new byte[(int) newCapacity];
      newSegment = MemorySegment.ofArray(newHeapArray);
    } else {
      // Use arena-allocated segment with proper alignment
      newSegment = arena.allocate(newCapacity, ALIGNMENT);
    }

    if (bytesToCopy > 0) {
      MemorySegment.copy(segment, 0, newSegment, 0, bytesToCopy);
    }

    // Update references (old segment is GC'd for heap-backed, or stays in arena)
    this.segment = newSegment;
    this.heapArray = newHeapArray;
    this.capacity = newCapacity;
    invalidateUsedViews();
  }

  /**
   * Get the current MemorySegment. This may return a different segment instance if the underlying
   * storage has grown since the last call. The returned segment is always 8-byte aligned.
   * 
   * @return the current MemorySegment
   */
  public MemorySegment getSegment() {
    return segment;
  }

  /**
   * Get the current capacity of the segment.
   * 
   * @return the current capacity in bytes
   */
  public long capacity() {
    return capacity;
  }

  /**
   * Get the current logical size (position) of the segment.
   * 
   * @return the current position
   */
  public long size() {
    return position;
  }

  /**
   * Set the logical size (position) of the segment.
   * 
   * @param newSize the new logical size
   */
  public void setSize(long newSize) {
    this.position = newSize;
  }

  /**
   * Get the current position for writing.
   * 
   * @return the current position
   */
  public long position() {
    return position;
  }

  /**
   * Set the current position for writing.
   * 
   * @param newPosition the new position
   */
  public void setPosition(long newPosition) {
    this.position = newPosition;
  }

  /**
   * Advance the position by the specified number of bytes, ensuring capacity is available.
   * 
   * @param bytes the number of bytes to advance
   */
  public void advance(long bytes) {
    ensureCapacity(position + bytes);
    position += bytes;
  }

  /**
   * Get an exact, bounds-preserving view of the segment from zero to the current logical size.
   *
   * <p>
   * The returned segment deliberately is not the capacity-sized base segment: callers use
   * {@link MemorySegment#byteSize()} as the encoded length, and exposing spare capacity would make
   * trailing bytes readable and persistable. Creating that exact view with {@code asSlice} normally
   * allocates a wrapper on every call. This method therefore reuses the last view and lazily caches
   * the small recurring lengths used by primitive-number serialization. Cache entries remain valid
   * across reset and overwrite because they are live views of the same base segment; a grow swaps the
   * base and invalidates every cached view.
   *
   * @return a MemorySegment view containing exactly the used portion
   */
  public MemorySegment getUsedSegment() {
    final long usedSize = position;
    if (usedSize == 0) {
      return EMPTY_SEGMENT;
    }

    // Preserve MemorySegment's bounds checks and exception semantics for an invalid externally set
    // position. In particular, do not index the small-view cache with a negative value.
    if (usedSize < 0 || usedSize > capacity) {
      return segment.asSlice(0, usedSize);
    }

    final MemorySegment recent = lastUsedView;
    if (recent != null && lastUsedViewSize == usedSize) {
      return recent;
    }

    MemorySegment[] cachedViews = smallUsedViews;
    if (usedSize <= SMALL_USED_VIEW_CACHE_LIMIT && cachedViews != null) {
      final MemorySegment cached = cachedViews[(int) usedSize];
      if (cached != null) {
        lastUsedView = cached;
        lastUsedViewSize = usedSize;
        return cached;
      }
    }

    final MemorySegment view = segment.asSlice(0, usedSize);
    if (usedSize <= SMALL_USED_VIEW_CACHE_LIMIT) {
      if (cachedViews == null && recent != null && lastUsedViewSize > 0
          && lastUsedViewSize <= SMALL_USED_VIEW_CACHE_LIMIT) {
        cachedViews = new MemorySegment[SMALL_USED_VIEW_CACHE_LIMIT + 1];
        cachedViews[(int) lastUsedViewSize] = recent;
        smallUsedViews = cachedViews;
      }
      if (cachedViews != null) {
        cachedViews[(int) usedSize] = view;
      }
    }
    lastUsedView = view;
    lastUsedViewSize = usedSize;
    return view;
  }

  /** Drop exact views backed by the segment that was replaced during growth. */
  private void invalidateUsedViews() {
    lastUsedView = null;
    lastUsedViewSize = -1;
    if (smallUsedViews != null) {
      Arrays.fill(smallUsedViews, null);
    }
  }

  /**
   * Get heap backing array when this segment is heap-backed.
   *
   * @return heap backing byte array, or null for native segments
   */
  public byte @Nullable [] getBackingArrayUnsafe() {
    return heapArray;
  }

  /**
   * Get used size in bytes.
   *
   * @return used bytes in the current segment
   */
  public int getUsedSize() {
    return (int) position;
  }

  /**
   * Reset the segment to empty state while keeping the allocated capacity.
   */
  public void reset() {
    this.position = 0;
  }

  /**
   * Write an int value at the current position. Uses unaligned access since position may not be
   * aligned.
   */
  public void writeInt(int value) {
    ensureCapacity(position + 4);
    segment.set(LE.INT, position, value);
    position += 4;
  }

  /**
   * Write a long value at the current position. Uses unaligned access since position may not be
   * aligned.
   */
  public void writeLong(long value) {
    ensureCapacity(position + 8);
    segment.set(LE.LONG, position, value);
    position += 8;
  }

  /**
   * Write a byte value at the current position.
   */
  public void writeByte(byte value) {
    ensureCapacity(position + 1);
    segment.set(ValueLayout.JAVA_BYTE, position, value);
    position += 1;
  }

  /**
   * Write a double value at the current position. Uses unaligned access since position may not be
   * aligned.
   */
  public void writeDouble(double value) {
    ensureCapacity(position + 8);
    segment.set(LE.DOUBLE, position, value);
    position += 8;
  }

  /**
   * Write a float value at the current position. Uses unaligned access since position may not be
   * aligned.
   */
  public void writeFloat(float value) {
    ensureCapacity(position + 4);
    segment.set(LE.FLOAT, position, value);
    position += 4;
  }

  /**
   * Write a short value at the current position. Uses unaligned access since position may not be
   * aligned.
   */
  public void writeShort(short value) {
    ensureCapacity(position + 2);
    segment.set(LE.SHORT, position, value);
    position += 2;
  }

  /**
   * Write a byte array at the current position.
   */
  public void write(byte[] bytes, int offset, int length) {
    ensureCapacity(position + length);
    MemorySegment.copy(bytes, offset, segment, ValueLayout.JAVA_BYTE, position, length);
    position += length;
  }

  // ==================== BATCH WRITE METHODS ====================
  // These methods perform a single ensureCapacity() call for multiple bytes,
  // eliminating per-byte capacity checks in hot paths.

  /**
   * Write two bytes with a single capacity check. Useful for writing 2-byte VarInt values or
   * type+flag combinations.
   * 
   * @param b0 first byte
   * @param b1 second byte
   */
  public void writeBytes2(byte b0, byte b1) {
    ensureCapacity(position + 2);
    segment.set(ValueLayout.JAVA_BYTE, position, b0);
    segment.set(ValueLayout.JAVA_BYTE, position + 1, b1);
    position += 2;
  }

  /**
   * Write three bytes with a single capacity check.
   * 
   * @param b0 first byte
   * @param b1 second byte
   * @param b2 third byte
   */
  public void writeBytes3(byte b0, byte b1, byte b2) {
    ensureCapacity(position + 3);
    segment.set(ValueLayout.JAVA_BYTE, position, b0);
    segment.set(ValueLayout.JAVA_BYTE, position + 1, b1);
    segment.set(ValueLayout.JAVA_BYTE, position + 2, b2);
    position += 3;
  }

  /**
   * Write a byte followed by an int (5 bytes total) with a single capacity check. Common pattern:
   * type byte + 4-byte length/value.
   * 
   * @param b the byte to write
   * @param value the int value to write (unaligned)
   */
  public void writeByteAndInt(byte b, int value) {
    ensureCapacity(position + 5);
    segment.set(ValueLayout.JAVA_BYTE, position, b);
    segment.set(LE.INT, position + 1, value);
    position += 5;
  }

  /**
   * Write a byte followed by a long (9 bytes total) with a single capacity check. Common pattern:
   * type byte + 8-byte value.
   * 
   * @param b the byte to write
   * @param value the long value to write (unaligned)
   */
  public void writeByteAndLong(byte b, long value) {
    ensureCapacity(position + 9);
    segment.set(ValueLayout.JAVA_BYTE, position, b);
    segment.set(LE.LONG, position + 1, value);
    position += 9;
  }

  /**
   * Write a variable-length unsigned long using varint encoding. Uses 7 bits per byte, MSB indicates
   * continuation.
   * 
   * <p>
   * Optimized with fast paths for 1-byte (0-127) and 2-byte (128-16383) values, which are the most
   * common cases for delta-encoded node keys.
   * 
   * <p>
   * This method performs a single ensureCapacity() call for the maximum possible varint size (10
   * bytes), eliminating per-byte capacity checks.
   * 
   * @param value the unsigned long value to write
   * @return the number of bytes written (1-10)
   */
  public int writeVarLong(long value) {
    // Max varint size is 10 bytes (ceil(64/7))
    ensureCapacity(position + 10);

    // Fast path for 1-byte values (0-127) - most common case
    if ((value & ~0x7FL) == 0) {
      segment.set(ValueLayout.JAVA_BYTE, position, (byte) value);
      position += 1;
      return 1;
    }

    // Fast path for 2-byte values (128-16383) - second most common
    if ((value & ~0x3FFFL) == 0) {
      segment.set(ValueLayout.JAVA_BYTE, position, (byte) ((value & 0x7F) | 0x80));
      segment.set(ValueLayout.JAVA_BYTE, position + 1, (byte) (value >>> 7));
      position += 2;
      return 2;
    }

    // General case for larger values
    int bytesWritten = 0;
    while ((value & ~0x7FL) != 0) {
      segment.set(ValueLayout.JAVA_BYTE, position + bytesWritten, (byte) ((value & 0x7F) | 0x80));
      value >>>= 7;
      bytesWritten++;
    }
    segment.set(ValueLayout.JAVA_BYTE, position + bytesWritten++, (byte) value);
    position += bytesWritten;
    return bytesWritten;
  }

  /**
   * Create a copy of the currently used data as a byte array.
   * 
   * @return a byte array containing the used portion of the segment
   */
  public byte[] toByteArray() {
    if (position == 0) {
      return new byte[0];
    }

    byte[] result = new byte[(int) position];
    MemorySegment.copy(segment, ValueLayout.JAVA_BYTE, 0, result, 0, (int) position);
    return result;
  }

  /**
   * Write data from a MemorySegment directly, without intermediate byte[] allocation. This is a
   * high-performance method for bulk data transfer between segments.
   * 
   * <p>
   * Uses {@link MemorySegment#copy(MemorySegment, long, MemorySegment, long, long)} for efficient
   * zero-copy transfer.
   * 
   * @param source the source segment to copy from
   * @param sourceOffset the offset in the source segment
   * @param length the number of bytes to copy
   */
  public void writeSegment(MemorySegment source, long sourceOffset, long length) {
    if (length <= 0) {
      return; // Handle edge case: no-op for zero or negative length
    }
    ensureCapacity(position + length);
    MemorySegment.copy(source, sourceOffset, segment, position, length);
    position += length;
  }

  /**
   * Return a scratch-backed segment's borrow to the allocator; idempotent. The segment is empty
   * afterwards and a write to it fails. Heap memory is reclaimed by the garbage collector and an
   * arena by its owner, so for those this does nothing.
   */
  public void close() {
    if (lease != null) {
      lease.close();
      this.segment = EMPTY_SEGMENT;
      this.capacity = 0;
      this.position = 0;
      invalidateUsedViews();
    }
  }

  /**
   * Check if this segment is still alive. For heap-backed segments, the segment is always alive as
   * long as it's reachable. For arena-backed segments, checks the arena's scope.
   * 
   * @return true if the segment is still valid
   */
  public boolean isAlive() {
    if (heapBacked) {
      // Heap-backed segments are always alive while reachable
      return true;
    }
    if (lease != null) {
      return lease.isHeld();
    }
    return arena.scope().isAlive();
  }
}
