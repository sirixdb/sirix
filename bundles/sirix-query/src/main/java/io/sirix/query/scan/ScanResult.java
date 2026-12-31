/*
 * Copyright (c) 2024, SirixDB. All rights reserved.
 *
 * Zero-allocation result types for DirectPageScanner.
 * No boxing, no Map, no String during scanning — only flat arrays.
 */
package io.sirix.query.scan;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * HFT-grade scan results using flat arrays.
 */
public final class ScanResult {

  private ScanResult() {}

  /**
   * Kind count result — flat long[256] array indexed by NodeKind ordinal. No Map, no boxing. Access:
   * {@code counts[NodeKind.STRING_VALUE.getId()]}.
   */
  public static final class KindCounts {
    private final long[] counts;
    private final long total;

    public KindCounts(long[] counts) {
      this.counts = counts;
      long t = 0;
      for (long c : counts)
        t += c;
      this.total = t;
    }

    /** Direct array access — zero allocation. */
    public long[] counts() {
      return counts;
    }

    /** Count for a specific kind ordinal. */
    public long get(int kindId) {
      return counts[kindId];
    }

    /** Total across all kinds. */
    public long total() {
      return total;
    }

    /** Convert to Map only when needed (e.g., for output). */
    public Map<Integer, Long> toMap() {
      Map<Integer, Long> m = new HashMap<>();
      for (int i = 0; i < 256; i++)
        if (counts[i] > 0)
          m.put(i, counts[i]);
      return m;
    }
  }

  /**
   * Group-by result backed by open-addressing byte-key hash table. No String, no Map during scanning.
   * Convert to Map only for output.
   *
   * <p>
   * The table doubles before three quarters of its slots are taken, so a probe always meets a free
   * slot and ends, whatever the number of groups (QRY-206). A table that never passes
   * {@value #INITIAL_CAPACITY} slots never copies a slot.
   */
  public static final class GroupByResult {
    private static final int INITIAL_CAPACITY = 4096;
    /** The largest power of two that an array length can hold. */
    private static final int MAX_CAPACITY = 1 << 30;

    private byte[][] keys;
    private long[] counts;
    private int mask;
    /** Number of groups at which the table doubles: three quarters of its slots. */
    private int growAt;
    private int size;

    public GroupByResult() {
      this.keys = new byte[INITIAL_CAPACITY][];
      this.counts = new long[INITIAL_CAPACITY];
      this.mask = INITIAL_CAPACITY - 1;
      this.growAt = INITIAL_CAPACITY - (INITIAL_CAPACITY >>> 2);
    }

    /** Insert or increment — 1BRC open-addressing, zero allocation for known keys. */
    public void add(byte[] value, int off, int len) {
      addN(value, off, len, 1L);
    }

    /** Insert pre-copied key bytes. */
    public void add(byte[] key) {
      add(key, 0, key.length);
    }

    /**
     * Insert {@code count} occurrences of a key at once — avoids {@code count} separate hash+probe
     * cycles when the caller has already aggregated a run (e.g. per-page group-by flushing). Zero-alloc
     * on an existing entry; one copy on a fresh entry.
     */
    public void addN(byte[] value, int off, int len, long count) {
      final int slot = slotOf(value, off, len);
      if (keys[slot] == null) {
        final byte[] copy = new byte[len];
        System.arraycopy(value, off, copy, 0, len);
        insert(slot, copy, count);
      } else {
        counts[slot] += count;
      }
    }

    /** Merge another result into this one. */
    public void merge(GroupByResult other) {
      other.forEach(this::mergeKey);
    }

    /** Takes {@code key} itself: both tables only ever read their keys. */
    private void mergeKey(byte[] key, long count) {
      final int slot = slotOf(key, 0, key.length);
      if (keys[slot] == null) {
        insert(slot, key, count);
      } else {
        counts[slot] += count;
      }
    }

    /** The slot that holds the key, or the free slot where it belongs. */
    private int slotOf(final byte[] value, final int off, final int len) {
      final byte[][] slots = keys;
      final int slotMask = mask;
      int idx = longHash(value, off, len) & slotMask;
      while (true) {
        final byte[] existing = slots[idx];
        if (existing == null || (existing.length == len && bytesEqual(existing, 0, value, off, len))) {
          return idx;
        }
        idx = (idx + 31) & slotMask;
      }
    }

    private void insert(final int slot, final byte[] key, final long count) {
      keys[slot] = key;
      counts[slot] = count;
      if (++size >= growAt) {
        grow();
      }
    }

    private void grow() {
      final byte[][] oldKeys = keys;
      final long[] oldCounts = counts;
      final int oldCapacity = oldKeys.length;
      if (oldCapacity == MAX_CAPACITY) {
        throw new IllegalStateException("A grouping holds at most " + growAt + " groups");
      }
      final int capacity = oldCapacity << 1;
      keys = new byte[capacity][];
      counts = new long[capacity];
      mask = capacity - 1;
      growAt = capacity - (capacity >>> 2);
      for (int i = 0; i < oldCapacity; i++) {
        final byte[] key = oldKeys[i];
        if (key != null) {
          final int slot = slotOf(key, 0, key.length);
          keys[slot] = key;
          counts[slot] = oldCounts[i];
        }
      }
    }

    /** Number of unique groups. */
    public int size() {
      return size;
    }

    /** Raw key/count access for zero-allocation iteration. */
    public byte[][] rawKeys() {
      return keys;
    }

    public long[] rawCounts() {
      return counts;
    }

    public int capacity() {
      return keys.length;
    }

    /** Iterate without allocation. */
    public void forEach(GroupConsumer consumer) {
      for (int i = 0; i < keys.length; i++) {
        if (keys[i] != null) {
          consumer.accept(keys[i], counts[i]);
        }
      }
    }

    /** Convert to Map only for output. */
    public Map<String, Long> toMap() {
      Map<String, Long> m = new HashMap<>(size * 2);
      for (int i = 0; i < keys.length; i++) {
        if (keys[i] != null) {
          m.put(new String(keys[i], StandardCharsets.UTF_8), counts[i]);
        }
      }
      return m;
    }

    @FunctionalInterface
    public interface GroupConsumer {
      void accept(byte[] key, long count);
    }

    // ==================== 1BRC hash primitives ====================

    /**
     * Byte-array → long VarHandle (little-endian on all target platforms we ship on). JIT compiles to a
     * single unaligned 64-bit load; the old byte-shift formulation was 8 byte-loads + 7 shifts + 7 ORs
     * per call and dominated the groupBy hot loop once combineRecordPages was skipped.
     */
    private static final VarHandle LONG_LE =
        MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    /** Odd, and 2^64 divided by the golden ratio: multiplying by it spreads equal steps evenly. */
    private static final long HASH_MULTIPLIER = 0x9E3779B97F4A7C15L;

    /**
     * A hash of every byte of the key. A hash of its beginning alone puts all texts with one long
     * common beginning, such as the addresses of one site, into one probe chain, and the grouping then
     * needs a step per pair of groups.
     */
    static int longHash(byte[] buf, int off, int len) {
      long h;
      if (len >= 8) {
        // The last eight bytes, then the words in front of the last byte: none of eight, one of nine.
        h = (long) LONG_LE.get(buf, off + len - 8);
        final int words = (len - 1) >>> 3;
        for (int i = 0; i < words; i++) {
          h = (h ^ (h >>> 32)) * HASH_MULTIPLIER ^ (long) LONG_LE.get(buf, off + (i << 3));
        }
      } else {
        // Short-value path: pack up to 7 bytes into a long via a single
        // aligned read when safe, else byte loop. Short values (<8 bytes)
        // are common for enum-like group-by keys ("Eng", "Sales", ...).
        h = 0;
        for (int i = 0; i < len; i++)
          h = (h << 8) | (buf[off + i] & 0xFFL);
      }
      // A product carries a difference upwards only: fold the upper half down before each one, or two
      // keys that differ in the last byte of a word share a slot. Once: a second fold undoes the first.
      h ^= h >>> 32;
      return (int) ((h * HASH_MULTIPLIER) >>> 32);
    }

    static long readLong(byte[] buf, int off) {
      return (long) LONG_LE.get(buf, off);
    }

    public static boolean bytesEqual(byte[] a, int aOff, byte[] b, int bOff, int len) {
      int i = 0;
      for (; i + 8 <= len; i += 8) {
        if ((long) LONG_LE.get(a, aOff + i) != (long) LONG_LE.get(b, bOff + i))
          return false;
      }
      for (; i < len; i++) {
        if (a[aOff + i] != b[bOff + i])
          return false;
      }
      return true;
    }
  }
}
