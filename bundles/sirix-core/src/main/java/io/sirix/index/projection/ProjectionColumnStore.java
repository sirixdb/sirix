/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import static io.sirix.cache.ShardedPageCache.retainCleanupFailure;
import static io.sirix.cache.ShardedPageCache.rethrowCleanupFailure;

import io.sirix.utils.SirixCleaner;
import io.sirix.cache.Allocators;
import io.sirix.cache.HeapCacheBudget;
import io.sirix.cache.MemorySegmentAllocator;
import io.sirix.cache.ScratchLease;
import io.sirix.cache.ScratchUse;
import io.sirix.node.SegmentAccess;
import java.lang.foreign.MemorySegment;

import io.sirix.index.projection.ProjectionIndexHOTStorage.RowGroupDirectory;
import io.sirix.index.projection.ProjectionIndexColumnSegmentCodec.NumericBucketDecoder;
import io.sirix.api.StorageEngineReader;
import io.sirix.page.PageReference;
import io.sirix.settings.Constants;
import org.jspecify.annotations.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import it.unimi.dsi.fastutil.ints.Int2ObjectLinkedOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;
import it.unimi.dsi.fastutil.objects.Reference2ObjectOpenHashMap;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntToLongFunction;
import java.util.stream.IntStream;
import static java.util.Objects.requireNonNull;

/**
 * Column-sliced view of a projection's persisted leaves (P5b stage 2,
 * docs/PROJECTION_INDEX_STORAGE_REDESIGN.md §11-7): built from {@link RowGroupDirectory}s — one
 * descriptor walk, with open-tail resolution governed by
 * docs/PROJECTION_INDEX_INCREMENTAL_MAINTENANCE.md §9. Column BODY segments are decoded only when
 * that column is first touched. For untailed groups, a query for {@code sum(age)} over a 3-column
 * projection loads one third of the store's segments instead of hydrating whole leaves.
 *
 * <p>
 * <b>Segment truth.</b> Every slice decodes from its BODY segment bytes after byteLen + XXH3-64
 * verification against the descriptor — flags, zone map, presence, and values are segment truth
 * (5.1-7), never the descriptor mirror, so column-scoped serving gates carry the same evidentiary
 * weight as whole-leaf probes.
 *
 * <p>
 * <b>Laziness &amp; threading.</b> Per-column fill is double-checked on a volatile slot array; the
 * fill (fetch + decode, the store's only I/O) runs OUTSIDE any monitor so a multi-leaf fill never
 * blocks other columns or readers — a concurrent first-touch of the same column races benignly
 * (first publish wins, content is identical). Fetches walk leaves in ascending offset order for
 * read locality.
 *
 * <p>
 * <b>Failure contract.</b> Corruption (hash/length/kind mismatch) throws
 * {@link IllegalStateException} out of {@link #column(int)} — callers decline to the eager path,
 * which surfaces the same corruption through the established fail-soft flow. Decode corruption is
 * PERMANENT for this build and memoized ({@link #columnKnownCorrupt(int)}), so later touches fail
 * fast without re-fetching; fetch-level failures (a session closing mid-read, transient I/O) are
 * NOT memoized — the next query retries with the CALLER's own live {@link ColumnSegmentFetcher},
 * threaded into every fill call.
 *
 * <p>
 * <b>Session binding.</b> The store holds NO session-bound source: the decoded column state
 * (slices, raw bytes) is immutable and shared, and a not-yet-filled column's source is a per-call
 * {@link ColumnSegmentFetcher} argument built from the CALLING reader's own live transaction — so
 * two concurrent readers sharing this cached store never overwrite each other's I/O binding.
 */
public final class ProjectionColumnStore {

  /**
   * The virtual column a {@link ProjectionIndexScan.Op#KEY_IN} predicate addresses: the record keys
   * of every leaf (the KEYS lane), never a stored column. Its "slice" is built from the decoded keys
   * — see {@link #recordKeyPredicateView} and {@link LeafColumnAccess#predicateSlice}.
   */
  public static final int KEYS_COLUMN = -1;

  /**
   * Fetches segment pages' bytes by durable offset, one BATCH per column fill — so an implementation
   * bound to a session can open one read transaction per fill instead of one per segment. Result is
   * index-aligned with {@code offsets}; a null element = missing.
   */
  @FunctionalInterface
  public interface ColumnSegmentFetcher {
    byte @Nullable [] @Nullable [] fetchAll(long[] offsets);

    default byte[] fetchTailSegment(final int indexNumber, final long rowGroupId, final byte[] descriptor,
        final int segmentId) {
      throw new IllegalStateException("fetcher does not support deferred projection tails");
    }

    default ProjectionRecordKeySet.Masks recordKeyMasks(final int indexNumber, final long[] sortedKeys) {
      throw new IllegalStateException("fetcher does not support persisted projection record lookup");
    }

    /** Optional, revision-bound numeric proofs. Older and offset-only fetchers retain BODY reads. */
    default byte[] @Nullable [] fetchNumericProofs(final int indexNumber, final int column, final long[] slots) {
      return null;
    }


    /**
     * Fetch the contiguous sub-range {@code [from, to)} of {@code offsets} into {@code out} at the SAME
     * indices.
     *
     * <p>
     * The default delegates to {@link #fetchAll} on the calling thread — correct, and exactly the
     * behaviour of a fetcher that never heard of ranges. A fetcher that can open a read transaction of
     * its own overrides this and answers {@code true} from {@link #rangedFetchIsConcurrent()}, which is
     * what lets a chain fetch fan its ranges across cores.
     */
    default void fetchRange(final long[] offsets, final int from, final int to, final byte[][] out) {
      final int len = to - from;
      final byte[][] part = fetchAll(Arrays.copyOfRange(offsets, from, to));
      if (part == null || part.length != len) {
        throw new IllegalStateException("Segment fetcher returned " + (part == null
            ? "null"
            : part.length + " results") + " for " + len + " offsets");
      }
      System.arraycopy(part, 0, out, from, len);
    }

    /**
     * Whether {@link #fetchRange} may be called CONCURRENTLY on disjoint ranges. Default {@code false}:
     * a fetcher bound to one shared transaction is not thread-safe, and a read transaction is the usual
     * binding, so the safe answer has to be the silent one.
     */
    default boolean rangedFetchIsConcurrent() {
      return false;
    }

    /**
     * Fetch logical slots from one column-major segment chain into the same output indices. Kept
     * separate from physical offsets so an offset-only fetcher cannot misinterpret a trie key as a file
     * address. Implementations use the calling session and this handle's revision.
     */
    default void fetchSlotRange(final int indexNumber, final long[] slotKeys, final int from, final int to,
        final byte[][] out) {
      throw new IllegalStateException("fetcher does not support logical projection slots");
    }
  }

  /**
   * One leaf's decoded column: segment truth. Long-lane columns use {@code lane} (transform domain
   * for doubles); {@code numericValues} remains for heap-backed keys and canonical ranks. Consumers
   * use {@link #laneSegment()} and {@link #laneBase()} for either representation. {@code boolWords}
   * is set for BOOLEAN, and {@code stringDictIds}+{@code dictBytes}/{@code dictOffsets} for
   * STRING_DICT — the BODY's per-row dict-ids beside the DICT segment's decoded entries, which is
   * what lets a string equality run column-sliced instead of hydrating whole leaves. (Per-leaf
   * dictionaries still resolve the literal per leaf; the R1 canonical-dictionary work removes that
   * remap, not the slicing.) {@code presenceWords} is always populated for {@code rowCount > 0}.
   *
   * <p>
   * <b>The dictionary is FLAT</b>: one contiguous byte run plus {@code dictSize + 1} offsets, not one
   * {@code byte[]} per entry. On a high-cardinality column the per-leaf dictionary is nearly as large
   * as the leaf, so the per-entry arrays were the dominant allocation of a whole column fill — and
   * every consumer (hashing, comparison, UTF-8 inspection, string materialization) is (array, offset,
   * length)-shaped anyway. For a RAW-mode dictionary {@code dictBytes} IS the segment and the offsets
   * are absolute into it, so the decode copies nothing at all.
   */
  // Slices expose primitive storage; equality, hashing and formatting already handle array contents.
  @SuppressWarnings("ArrayRecordComponent")
  public record ColumnSlice(int rowCount, byte flags, long min, long max, long[] presenceWords,
      long @Nullable [] numericValues, long @Nullable [] boolWords, int @Nullable [] stringDictIds,
      byte @Nullable [] dictBytes, int @Nullable [] dictOffsets, int @Nullable [] setCounts,
      long @Nullable [] dictHashes, @Nullable PackedDictionaryIds packedStringIds, @Nullable NumericLane lane) {

    // Sonar S6878: a record pattern would bind all fourteen components under second names. The typed
    // variable keeps the comparison readable.
    @SuppressWarnings("java:S6878")
    @Override
    public boolean equals(final Object other) {
      if (this == other) {
        return true;
      }
      return other instanceof ColumnSlice that
          && (rowCount == that.rowCount && flags == that.flags && min == that.min && max == that.max
              && Arrays.equals(presenceWords, that.presenceWords) && Arrays.equals(numericValues, that.numericValues)
              && Arrays.equals(boolWords, that.boolWords) && Arrays.equals(stringDictIds, that.stringDictIds)
              && Arrays.equals(dictBytes, that.dictBytes) && Arrays.equals(dictOffsets, that.dictOffsets)
              && Arrays.equals(setCounts, that.setCounts) && Arrays.equals(dictHashes, that.dictHashes)
              && Objects.equals(packedStringIds, that.packedStringIds) && Objects.equals(lane, that.lane));
    }

    @Override
    public int hashCode() {
      int result = 1;
      result = 31 * result + Integer.hashCode(rowCount);
      result = 31 * result + Integer.hashCode(flags);
      result = 31 * result + Long.hashCode(min);
      result = 31 * result + Long.hashCode(max);
      result = 31 * result + Arrays.hashCode(presenceWords);
      result = 31 * result + Arrays.hashCode(numericValues);
      result = 31 * result + Arrays.hashCode(boolWords);
      result = 31 * result + Arrays.hashCode(stringDictIds);
      result = 31 * result + Arrays.hashCode(dictBytes);
      result = 31 * result + Arrays.hashCode(dictOffsets);
      result = 31 * result + Arrays.hashCode(setCounts);
      result = 31 * result + Arrays.hashCode(dictHashes);
      result = 31 * result + Objects.hashCode(packedStringIds);
      result = 31 * result + Objects.hashCode(lane);
      return result;
    }

    // Packed dictionary views are identified here, not expanded into diagnostic value arrays.
    @SuppressWarnings("ObjectToString")
    @Override
    public String toString() {
      return "ColumnSlice[rowCount=" + rowCount + ", flags=" + flags + ", min=" + min + ", max=" + max
          + ", presenceWords=" + Arrays.toString(presenceWords) + ", numericValues=" + Arrays.toString(numericValues)
          + ", boolWords=" + Arrays.toString(boolWords) + ", stringDictIds=" + Arrays.toString(stringDictIds)
          + ", dictBytes=" + Arrays.toString(dictBytes) + ", dictOffsets=" + Arrays.toString(dictOffsets)
          + ", setCounts=" + Arrays.toString(setCounts) + ", dictHashes=" + Arrays.toString(dictHashes)
          + ", packedStringIds=" + packedStringIds + ", lane=" + lane + "]";
    }

    /** Array-backed slice shape, also used for non-numeric columns and derived canonical IDs. */
    public ColumnSlice(final int rowCount, final byte flags, final long min, final long max, final long[] presenceWords,
        final long @Nullable [] numericValues, final long @Nullable [] boolWords, final int @Nullable [] stringDictIds,
        final byte @Nullable [] dictBytes, final int @Nullable [] dictOffsets, final int @Nullable [] setCounts,
        final long @Nullable [] dictHashes, final @Nullable PackedDictionaryIds packedStringIds) {
      this(rowCount, flags, min, max, presenceWords, numericValues, boolWords, stringDictIds, dictBytes, dictOffsets,
          setCounts, dictHashes, packedStringIds, null);
    }

    /** A numeric slice whose values live in an off-heap lane: no heap value array exists. */
    public ColumnSlice(final int rowCount, final byte flags, final long min, final long max, final long[] presenceWords,
        final NumericLane lane) {
      this(rowCount, flags, min, max, presenceWords, null, null, null, null, null, null, null, null, lane);
    }

    /** Whether the slice carries a numeric lane in either representation. */
    public boolean hasNumericLane() {
      return numericValues != null || lane != null;
    }

    /**
     * The numeric lane as a segment for the in-place kernels: native storage for decoded columns, or a
     * heap-array view for record keys and derived canonical IDs. Hoisted per leaf, never read per row.
     */
    public MemorySegment laneSegment() {
      final NumericLane resident = lane;
      if (resident != null) {
        return resident.segment();
      }
      return MemorySegment.ofArray(requireNonNull(numericValues, "slice has no numeric lane"));
    }

    /** Byte offset of row 0 within {@link #laneSegment()}. */
    public long laneBase() {
      final NumericLane resident = lane;
      return resident == null
          ? 0L
          : resident.base();
    }

    /** Existing dense slice shape; packed IDs are an optional immutable read representation. */
    public ColumnSlice(final int rowCount, final byte flags, final long min, final long max, final long[] presenceWords,
        final long @Nullable [] numericValues, final long @Nullable [] boolWords, final int @Nullable [] stringDictIds,
        final byte @Nullable [] dictBytes, final int @Nullable [] dictOffsets, final int @Nullable [] setCounts,
        final long @Nullable [] dictHashes) {
      this(rowCount, flags, min, max, presenceWords, numericValues, boolWords, stringDictIds, dictBytes, dictOffsets,
          setCounts, dictHashes, null);
    }

    /** Arrays returned by a slice are immutable. Dense consumers materialize packed IDs once. */
    @Override
    public int @Nullable [] stringDictIds() {
      return stringDictIds != null
          ? stringDictIds
          : packedStringIds == null
              ? null
              : packedStringIds.materialize();
    }

    public boolean hasStringDictIds() {
      return stringDictIds != null || packedStringIds != null;
    }

    /**
     * Slice with a set column but no precomputed dictionary hashes — every fill but the
     * distinct-identity one.
     */
    public ColumnSlice(int rowCount, byte flags, long min, long max, long[] presenceWords,
        long @Nullable [] numericValues, long @Nullable [] boolWords, int @Nullable [] stringDictIds,
        byte @Nullable [] dictBytes, int @Nullable [] dictOffsets, int @Nullable [] setCounts) {
      this(rowCount, flags, min, max, presenceWords, numericValues, boolWords, stringDictIds, dictBytes, dictOffsets,
          setCounts, null);
    }

    /**
     * Slice without a set column — every kind but
     * {@link ProjectionIndexRowGroupPage#COLUMN_KIND_STRING_SET}.
     */
    public ColumnSlice(int rowCount, byte flags, long min, long max, long[] presenceWords,
        long @Nullable [] numericValues, long @Nullable [] boolWords, int @Nullable [] stringDictIds,
        byte @Nullable [] dictBytes, int @Nullable [] dictOffsets) {
      this(rowCount, flags, min, max, presenceWords, numericValues, boolWords, stringDictIds, dictBytes, dictOffsets,
          null, null);
    }

    /**
     * Number of dictionary entries — EXACT, unlike the {@code byte[][]} form's null-padded tail, so a
     * caller walks {@code 0..dictSize()} with no hole to skip. Dict ids from the BODY are always in
     * range; the encoder writes exactly the entries it counted. A DISTINCT-IDENTITY slice carries no
     * dictionary bytes, so its size comes from the precomputed hashes — one per entry, same order.
     */
    public int dictSize() {
      final int[] offsets = dictOffsets;
      if (offsets != null) {
        return offsets.length - 1;
      }
      final long[] hashes = dictHashes;
      return hashes == null
          ? 0
          : hashes.length;
    }

    /** Start of dictionary entry {@code id} within {@link #dictBytes()}. */
    public int dictOffset(final int id) {
      return dictOffsets[id];
    }

    /** Byte length of dictionary entry {@code id}. */
    public int dictLength(final int id) {
      final int[] offsets = dictOffsets;
      return offsets[id + 1] - offsets[id];
    }

    /**
     * FNV-64 of dictionary entry {@code id} — the flat string kernels' group identity, in the ONE
     * domain {@link ProjectionIndexByteScan#fnv1a64} defines for both kernel families, so a caller
     * outside this package can rebuild a winner's hash from its {@code (leaf, dictId)} reference.
     */
    public long dictHash(final int id) {
      final long[] hashes = dictHashes;
      if (hashes != null) {
        return hashes[id];
      }
      final int[] offsets = dictOffsets;
      final int off = offsets[id];
      return ProjectionIndexByteScan.fnv1a64(dictBytes, off, offsets[id + 1] - off);
    }

    /**
     * Dictionary entry {@code id} decoded as a string. ALLOCATING — for the materialization of a
     * handful of winners, never for a per-row or per-entry loop, which is exactly the discipline the
     * flat form exists to enforce.
     */
    public String dictString(final int id) {
      final int[] offsets = dictOffsets;
      return new String(dictBytes, offsets[id], offsets[id + 1] - offsets[id], StandardCharsets.UTF_8);
    }
  }

  /** A verified immutable ID stream with word-sized equality and lazy dense compatibility. */
  public static final class PackedDictionaryIds {
    private final byte[] bytes;
    private final int offset;
    private final int rowCount;
    private final int width;
    private volatile int @Nullable [] materialized;

    PackedDictionaryIds(final byte[] bytes, final int offset, final int rowCount, final int width) {
      if (bytes == null || rowCount < 1 || rowCount > ProjectionIndexRowGroupPage.MAX_ROWS
          || (width != 0 && width != 1 && width != 2 && width != 4) || offset < 1
          || offset > bytes.length - ((rowCount * width + 7) >>> 3)) {
        throw new IllegalStateException("invalid packed scalar dictionary ID stream");
      }
      if ((bytes[offset - 1] & 0xFF) != width) {
        throw new IllegalStateException("packed scalar dictionary width does not match its stream");
      }
      this.bytes = bytes;
      this.offset = offset;
      this.rowCount = rowCount;
      this.width = width;
    }

    int alphabetSize() {
      return 1 << width;
    }

    boolean isMaterialized() {
      return materialized != null;
    }

    /**
     * Count selected dictionary ids without expanding the packed stream. Missing cells occupy the extra
     * dictionary-size slot. Counters and first-row ordinals match the dense loop exactly.
     */
    void countSelected(final int dictSize, final long[] mask, final long[] presence, final int[] counts,
        final int[] firstRows) {
      final int stride = (rowCount + 63) >>> 6;
      if (dictSize < 0 || counts.length <= dictSize || firstRows.length <= dictSize || mask.length < stride
          || presence.length < stride) {
        throw new IllegalArgumentException("invalid packed dictionary count shape");
      }
      final int alphabet = alphabetSize();
      for (int word = 0; word < stride; word++) {
        final int rowBase = word << 6;
        final long selected = mask[word] & ProjectionIndexByteScan.validRowsMask(word, stride, rowCount);
        final long present = selected & presence[word];
        if (present != 0) {
          if (width == 0) {
            if (dictSize == 0) {
              throw new IllegalStateException("present cell has no dictionary entry");
            }
            addCount(0, present, rowBase, counts, firstRows);
          } else {
            final int valuesPerWord = Long.SIZE / width;
            final int idMask = alphabet - 1;
            for (int part = 0; part < width; part++) {
              final int partBase = part * valuesPerWord;
              final int rowsInPart = Math.min(valuesPerWord, rowCount - rowBase - partBase);
              if (rowsInPart <= 0) {
                break;
              }
              final long valid = rowsInPart == Long.SIZE
                  ? -1L
                  : (1L << rowsInPart) - 1;
              long selectedPart = (present >>> partBase) & valid;
              if (selectedPart == 0) {
                continue;
              }
              final int start = offset + ((rowBase * width) >>> 3) + part * Long.BYTES;
              final int byteCount = (rowsInPart * width + 7) >>> 3;
              long packed = 0L;
              if (byteCount == Long.BYTES) {
                packed = ProjectionIndexRowGroupCodec.getLongLE(bytes, start);
              } else {
                for (int b = 0; b < byteCount; b++) {
                  packed |= (bytes[start + b] & 0xFFL) << (b * Byte.SIZE);
                }
              }
              if (selectedPart == valid) {
                // One loaded word supplies 16, 32, or 64 consecutive IDs; no dense array or
                // alphabet-wide equality passes. The full selection avoids per-row bit scans.
                for (int row = 0; row < rowsInPart; row++) {
                  final int id = (int) packed & idMask;
                  if (id >= dictSize) {
                    throw new IllegalStateException("packed id exceeds dictionary size");
                  }
                  if (counts[id]++ == 0) {
                    firstRows[id] = rowBase + partBase + row;
                  }
                  packed >>>= width;
                }
              } else {
                while (selectedPart != 0) {
                  final int row = Long.numberOfTrailingZeros(selectedPart);
                  selectedPart &= selectedPart - 1;
                  final int id = (int) (packed >>> (row * width)) & idMask;
                  if (id >= dictSize) {
                    throw new IllegalStateException("packed id exceeds dictionary size");
                  }
                  if (counts[id]++ == 0) {
                    firstRows[id] = rowBase + partBase + row;
                  }
                }
              }
            }
          }
        }
        final long missing = selected & ~presence[word];
        if (missing != 0) {
          addCount(dictSize, missing, rowBase, counts, firstRows);
        }
      }
    }

    private static void addCount(final int id, final long matches, final int rowBase, final int[] counts,
        final int[] firstRows) {
      if (counts[id] == 0) {
        firstRows[id] = rowBase + Long.numberOfTrailingZeros(matches);
      }
      counts[id] += Long.bitCount(matches);
    }

    private int[] materialize() {
      int[] ids = materialized;
      if (ids == null) {
        ids = ProjectionIndexRowGroupCodec.decodePackedIds(new ProjectionIndexRowGroupCodec.Cursor(bytes, offset - 1),
            rowCount);
        materialized = ids;
      }
      return ids;
    }

    /** Matching bits for a row-aligned word; the caller intersects its candidate/presence mask. */
    long matchingWord(final int rowBase, final long acceptedIds) {
      final int alphabet = alphabetSize();
      final long universe = (1L << alphabet) - 1;
      final long accepted = acceptedIds & universe;
      if (accepted == 0) {
        return 0L;
      }
      if (accepted == universe) {
        return -1L;
      }
      final boolean invert = Long.bitCount(accepted) > alphabet / 2;
      long ids = invert
          ? universe ^ accepted
          : accepted;
      long result = 0L;
      while (ids != 0) {
        final int id = Long.numberOfTrailingZeros(ids);
        ids &= ids - 1;
        result |= equalsWord(rowBase, id);
      }
      return invert
          ? ~result
          : result;
    }

    private long equalsWord(final int rowBase, final int target) {
      if (rowBase + 64 > rowCount) {
        long result = 0L;
        final int idMask = (1 << width) - 1;
        for (int row = rowBase; row < rowCount; row++) {
          final int bit = row * width;
          final int id = (bytes[offset + (bit >>> 3)] >>> (bit & 7)) & idMask;
          if (id == target) {
            result |= 1L << (row - rowBase);
          }
        }
        return result;
      }
      final int start = offset + ((rowBase * width) >>> 3);
      if (width == 1) {
        return (long) WORD.get(bytes, start) ^ (target - 1L);
      }
      if (width == 2) {
        final long repeated = 0x5555555555555555L * target;
        return matchPairs((long) WORD.get(bytes, start) ^ repeated)
            | (matchPairs((long) WORD.get(bytes, start + 8) ^ repeated) << 32);
      }
      final long repeated = 0x1111111111111111L * target;
      return matchNibbles((long) WORD.get(bytes, start) ^ repeated)
          | (matchNibbles((long) WORD.get(bytes, start + 8) ^ repeated) << 16)
          | (matchNibbles((long) WORD.get(bytes, start + 16) ^ repeated) << 32)
          | (matchNibbles((long) WORD.get(bytes, start + 24) ^ repeated) << 48);
    }

    private static final VarHandle WORD = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    // Collapse each mismatch to its low lane bit, invert for equality, then close the gaps
    // between adjacent groups. Each stage doubles the number of contiguous row flags.
    private static long matchPairs(final long mismatch) {
      long bits = ~(mismatch | (mismatch >>> 1)) & 0x5555555555555555L;
      bits = (bits | (bits >>> 1)) & 0x3333333333333333L;
      bits = (bits | (bits >>> 2)) & 0x0F0F0F0F0F0F0F0FL;
      bits = (bits | (bits >>> 4)) & 0x00FF00FF00FF00FFL;
      bits = (bits | (bits >>> 8)) & 0x0000FFFF0000FFFFL;
      return (bits | (bits >>> 16)) & 0xFFFFFFFFL;
    }

    private static long matchNibbles(final long mismatch) {
      final long pairs = mismatch | (mismatch >>> 2);
      long bits = ~(pairs | (pairs >>> 1)) & 0x1111111111111111L;
      bits = (bits | (bits >>> 3)) & 0x0303030303030303L;
      bits = (bits | (bits >>> 6)) & 0x000F000F000F000FL;
      bits = (bits | (bits >>> 12)) & 0x000000FF000000FFL;
      return (bits | (bits >>> 24)) & 0xFFFFL;
    }
  }

  /**
   * Capability for immutable BODY bytes that passed this store's descriptor and checksum gate. Only
   * the store can construct it, and construction always obtains bytes through that gate. One instance
   * covers a whole column; decoders need no per-leaf wrapper allocations.
   */
  static final class VerifiedBodyColumn {
    private final ProjectionColumnStore owner;
    private final int column;
    private final byte[][] bodies;

    private VerifiedBodyColumn(final ProjectionColumnStore owner, final int column,
        final ColumnSegmentFetcher fetcher) {
      this.owner = owner;
      this.column = column;
      this.bodies = owner.columnBytes(column, fetcher);
    }

    int column() {
      return column;
    }

    byte[] descriptor(final int leaf) {
      return owner.directories.get(leaf).descriptor();
    }

    byte[] body(final int leaf) {
      return bodies[leaf];
    }
  }

  private final List<RowGroupDirectory> directories;

  /** Physical index identity for logical slot requests; -1 for directories of durable offsets. */
  private final int logicalSlotIndexNumber;
  private final int indexNumber;
  private final byte[] columnKinds;

  /** Lazily filled per column; slot = decoded slices for every leaf, ascending rowGroupId. */
  private volatile ColumnSlice[] @Nullable [] columns;

  /**
   * Lazily filled per column: DISTINCT-IDENTITY slices (ids + precomputed dict hashes, no dictionary
   * bytes). Its own cache rather than {@link #columns}, because these slices deliberately lack the
   * dictionary every other consumer needs — publishing them there would starve a later group-key or
   * materialization read. See {@link #columnDistinctIdentity}.
   */
  private volatile ColumnSlice[] @Nullable [] identityColumns;

  /**
   * Lazily fetched per column: the VERIFIED raw BODY segment bytes for every leaf (ascending
   * rowGroupId) — the fused fold kernels' scan substrate (P5b stage 4), and the decode source for
   * {@link #column(int)} slices. Verification (byteLen + XXH3-64 + header against the descriptor)
   * happens exactly once, at fill; kernels then trust the immutable bytes.
   */
  private volatile byte[][] @Nullable [] columnBytes;

  /** Per-column fingerprint chains ({@code SEG_KIND_STRING_BLOOM}), published once per store. */
  private volatile byte[][] @Nullable [] bloomBytes;

  /**
   * Per-column manifest-backed fingerprint evidence ({@code null} per column when absent). Attached
   * once by the catalog right after construction, before the handle escapes.
   */
  private ProjectionBloomChunks.ColumnEvidence @Nullable [] bloomBlocks;

  /** Attach manifest-backed fingerprint evidence loaded by the catalog. */
  public void attachBloomBlocks(final ProjectionBloomChunks.ColumnEvidence @Nullable [] blocks) {
    this.bloomBlocks = blocks;
  }

  /**
   * Clear {@code keep} bits for leaves whose string-column fingerprint PROVES the literal absent.
   * Evidence order: manifest-backed blocks and tails, else the per-leaf chain (cached after the first
   * fetch), else nothing — leaves without evidence stay kept.
   *
   * @return number of leaves newly dropped
   */
  public int applyBloomPrune(final int col, final long literalHash, final long[] keep,
      final ColumnSegmentFetcher fetcher) {
    final int n = directories.size();
    int dropped = 0;
    final ProjectionBloomChunks.ColumnEvidence[] blocks = bloomBlocks;
    final ProjectionBloomChunks.ColumnEvidence block = blocks != null
        ? blocks[col]
        : null;
    if (block != null) {
      // One literal is the degenerate case of the many-literal walk, which splits the chunk range
      // over the common pool when the fetcher permits concurrent ranged fetches; the per-leaf probe
      // is the same allocation-free single-literal test either way.
      return (int) applyBloomPruneMany(col, new long[] {literalHash}, new long[][] {keep}, fetcher);
    }
    final byte[][] chain = stringBloomSegments(col, fetcher);
    if (chain == null) {
      return 0;
    }
    for (int i = 0; i < n; i++) {
      if ((keep[i >>> 6] & 1L << (i & 63)) == 0 || chain[i] == null) {
        continue;
      }
      if (!ProjectionIndexColumnSegmentCodec.bloomMayContainHash(chain[i], literalHash)) {
        keep[i >>> 6] &= ~(1L << (i & 63));
        dropped++;
      }
    }
    return dropped;
  }

  /**
   * {@link #applyBloomPrune} for MANY literals of ONE column in ONE evidence walk: {@code keeps[j]}
   * is narrowed by {@code hashes[j]}. The chunk blocks are fetched once for all literals (the walk is
   * the whole cost of a prune; probing is three bit tests per literal), so a disjunction of
   * equalities or a planner pricing candidate values costs one prune instead of one per literal.
   * Splits the chunk walk over the common pool when the column spans enough chunks and the fetcher
   * permits concurrent ranged fetches — chunks own disjoint 256-leaf ranges, so two ranges never
   * write the same keep word.
   *
   * @return number of bits newly cleared, summed over every mask
   */
  public long applyBloomPruneMany(final int col, final long[] hashes, final long[][] keeps,
      final ColumnSegmentFetcher fetcher) {
    if (hashes == null || keeps == null || hashes.length != keeps.length) {
      throw new IllegalArgumentException("hashes and keeps must pair up");
    }
    if (fetcher == null) {
      throw new IllegalArgumentException("fetcher is required");
    }
    final int n = directories.size();
    final int words = (n + 63) >>> 6;
    for (final long[] keep : keeps) {
      if (keep == null || keep.length < words) {
        throw new IllegalArgumentException("every keep mask must cover " + n + " leaves");
      }
    }
    if (hashes.length == 0) {
      return 0L;
    }
    final ProjectionBloomChunks.ColumnEvidence[] blocks = bloomBlocks;
    final ProjectionBloomChunks.ColumnEvidence block = blocks != null
        ? blocks[col]
        : null;
    if (block != null) {
      final int chunkCount = block.chunkCount();
      final int ranges = chunkCount < BLOOM_MANY_PARALLEL_MIN_CHUNKS || !fetcher.rangedFetchIsConcurrent()
          || !block.parallelPruningIsSafe()
              ? 1
              : Math.max(1,
                  Math.min(Runtime.getRuntime().availableProcessors(), chunkCount / BLOOM_MANY_CHUNKS_PER_RANGE));
      if (ranges <= 1) {
        return block.pruneMany(hashes, keeps, n, fetcher, 0, chunkCount);
      }
      final long[] droppedByRange = new long[ranges];
      // Cut on work, not on chunk index: the open chunk is one indivisible fetch of up to one page per
      // tail, so an index-even split loads its range far more heavily than a sibling range of blocks.
      final int[] bounds = block.weightedRangeBounds(ranges);
      final AtomicReference<RuntimeException> failed = new AtomicReference<>();
      IntStream.range(0, ranges).parallel().forEach(r -> {
        final int from = bounds[r];
        final int to = bounds[r + 1];
        if (from >= to || failed.get() != null) {
          return;
        }
        try {
          droppedByRange[r] = block.pruneMany(hashes, keeps, n, fetcher, from, to);
        } catch (final RuntimeException rangeFailed) {
          failed.compareAndSet(null, rangeFailed);
        }
      });
      final RuntimeException rangeFailed = failed.get();
      if (rangeFailed != null) {
        throw rangeFailed;
      }
      long dropped = 0L;
      for (final long d : droppedByRange) {
        dropped += d;
      }
      return dropped;
    }
    final byte[][] chain = stringBloomSegments(col, fetcher);
    if (chain == null) {
      return 0L;
    }
    long dropped = 0L;
    final int literals = hashes.length;
    for (int i = 0; i < n; i++) {
      final byte[] segment = chain[i];
      if (segment == null) {
        continue;
      }
      final int word = i >>> 6;
      final long bit = 1L << (i & 63);
      long packed = 0L;
      boolean located = false;
      for (int j = 0; j < literals; j++) {
        final long[] keep = keeps[j];
        if ((keep[word] & bit) == 0) {
          continue;
        }
        if (!located) {
          packed = ProjectionIndexColumnSegmentCodec.bloomSegmentWords(segment);
          located = true;
          if (packed == ProjectionIndexColumnSegmentCodec.NO_FINGERPRINT) {
            break;
          }
        }
        if (!ProjectionIndexColumnSegmentCodec.bloomWordsMayContainHash(segment, packed, hashes[j])) {
          keep[word] &= ~bit;
          dropped++;
        }
      }
    }
    return dropped;
  }

  /** Below this many bloom chunks a multi-literal prune stays serial (the fan-out costs more). */
  private static final int BLOOM_MANY_PARALLEL_MIN_CHUNKS = 32;

  /**
   * At least this many chunks per parallel range of a multi-literal prune (one range ≈ 4 fetches).
   */
  private static final int BLOOM_MANY_CHUNKS_PER_RANGE = 16;

  /**
   * Per-column permanent-corruption memo (1 = a fill hit a decode/hash/missing-segment failure, which
   * cannot heal for this build). Plain byte writes of a single value are race-benign; fetch-level
   * (transient) failures never set it.
   */
  private final byte[] corruptColumns;
  /**
   * The allocator slabs this store's numeric columns decoded into, one per column; see
   * {@link ColumnSlabs} for the ownership rules and the backstop. A slab is released only through
   * {@link #releaseColumnLanes}, which proves no query holds the column
   * (docs/DERIVED_QUERY_CACHES.md, "Column lanes").
   */
  private final ColumnSlabs columnSlabs;
  /**
   * Slab fills the allocator refused, causing the caller to take its budget-decline path.
   */
  private static final LongAdder SLAB_FILLS_DECLINED = new LongAdder();
  /**
   * Whether this store's handle left the catalog ({@link #retire()}): what no pin holds is released
   * at once, the rest at its last unpin. Written under the monitor, read by the pin-drop paths.
   */
  private volatile boolean retired;

  /**
   * Byte base of every leaf's lane in a whole-column slab (64-byte aligned, leaf order), its size.
   */
  // The bases are immutable shared metadata; content equality and hashing are implemented below.
  @SuppressWarnings("ArrayRecordComponent")
  private record LaneLayout(long[] leafBases, long bytes) {

    @Override
    public boolean equals(final Object other) {
      if (this == other) {
        return true;
      }
      return other instanceof LaneLayout(long[] otherBases, long otherBytes) && Arrays.equals(leafBases, otherBases)
          && bytes == otherBytes;
    }

    @Override
    public int hashCode() {
      int result = 1;
      result = 31 * result + Arrays.hashCode(leafBases);
      result = 31 * result + Long.hashCode(bytes);
      return result;
    }

    @Override
    public String toString() {
      return "LaneLayout[leafBases=" + Arrays.toString(leafBases) + ", bytes=" + bytes + "]";
    }
  }

  /** Computed once from the leaf row counts: the same for every numeric column. */
  // The layout and its array are fully built before publication and never mutated afterwards.
  @SuppressWarnings("java:S3077")
  private volatile @Nullable LaneLayout laneLayout;

  /**
   * Where {@link #columnMaskedView(int, ColumnSegmentFetcher, long[], LaneTarget)} decodes a
   * non-resident long-lane column's surviving leaves: the caller's slab and the per-leaf lane bases
   * from {@link #maskedLaneLayout}. After the call, exactly one of {@link #filled()} (the view reads
   * this slab) and {@link #resident()} (the view is the store's resident column, pruned; the caller
   * keeps that column pinned for as long as a view that outlives its query scope reads it) is set, or
   * neither (the view owns a separate masked slab, the column carries no long lane, or it is the KEYS
   * column). Allocator refusal throws {@link FillBudgetExceededException}.
   */
  public static final class LaneTarget {
    private final @Nullable MemorySegment slab;
    private final long @Nullable [] laneBases;
    private boolean filled;
    private boolean resident;

    /** A target without memory: it only reports how the view was served. */
    public LaneTarget() {
      this.slab = null;
      this.laneBases = null;
    }

    /**
     * @param slab the memory the surviving leaves' lanes are decoded into
     * @param laneBases per leaf, the lane's byte base in {@code slab} ({@code -1} for a pruned leaf)
     */
    public LaneTarget(final MemorySegment slab, final long[] laneBases) {
      this.slab = requireNonNull(slab, "slab");
      this.laneBases = requireNonNull(laneBases, "laneBases");
    }

    /** Whether the view's lanes were decoded into this target's slab. */
    public boolean filled() {
      return filled;
    }

    /** Whether the view is a pruned view of the store's resident column. */
    public boolean resident() {
      return resident;
    }
  }

  /**
   * Lazily decoded per-leaf record keys (ascending rowGroupId; empty array for a rowless leaf) — the
   * KEYS chain, fetched once and shared by every sorted collection. Same publication discipline as
   * {@link #columns}.
   */
  private volatile long[] @Nullable [] recordKeySlices;

  /** KEYS-chain twin of {@link #corruptColumns} — permanent decode corruption, memoized. */
  private volatile boolean keysCorrupt;

  /**
   * Lazily computed per STRING_DICT column: the two smallest and two largest REFERENCED values of
   * every leaf, as dict ids and materialized bytes. See {@link #stringValueExtrema}.
   */
  private volatile StringValueExtrema @Nullable [] stringExtrema;

  /**
   * Lazily computed per numeric-lane column (the ordered-long kinds and STRING_GLOBAL): the two
   * smallest and two largest PRESENT long values of every leaf. See {@link #longValueExtrema}.
   */
  private volatile LongValueExtrema @Nullable [] longExtrema;

  /**
   * Lazily computed per column: bit {@code leaf} set when the column is ALL-PRESENT on that leaf
   * (rowless leaves vacuously). See {@link #allPresentLeaves}.
   */
  private volatile long[] @Nullable [] allPresentLeaves;

  /**
   * Lazily computed per column: the descriptors' zone mirrors, leaf-indexed. See {@link #zoneIndex}.
   */
  private volatile ZoneIndex @Nullable [] zoneIndices;

  /**
   * Lazily computed per STRING_DICT column: {@code 0} = not yet swept, {@code 1} = no dictionary
   * entry anywhere holds a supplementary character, {@code 2} = at least one does. See
   * {@link #stringDictSupplementaryMemo}.
   */
  private final byte[] stringSupplementary;

  public ProjectionColumnStore(final List<RowGroupDirectory> directories) {
    this(directories, -1);
  }

  ProjectionColumnStore(final List<RowGroupDirectory> directories, final int indexNumber) {
    if (directories == null) {
      throw new IllegalArgumentException("directories must not be null");
    }
    final ProjectionDirectoryWindows bounded = directories instanceof ProjectionDirectoryWindows windows
        ? windows
        : null;
    this.directories = bounded == null
        ? List.copyOf(directories)
        : directories;
    final boolean logical =
        bounded == null && !this.directories.isEmpty() && this.directories.getFirst().logicalSlots();
    if (logical && (indexNumber < 0 || indexNumber >= Constants.INP_REFERENCE_COUNT)) {
      throw new IllegalArgumentException("logical directories require a valid projection index number");
    }
    if (bounded == null) {
      for (final RowGroupDirectory directory : this.directories) {
        if (directory.logicalSlots() != logical) {
          throw new IllegalArgumentException("a column store cannot mix logical slots and physical offsets");
        }
      }
    }
    this.indexNumber = indexNumber;
    logicalSlotIndexNumber = logical
        ? indexNumber
        : -1;
    if (bounded != null) {
      // Every loaded window validates against the persisted metadata before becoming visible.
      this.columnKinds = bounded.columnKinds();
    } else if (this.directories.isEmpty()) {
      this.columnKinds = new byte[0];
    } else {
      final byte[] d0 = this.directories.get(0).descriptor();
      RowGroupDescriptor.validate(d0);
      final int columnCount = RowGroupDescriptor.columnCount(d0);
      this.columnKinds = new byte[columnCount];
      for (int c = 0; c < columnCount; c++) {
        this.columnKinds[c] = RowGroupDescriptor.kind(d0, c);
      }
      // Leaf 0 is a SAMPLE of the store's shape, and the twenty-five dispatch sites below treat it
      // as the definition. Check the rest agree, once, here — the descriptors are already in memory
      // (no page read) and the kinds are contiguous, so it is one range comparison per leaf.
      //
      // Task #45: commit-time maintenance rebuilt one leaf from the DECLARED column kinds and wrote
      // its descriptor as STRING_DICT while the payload and the metadata stayed STRING_GLOBAL. Every
      // guard downstream passed, because each was asking leaf 0. The wrong decode surfaced four
      // rounds later as "known-corrupt BODY segment", which named the wrong component and the wrong
      // problem. Refusing HERE reports the actual disagreement, at the only place that can see it.
      verifyEveryLeafAgreesWithLeafZero(d0);
    }
    this.columns = new ColumnSlice[columnKinds.length][];
    this.identityColumns = new ColumnSlice[columnKinds.length][];
    this.columnBytes = new byte[columnKinds.length][][];
    this.bloomBytes = new byte[columnKinds.length][][];
    this.stringExtrema = new StringValueExtrema[columnKinds.length];
    this.longExtrema = new LongValueExtrema[columnKinds.length];
    this.allPresentLeaves = new long[columnKinds.length][];
    this.zoneIndices = new ZoneIndex[columnKinds.length];
    this.stringSupplementary = new byte[columnKinds.length];
    this.corruptColumns = new byte[columnKinds.length];
    this.columnSlabs = new ColumnSlabs(columnKinds.length);
    SirixCleaner.register(this, columnSlabs);
    this.residencyPins = new AtomicIntegerArray(columnKinds.length + 1);
    this.chargedSliceBytes = new long[columnKinds.length];
    this.chargedIdentityBytes = new long[columnKinds.length];
    this.chargedBodyBytes = new long[columnKinds.length];
  }

  /**
   * Establish the invariant the whole class dispatches on: every leaf declares the same column
   * encodings.
   *
   * <p>
   * Throws rather than degrading, and that is deliberate. A kind-inconsistent store is not a store
   * with one bad column — its leaves disagree about what the bytes MEAN, so no route over it can be
   * trusted, including the ones that would otherwise "fall back". The throw is typed
   * ({@link ProjectionStoreInconsistentException}) precisely so the fallback machinery can tell it
   * apart from undecodable bytes and decline the whole store WITHOUT memoizing a column as corrupt
   * (task #50) — the memo is what turned one mis-dispatch into a permanently disabled column.
   * </p>
   *
   * @param d0 leaf 0's descriptor, already read by the caller; never {@code null}
   */
  private void verifyEveryLeafAgreesWithLeafZero(final byte[] d0) {
    final int leaves = directories.size();
    if (leaves < PARALLEL_VERIFY_MIN_LEAVES) {
      for (int leaf = 1; leaf < leaves; leaf++) {
        verifyLeafAgreesWithLeafZero(d0, leaf);
      }
      return;
    }
    // Every leaf's check is independent and reads only immutable descriptor bytes, so a large store's
    // leaves are checked over disjoint index ranges on the common pool. A failure is reported for the
    // LOWEST failing leaf and re-run serially, so the exception is the one the serial loop throws.
    final AtomicInteger firstFailure = new AtomicInteger(Integer.MAX_VALUE);
    IntStream.range(1, leaves).parallel().forEach(leaf -> {
      if (leaf >= firstFailure.get()) {
        return;
      }
      try {
        verifyLeafAgreesWithLeafZero(d0, leaf);
      } catch (final RuntimeException failure) {
        firstFailure.accumulateAndGet(leaf, Math::min);
      }
    });
    final int failed = firstFailure.get();
    if (failed != Integer.MAX_VALUE) {
      verifyLeafAgreesWithLeafZero(d0, failed);
      throw new IllegalStateException("leaf " + failed + " failed its descriptor check concurrently but not serially");
    }
  }

  /** Leaves at or above which {@link #verifyEveryLeafAgreesWithLeafZero} runs on the common pool. */
  private static final int PARALLEL_VERIFY_MIN_LEAVES = 4096;

  private void verifyLeafAgreesWithLeafZero(final byte[] d0, final int leaf) {
    final byte[] di = directories.get(leaf).descriptor();
    RowGroupDescriptor.validate(di);
    if (!RowGroupDescriptor.kindsAgree(d0, di)) {
      throw new ProjectionStoreInconsistentException(leaf, describeDisagreement(d0, di));
    }
  }

  /**
   * Name the first column the two descriptors disagree about, so the refusal says what is wrong
   * instead of that something is. Cold path — only ever reached on the way to throwing.
   */
  private static String describeDisagreement(final byte[] d0, final byte[] di) {
    final int columns = RowGroupDescriptor.columnCount(d0);
    final int otherColumns = RowGroupDescriptor.columnCount(di);
    if (columns != otherColumns) {
      return "leaf 0 declares " + columns + " columns, this leaf declares " + otherColumns;
    }
    for (int c = 0; c < columns; c++) {
      final byte expected = RowGroupDescriptor.kind(d0, c);
      final byte actual = RowGroupDescriptor.kind(di, c);
      if (expected != actual) {
        return "column " + c + " is kind " + expected + " in leaf 0 but kind " + actual + " here";
      }
    }
    return "column count and kinds agree — the disagreement was transient";
  }

  /** {@link #stringDictSupplementaryMemo} — not yet established for this column. */
  public static final byte SUPPLEMENTARY_UNKNOWN = 0;

  /** {@link #stringDictSupplementaryMemo} — no dictionary entry holds a supplementary character. */
  public static final byte SUPPLEMENTARY_NONE = 1;

  /** {@link #stringDictSupplementaryMemo} — at least one dictionary entry holds one. */
  public static final byte SUPPLEMENTARY_PRESENT = 2;

  /**
   * Whether ANY dictionary entry of a STRING_DICT column holds a supplementary character (a 4-byte
   * UTF-8 sequence) — the one case where unsigned byte order and the interpreter's collation
   * disagree, so a comparison must decode instead of running
   * {@link Arrays#compareUnsigned(byte[], byte[])}.
   *
   * <p>
   * READ-ONLY: this never sweeps. Callers that compare the column's values millions of times (top-k
   * selection) otherwise re-derive it per COMPARISON, rescanning both operands' bytes each time — but
   * a sweep of its own costs more than it saves, so the verdict is a by-product of
   * {@link #stringValueExtrema}, which already walks every entry. Answer
   * {@link #SUPPLEMENTARY_UNKNOWN} by taking the exact per-pair path; it is never wrong, only slower.
   *
   * @return one of {@link #SUPPLEMENTARY_UNKNOWN}, {@link #SUPPLEMENTARY_NONE},
   *         {@link #SUPPLEMENTARY_PRESENT}
   */
  public byte stringDictSupplementaryMemo(final int col) {
    if (col < 0 || col >= columnKinds.length
        || columnKinds[col] != ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT) {
      return SUPPLEMENTARY_UNKNOWN;
    }
    return stringSupplementary[col];
  }

  /**
   * Per-leaf VALUE extrema of a STRING_DICT column — the two smallest and the two largest REFERENCED
   * values of every leaf, as dict ids and as materialized bytes ({@link StringValueExtrema}). A
   * slice's own {@code min()}/{@code max()} are dict IDS for this kind — meaningless for value order
   * — so an order-aware caller (the sorted scan's best-first plan) needs this instead, and it needs
   * the BYTES: a plan over 97,654 leaves compares extrema ACROSS leaves, and resolving each one
   * through its own leaf's dictionary would need every dictionary decoded — the whole column
   * resident, which is exactly what a bounded top-k must never require.
   *
   * <p>
   * The SECOND extremum is what makes a same-column {@code <>} predicate prunable: under
   * {@code WHERE c <> lit ORDER BY c} a leaf's best MATCHING value is its second-smallest whenever
   * its smallest is the excluded literal (ClickBench q25: the empty string is every leaf's minimum,
   * so on first extrema alone every leaf ties and nothing can be skipped).
   * </p>
   *
   * <p>
   * Referenced-and-present gated, like {@link ProjectionColumnScan#stringDictMinMax}: a dictionary
   * can hold PHANTOM entries no live row points at, and a phantom extremum would weaken every prune
   * built on it. Data-derived and literal-independent, so it is memoized per column and shared by
   * every query — the same publication discipline as {@link #column}. The walk reads the retained
   * slices when the column is resident and otherwise decodes leaf ranges through the fetcher and
   * drops them — it never holds the column — fanned out over the common pool in 64-aligned leaf
   * ranges when the store is large enough for the fan-out to pay ({@link #memoPassRanges}) and, for a
   * fetching pass, the fetcher permits concurrent ranged fetches.
   * </p>
   *
   * @throws IllegalStateException if {@code col} is not a STRING_DICT column
   */
  public StringValueExtrema stringValueExtrema(final int col, final ColumnSegmentFetcher fetcher) {
    if (col < 0 || col >= columnKinds.length
        || columnKinds[col] != ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT) {
      throw new IllegalStateException("Column " + col + " is not STRING_DICT");
    }
    if (fetcher == null) {
      throw new IllegalArgumentException("fetcher must not be null");
    }
    final StringValueExtrema hit = stringExtrema[col];
    if (hit != null) {
      return hit;
    }
    final long t0 = MEMO_DIAG
        ? System.nanoTime()
        : 0L;
    final int n = directories.size();
    final ColumnSlice[] resident = columns[col];
    final int ranges = resident != null || fetcher.rangedFetchIsConcurrent()
        ? memoPassRanges(n)
        : 1;
    final ExtremaRange[] parts = new ExtremaRange[ranges];
    forEachMemoRange(n, ranges, (from, to, r) -> parts[r] = extremaOfRange(col, from, to, resident, fetcher));
    // Stitch the ranges' entries into one leaf-indexed table: ids and lengths land at 4 * leaf, the
    // bytes at a running prefix, each range's bytes copied once as a block (they are already in
    // entry order within the range).
    long totalBytes = 0L;
    boolean anySupplementary = false;
    for (final ExtremaRange part : parts) {
      if (part == null) {
        continue; // a trailing range the 64-alignment left empty
      }
      totalBytes += part.byteLen;
      anySupplementary |= part.supplementary;
    }
    if (totalBytes > Integer.MAX_VALUE - 16) {
      throw new IllegalStateException("String extrema of column " + col + " exceed " + totalBytes + " bytes");
    }
    final int[] ids = new int[4 * n];
    final int[] offsets = new int[4 * n + 1];
    final byte[] bytes = new byte[(int) totalBytes];
    int entry = 0;
    int running = 0;
    for (final ExtremaRange part : parts) {
      if (part == null) {
        continue;
      }
      final int entries = part.ids.length;
      System.arraycopy(part.ids, 0, ids, entry, entries);
      System.arraycopy(part.bytes, 0, bytes, running, part.byteLen);
      for (int e = 0; e < entries; e++) {
        offsets[entry + e] = running;
        running += part.lengths[e];
      }
      entry += entries;
    }
    offsets[4 * n] = running;
    if (running != totalBytes) {
      throw new IllegalStateException("String extrema stitch mismatch: " + running + " of " + totalBytes + " bytes");
    }
    // A leaf whose sweep short-circuited leaves the column verdict at PRESENT, which is exactly
    // right; NONE is only recorded after every entry of every leaf was read.
    stringSupplementary[col] = anySupplementary
        ? SUPPLEMENTARY_PRESENT
        : SUPPLEMENTARY_NONE;
    final StringValueExtrema built = new StringValueExtrema(n, ids, bytes, offsets);
    final StringValueExtrema published;
    synchronized (this) {
      final StringValueExtrema existing = stringExtrema[col];
      if (existing != null) {
        published = existing;
      } else {
        final StringValueExtrema[] next = stringExtrema.clone();
        next[col] = built;
        stringExtrema = next;
        published = built;
      }
    }
    if (MEMO_DIAG) {
      System.err.printf("[memo] stringExtrema col=%d leaves=%d ranges=%d resident=%b bytes=%d ms=%.2f%n", col, n,
          ranges, resident != null, running, (System.nanoTime() - t0) / 1e6);
    }
    return published;
  }

  /**
   * The memoized value extrema of one STRING_DICT column
   * ({@link ProjectionColumnStore#stringValueExtrema}): four slots per leaf — {@link #MIN1} the
   * smallest referenced value, {@link #MIN2} the second-smallest DISTINCT one, {@link #MAX1} the
   * largest, {@link #MAX2} the second-largest distinct one — each as the leaf's dict id ({@code -1}
   * when the leaf has no such value) with its bytes materialized in one shared array, so two leaves'
   * extrema compare without either leaf's dictionary in memory. Immutable once published.
   */
  public static final class StringValueExtrema {
    public static final int MIN1 = 0;
    public static final int MIN2 = 1;
    public static final int MAX1 = 2;
    public static final int MAX2 = 3;
    private final int leafCount;
    private final int[] ids;
    private final byte[] bytes;
    private final int[] offsets;

    StringValueExtrema(final int leafCount, final int[] ids, final byte[] bytes, final int[] offsets) {
      if (ids.length != 4 * leafCount || offsets.length != 4 * leafCount + 1) {
        throw new IllegalArgumentException("Extrema table shape does not match " + leafCount + " leaves");
      }
      this.leafCount = leafCount;
      this.ids = ids;
      this.bytes = bytes;
      this.offsets = offsets;
    }

    public int leafCount() {
      return leafCount;
    }

    /** The leaf's dict id in {@code slot}, or {@code -1} when the leaf has no such value. */
    public int id(final int leaf, final int slot) {
      return ids[4 * leaf + slot];
    }

    public boolean has(final int leaf, final int slot) {
      return ids[4 * leaf + slot] >= 0;
    }

    /** Start of the slot's value in {@link #bytes()}. */
    public int offset(final int leaf, final int slot) {
      return offsets[4 * leaf + slot];
    }

    /** Length of the slot's value in {@link #bytes()} ({@code 0} for an absent slot). */
    public int length(final int leaf, final int slot) {
      final int e = 4 * leaf + slot;
      return offsets[e + 1] - offsets[e];
    }

    /** The shared value bytes, addressed through {@link #offset}/{@link #length}. Never modified. */
    public byte[] bytes() {
      return bytes;
    }
  }

  /**
   * Per-leaf extrema of a column's LONG lane — the two smallest and the two largest DISTINCT present
   * values of every leaf ({@link LongValueExtrema}) — for the ordered-long kinds and for
   * {@link ProjectionIndexRowGroupPage#COLUMN_KIND_STRING_GLOBAL}, whose lane holds dictionary ids.
   * The numeric twin of {@link #stringValueExtrema}: the descriptor zone already gives a leaf's first
   * extremum for free, but the SECOND one is what a same-column {@code <>} predicate needs to bound
   * what remains ({@code WHERE c <> lit ORDER BY c} with {@code lit} every leaf's minimum — the empty
   * string's id, under a rank-ordered global dictionary, is exactly that at 100M rows), and no
   * descriptor carries it. Exact where the zone may be loose: read from the decoded lane itself.
   *
   * <p>
   * Data-derived and literal-independent, so it is memoized per column and shared by every query. The
   * walk reads the retained slices when the column is resident and otherwise decodes leaf ranges
   * through the fetcher and drops them — it never holds the column — fanned out like
   * {@link #stringValueExtrema}. Rowless and all-missing leaves have no slot set.
   * </p>
   *
   * @throws IllegalStateException if {@code col}'s long lane is not an order
   */
  public LongValueExtrema longValueExtrema(final int col, final ColumnSegmentFetcher fetcher) {
    if (col < 0 || col >= columnKinds.length || !ProjectionColumnScan.zonePrunableKind(columnKinds[col])) {
      throw new IllegalStateException("Column " + col + " has no ordered long lane");
    }
    if (fetcher == null) {
      throw new IllegalArgumentException("fetcher must not be null");
    }
    final LongValueExtrema hit = longExtrema[col];
    if (hit != null) {
      return hit;
    }
    final long t0 = MEMO_DIAG
        ? System.nanoTime()
        : 0L;
    final int n = directories.size();
    final ColumnSlice[] resident = columns[col];
    final int ranges = resident != null || fetcher.rangedFetchIsConcurrent()
        ? memoPassRanges(n)
        : 1;
    // Every range writes only its own leaves' four slots and its own presence words (range bounds
    // are multiples of 64 leaves, so 4 * leaf slots never share a word across ranges either).
    final long[] values = new long[4 * n];
    final long[] present = new long[(4 * n + 63) >>> 6];
    forEachMemoRange(n, ranges, (from, to, r) -> longExtremaOfRange(col, from, to, resident, fetcher, values, present));
    final LongValueExtrema built = new LongValueExtrema(n, values, present);
    final LongValueExtrema published;
    synchronized (this) {
      final LongValueExtrema existing = longExtrema[col];
      if (existing != null) {
        published = existing;
      } else {
        final LongValueExtrema[] next = longExtrema.clone();
        next[col] = built;
        longExtrema = next;
        published = built;
      }
    }
    if (MEMO_DIAG) {
      System.err.printf("[memo] longExtrema col=%d leaves=%d ranges=%d resident=%b ms=%.2f%n", col, n, ranges,
          resident != null, (System.nanoTime() - t0) / 1e6);
    }
    return published;
  }

  /**
   * The memoized long-lane extrema of one column ({@link ProjectionColumnStore#longValueExtrema}):
   * four slots per leaf in {@link StringValueExtrema}'s slot order — {@link StringValueExtrema#MIN1}
   * the smallest present value, {@link StringValueExtrema#MIN2} the second-smallest DISTINCT one,
   * {@link StringValueExtrema#MAX1} the largest, {@link StringValueExtrema#MAX2} the second-largest
   * distinct one — each flagged present or absent. Immutable once published.
   */
  public static final class LongValueExtrema {
    private final int leafCount;
    private final long[] values;
    private final long[] present;

    LongValueExtrema(final int leafCount, final long[] values, final long[] present) {
      if (values.length != 4 * leafCount || present.length != (4 * leafCount + 63) >>> 6) {
        throw new IllegalArgumentException("Extrema table shape does not match " + leafCount + " leaves");
      }
      this.leafCount = leafCount;
      this.values = values;
      this.present = present;
    }

    public int leafCount() {
      return leafCount;
    }

    /**
     * Whether the leaf has a value in {@code slot} (a leaf with one distinct value has no second slot).
     */
    public boolean has(final int leaf, final int slot) {
      final int e = 4 * leaf + slot;
      return (present[e >>> 6] & 1L << (e & 63)) != 0L;
    }

    /** The leaf's value in {@code slot}; meaningful only when {@link #has} holds. */
    public long value(final int leaf, final int slot) {
      return values[4 * leaf + slot];
    }
  }

  private void longExtremaOfRange(final int col, final int from, final int to, final ColumnSlice @Nullable [] resident,
      final ColumnSegmentFetcher fetcher, final long[] values, final long[] present) {
    if (resident != null) {
      for (int leaf = from; leaf < to; leaf++) {
        longExtremaOfLeaf(resident[leaf], leaf, values, present);
      }
      return;
    }
    for (int w = from; w < to; w += MEMO_DECODE_WINDOW) {
      final int wTo = Math.min(w + MEMO_DECODE_WINDOW, to);
      try (ScratchLease lanes = ScratchLease.of(Math.max(1L, laneBytes(w, wTo - w)), ScratchUse.PROJECTION)) {
        final ColumnSlice[] decoded = decodeLeafSlices(col, null, w, wTo - w, fetcher, lanes.segment());
        for (int i = 0; i < decoded.length; i++) {
          longExtremaOfLeaf(decoded[i], w + i, values, present);
        }
      }
    }
  }

  /**
   * One leaf's contribution to {@link #longValueExtrema}: its smallest, second-smallest, largest and
   * second-largest DISTINCT present long values into slots {@code 4 * leaf + slot}. Writes only its
   * own slots and presence bits (a range owns whole 64-leaf blocks, hence whole presence words), so
   * ranges run concurrently without coordination. One pass over the lane, branch-light: the two
   * candidates per side are kept as running values and a distinct-count of how many are set.
   */
  // Sonar S3776: a hot loop kept as one compiled unit. Splitting it changes what the compiler inlines
  // and holds in registers.
  @SuppressWarnings("java:S3776")
  private static void longExtremaOfLeaf(final @Nullable ColumnSlice slice, final int leaf, final long[] values,
      final long[] present) {
    if (slice == null || slice.rowCount() <= 0) {
      return;
    }
    if (!slice.hasNumericLane()) {
      return; // no long lane: the caller sees the slots absent and treats the leaf as unbounded
    }
    final MemorySegment lane = slice.laneSegment();
    final long laneBase = slice.laneBase();
    final long[] presence = slice.presenceWords();
    final int rowCount = slice.rowCount();
    long min1 = Long.MAX_VALUE;
    long min2 = Long.MAX_VALUE;
    long max1 = Long.MIN_VALUE;
    long max2 = Long.MIN_VALUE;
    int distinctSeen = 0; // 0, 1, or 2+ — enough to tell whether a second slot exists
    for (int r = 0; r < rowCount; r++) {
      if (presence != null && (presence[r >>> 6] & 1L << (r & 63)) == 0L) {
        continue;
      }
      final long v = SegmentAccess.getLong(lane, laneBase + ((long) r << 3));
      if (distinctSeen == 0) {
        min1 = v;
        max1 = v;
        distinctSeen = 1;
        continue;
      }
      if (v < min1) {
        min2 = min1;
        min1 = v;
        distinctSeen = 2;
      } else if (v > min1 && v < min2) {
        min2 = v;
        distinctSeen = 2;
      }
      if (v > max1) {
        max2 = max1;
        max1 = v;
        distinctSeen = 2;
      } else if (v < max1 && v > max2) {
        max2 = v;
        distinctSeen = 2;
      }
    }
    if (distinctSeen == 0) {
      return;
    }
    final int base = 4 * leaf;
    values[base + StringValueExtrema.MIN1] = min1;
    values[base + StringValueExtrema.MAX1] = max1;
    setSlot(present, base + StringValueExtrema.MIN1);
    setSlot(present, base + StringValueExtrema.MAX1);
    if (distinctSeen == 2) {
      // With two distinct values both second slots are set: the second-smallest and the
      // second-largest exist (they may be the same value, or the other side's first).
      values[base + StringValueExtrema.MIN2] = min2;
      values[base + StringValueExtrema.MAX2] = max2;
      setSlot(present, base + StringValueExtrema.MIN2);
      setSlot(present, base + StringValueExtrema.MAX2);
    }
  }

  private static void setSlot(final long[] present, final int slot) {
    present[slot >>> 6] |= 1L << (slot & 63);
  }

  /** One contiguous leaf range's share of a {@link #stringValueExtrema} pass. */
  private static final class ExtremaRange {
    /** Four per leaf of the range ({@link StringValueExtrema} slot order), {@code -1} when absent. */
    final int[] ids;
    /** Byte length of each entry ({@code 0} when absent), parallel to {@link #ids}. */
    final int[] lengths;
    /** The entries' bytes in entry order; {@code byteLen} of them are live. */
    byte[] bytes;
    int byteLen;
    /** Whether any dictionary entry of the range holds a supplementary character. */
    boolean supplementary;

    ExtremaRange(final int leaves) {
      this.ids = new int[4 * leaves];
      this.lengths = new int[4 * leaves];
      this.bytes = new byte[Math.max(256, 64 * leaves)];
    }

    void append(final byte[] src, final int off, final int len) {
      if (byteLen + len > bytes.length) {
        bytes = Arrays.copyOf(bytes, Math.max(bytes.length << 1, byteLen + len));
      }
      System.arraycopy(src, off, bytes, byteLen, len);
      byteLen += len;
    }
  }

  /**
   * Leaves per decode batch of a memo pass that has to fetch: bounds the bytes a worker holds at
   * once.
   */
  private static final int MEMO_DECODE_WINDOW = 256;

  private ExtremaRange extremaOfRange(final int col, final int from, final int to,
      final ColumnSlice @Nullable [] resident, final ColumnSegmentFetcher fetcher) {
    final ExtremaRange part = new ExtremaRange(to - from);
    if (resident != null) {
      for (int leaf = from; leaf < to; leaf++) {
        extremaOfLeaf(resident[leaf], leaf - from, part);
      }
      return part;
    }
    for (int w = from; w < to; w += MEMO_DECODE_WINDOW) {
      final int wTo = Math.min(w + MEMO_DECODE_WINDOW, to);
      final ColumnSlice[] decoded = decodeLeafSlices(col, null, w, wTo - w, fetcher, null);
      for (int i = 0; i < decoded.length; i++) {
        extremaOfLeaf(decoded[i], w + i - from, part);
      }
    }
    return part;
  }

  /**
   * One leaf's contribution to {@link #stringValueExtrema}: its smallest, second-smallest, largest
   * and second-largest REFERENCED dictionary entries into the range's slots {@code 4 * local + slot}
   * ({@code -1} where the leaf has no such value), their bytes appended in slot order, and whether
   * its dictionary holds a supplementary character folded into the range's verdict. Writes only its
   * own slots and reads only its own immutable slice, so ranges run concurrently without
   * coordination.
   */
  private static void extremaOfLeaf(final @Nullable ColumnSlice slice, final int local, final ExtremaRange part) {
    final int base = 4 * local;
    Arrays.fill(part.ids, base, base + 4, -1);
    if (slice == null || slice.rowCount() <= 0) {
      return;
    }
    final byte[] dictBytes = slice.dictBytes();
    final int[] dictOffsets = slice.dictOffsets();
    final int[] rowIds = slice.stringDictIds();
    if (dictBytes == null || dictOffsets == null || rowIds == null) {
      return; // no dict lanes: the caller sees -1 and treats the leaf as unbounded
    }
    final int dictSize = dictOffsets.length - 1;
    if (dictSize == 0) {
      return;
    }
    // Scratch is per leaf rather than reused across them: the walk runs once per column, so a
    // 128-byte bitset per leaf costs nothing, and sharing one is the only thing that would stand
    // between the ranges and running concurrently.
    final long[] referenced = new long[(dictSize + 63) >>> 6];
    final long[] presence = slice.presenceWords();
    final int rowCount = slice.rowCount();
    for (int r = 0; r < rowCount; r++) {
      if (presence != null && (presence[r >>> 6] & 1L << (r & 63)) == 0L) {
        continue;
      }
      final int id = rowIds[r];
      referenced[id >>> 6] |= 1L << (id & 63);
    }
    // One pass over this leaf's entries settles the collation gate for all of its comparisons.
    boolean supplementary = false;
    for (int i = 0; i < dictSize && !supplementary; i++) {
      supplementary =
          ProjectionIndexScan.hasFourByteUtf8(dictBytes, dictOffsets[i], dictOffsets[i + 1] - dictOffsets[i]);
    }
    part.supplementary |= supplementary;
    int min1 = -1;
    int min2 = -1;
    int max1 = -1;
    int max2 = -1;
    for (int i = 0; i < dictSize; i++) {
      if ((referenced[i >>> 6] & 1L << (i & 63)) == 0L) {
        continue;
      }
      if (min1 < 0) {
        min1 = i;
        max1 = i;
        continue;
      }
      // Two DISTINCT extrema per side: an entry equal to the current first stays out of the second
      // slot (a dictionary is not obliged to be duplicate-free), and an entry equal to the current
      // second changes nothing.
      final int cmpMin = compareDictEntries(dictBytes, dictOffsets, i, min1);
      if (cmpMin < 0) {
        min2 = min1;
        min1 = i;
      } else if (cmpMin > 0 && (min2 < 0 || compareDictEntries(dictBytes, dictOffsets, i, min2) < 0)) {
        min2 = i;
      }
      final int cmpMax = compareDictEntries(dictBytes, dictOffsets, i, max1);
      if (cmpMax > 0) {
        max2 = max1;
        max1 = i;
      } else if (cmpMax < 0 && (max2 < 0 || compareDictEntries(dictBytes, dictOffsets, i, max2) > 0)) {
        max2 = i;
      }
    }
    part.ids[base + StringValueExtrema.MIN1] = min1;
    part.ids[base + StringValueExtrema.MIN2] = min2;
    part.ids[base + StringValueExtrema.MAX1] = max1;
    part.ids[base + StringValueExtrema.MAX2] = max2;
    for (int slot = 0; slot < 4; slot++) {
      final int id = part.ids[base + slot];
      if (id < 0) {
        continue;
      }
      final int off = dictOffsets[id];
      final int len = dictOffsets[id + 1] - off;
      part.lengths[base + slot] = len;
      part.append(dictBytes, off, len);
    }
  }

  /**
   * Order of two entries of ONE dictionary under the interpreter's Unicode codepoint collation.
   */
  private static int compareDictEntries(final byte[] dictBytes, final int[] dictOffsets, final int a, final int b) {
    final int aOff = dictOffsets[a];
    final int aLen = dictOffsets[a + 1] - aOff;
    final int bOff = dictOffsets[b];
    final int bLen = dictOffsets[b + 1] - bOff;
    return Arrays.compareUnsigned(dictBytes, aOff, aOff + aLen, dictBytes, bOff, bOff + bLen);
  }

  /**
   * Bitset over leaves: bit {@code leaf} set when {@code col} is ALL-PRESENT on the leaf — every row
   * carries a value (a rowless leaf vacuously). The truth costs ONE read of the column's BODY chain
   * the first time it is asked per column: the encoder writes a one-byte presence marker ahead of the
   * payload ({@link ProjectionIndexColumnSegmentCodec#bodyAllPresent}), so the pass reads the marker
   * of each verified segment and retains nothing; a resident column answers from its slices, a
   * byte-cached one from its cached segments, at no I/O. Memoized per column: the answer is a
   * property of the data, shared by every query.
   *
   * <p>
   * What it buys: the sorted scan's best-first plan may skip a leaf on its zone bound only once it
   * knows no matching row there can hide a MISSING order key (such a row obliges the whole scan to
   * decline to the interpreter). That precondition used to be established by DECODING every leaf's
   * order columns — the whole column, window by window, before a single row was compared — which is
   * what made a windowed top-k over 97,654 leaves cost seconds for ten rows.
   * </p>
   */
  public long[] allPresentLeaves(final int col, final ColumnSegmentFetcher fetcher) {
    if (col < 0 || col >= columnKinds.length) {
      throw new IllegalArgumentException("column " + col + " of " + columnKinds.length);
    }
    if (fetcher == null) {
      throw new IllegalArgumentException("fetcher must not be null");
    }
    final long[] hit = allPresentLeaves[col];
    if (hit != null) {
      return hit;
    }
    final long t0 = MEMO_DIAG
        ? System.nanoTime()
        : 0L;
    final int n = directories.size();
    final long[] bits = new long[(n + 63) >>> 6];
    final ColumnSlice[] resident = columns[col];
    final byte[][] retainedBytes = resident == null
        ? completeChainOrNull(columnBytes[col], n)
        : null;
    final String source;
    if (resident != null) {
      source = "slices";
      forEachMemoRange(n, memoPassRanges(n), (from, to, r) -> {
        for (int leaf = from; leaf < to; leaf++) {
          final ColumnSlice slice = resident[leaf];
          if (slice.rowCount() <= 0
              || ProjectionIndexColumnSegmentCodec.allPresent(slice.presenceWords(), slice.rowCount())) {
            bits[leaf >>> 6] |= 1L << (leaf & 63);
          }
        }
      });
    } else if (retainedBytes != null) {
      source = "bytes";
      forEachMemoRange(n, memoPassRanges(n), (from, to, r) -> {
        for (int leaf = from; leaf < to; leaf++) {
          if (RowGroupDescriptor.rowCount(directories.get(leaf).descriptor()) <= 0
              || ProjectionIndexColumnSegmentCodec.bodyAllPresent(retainedBytes[leaf])) {
            bits[leaf >>> 6] |= 1L << (leaf & 63);
          }
        }
      });
    } else {
      source = "fetch";
      final int segId = ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col);
      final int ranges = fetcher.rangedFetchIsConcurrent()
          ? memoPassRanges(n)
          : 1;
      forEachMemoRange(n, ranges, (from, to, r) -> {
        for (int w = from; w < to; w += MEMO_FETCH_WINDOW) {
          final int wTo = Math.min(w + MEMO_FETCH_WINDOW, to);
          final byte[][] bodies = fetchLeafSegments(null, w, wTo - w, segId,
              ProjectionIndexColumnSegmentCodec.SEG_KIND_BODY, false, fetcher);
          for (int i = 0; i < bodies.length; i++) {
            final int leaf = w + i;
            if (RowGroupDescriptor.rowCount(directories.get(leaf).descriptor()) <= 0
                || ProjectionIndexColumnSegmentCodec.bodyAllPresent(bodies[i])) {
              bits[leaf >>> 6] |= 1L << (leaf & 63);
            }
          }
        }
      });
    }
    final long[] published;
    synchronized (this) {
      final long[] existing = allPresentLeaves[col];
      if (existing != null) {
        published = existing;
      } else {
        final long[][] next = allPresentLeaves.clone();
        next[col] = bits;
        allPresentLeaves = next;
        published = bits;
      }
    }
    if (MEMO_DIAG) {
      int set = 0;
      for (final long word : bits) {
        set += Long.bitCount(word);
      }
      System.err.printf("[memo] allPresent col=%d leaves=%d allPresent=%d source=%s ms=%.2f%n", col, n, set, source,
          (System.nanoTime() - t0) / 1e6);
    }
    return published;
  }

  /** Leaves per fetch batch of a marker pass: one ranged fetch, then the segments are dropped. */
  private static final int MEMO_FETCH_WINDOW = 1024;

  /** {@code chain} when it holds a segment for every one of {@code n} leaves, else {@code null}. */
  private static byte @Nullable [][] completeChainOrNull(final byte @Nullable [][] chain, final int n) {
    if (chain == null || chain.length != n) {
      return null;
    }
    for (final byte[] segment : chain) {
      if (segment == null) {
        return null;
      }
    }
    return chain;
  }

  /**
   * Leaf-indexed mirrors of one column's descriptor entries
   * ({@link ProjectionColumnStore#zoneIndex}): the zone {@code min}/{@code max} the encoder wrote
   * beside each BODY segment, the column flags, and whether the entry exists at all. A
   * {@code min > max} pair is the format's all-missing marker (rowless leaf, or every cell missing),
   * never a real range. Immutable once published.
   */
  public static final class ZoneIndex {
    private final long[] min;
    private final long[] max;
    private final byte[] flags;
    private final long[] known;

    ZoneIndex(final long[] min, final long[] max, final byte[] flags, final long[] known) {
      this.min = min;
      this.max = max;
      this.flags = flags;
      this.known = known;
    }

    /** Whether the leaf's descriptor lists the column's BODY entry (the range is UNKNOWN otherwise). */
    public boolean known(final int leaf) {
      return (known[leaf >>> 6] & 1L << (leaf & 63)) != 0L;
    }

    public long min(final int leaf) {
      return min[leaf];
    }

    public long max(final int leaf) {
      return max[leaf];
    }

    public byte flags(final int leaf) {
      return flags[leaf];
    }

    /** The format's all-missing marker: no present value on the leaf, so no range to reason with. */
    public boolean allMissing(final int leaf) {
      return min[leaf] > max[leaf];
    }
  }

  /**
   * The column's zone mirrors for every leaf, gathered ONCE from the descriptors into leaf-indexed
   * arrays. {@link #columnZoneRange} answers the same question for one leaf at the price of a
   * descriptor binary search plus two dependent loads; a plan that asks it for all 97,654 leaves of a
   * 100M-row store pays tens of milliseconds per column per query for what is a constant of the
   * build. Memoized per column, published like {@link #column}.
   */
  public ZoneIndex zoneIndex(final int col) {
    if (col < 0 || col >= columnKinds.length) {
      throw new IllegalArgumentException("column " + col + " of " + columnKinds.length);
    }
    final ZoneIndex hit = zoneIndices[col];
    if (hit != null) {
      return hit;
    }
    final int n = directories.size();
    final long[] min = new long[n];
    final long[] max = new long[n];
    final byte[] flags = new byte[n];
    final long[] known = new long[(n + 63) >>> 6];
    final int segId = ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col);
    forEachMemoRange(n, memoPassRanges(n), (from, to, r) -> {
      for (int leaf = from; leaf < to; leaf++) {
        final byte[] descriptor = directories.get(leaf).descriptor();
        final int entry = RowGroupDescriptor.entryIndexOf(descriptor, segId);
        if (entry < 0) {
          min[leaf] = Long.MAX_VALUE;
          max[leaf] = Long.MIN_VALUE;
          flags[leaf] = ProjectionIndexRowGroupPage.COLUMN_FLAG_UNREPRESENTABLE;
          continue;
        }
        min[leaf] = RowGroupDescriptor.entryMin(descriptor, entry);
        max[leaf] = RowGroupDescriptor.entryMax(descriptor, entry);
        flags[leaf] = RowGroupDescriptor.entryColFlags(descriptor, entry);
        known[leaf >>> 6] |= 1L << (leaf & 63);
      }
    });
    final ZoneIndex built = new ZoneIndex(min, max, flags, known);
    synchronized (this) {
      final ZoneIndex existing = zoneIndices[col];
      if (existing != null) {
        return existing;
      }
      final ZoneIndex[] next = zoneIndices.clone();
      next[col] = built;
      zoneIndices = next;
    }
    return built;
  }

  /** The system property that switches the projection diagnostics on. */
  private static final String PROJ_DIAG_PROPERTY = "sirix.projDiag";

  /** Diagnostics of the memo passes ({@code -Dsirix.projDiag}), read once. */
  private static final boolean MEMO_DIAG = Boolean.getBoolean(PROJ_DIAG_PROPERTY);

  /** Below this many leaves a memo pass stays serial: the fan-out's fixed cost exceeds the work. */
  private static final int MEMO_PASS_MIN = 4096;

  /**
   * At most one memo-pass range per this many leaves, so a range amortizes its fetch and its task.
   */
  private static final int MEMO_RANGE_MIN = 512;

  /**
   * How many ranges a memo pass over {@code n} leaves splits into: one below {@link #MEMO_PASS_MIN},
   * else one per {@link #MEMO_RANGE_MIN} leaves and never more than there are cores.
   */
  private static int memoPassRanges(final int n) {
    if (n < MEMO_PASS_MIN) {
      return 1;
    }
    return Math.max(1, Math.min(Runtime.getRuntime().availableProcessors(), n / MEMO_RANGE_MIN));
  }

  /**
   * A memo pass's work on one contiguous leaf range {@code [from, to)}, the range's index beside it.
   */
  @FunctionalInterface
  private interface LeafRangeTask {
    void run(int from, int to, int range);
  }

  /**
   * Run {@code task} over {@code n} leaves split into {@code ranges} contiguous ranges whose bounds
   * are multiples of 64 — so two ranges never share a bitset word and can OR into one {@code long[]}
   * without coordination. One range runs on the calling thread; more fan out over the common pool,
   * the first failure rethrown on the caller after every range stopped. A range that ends up empty
   * (more ranges than 64-leaf blocks) is skipped, and its part stays {@code null}.
   */
  // Sonar S1181: a worker's failure, an Error included, is handed to the calling thread, which
  // rethrows it.
  @SuppressWarnings("java:S1181")
  private static void forEachMemoRange(final int n, final int ranges, final LeafRangeTask task) {
    if (ranges <= 1) {
      task.run(0, n, 0);
      return;
    }
    final int rangeLen = ((n + ranges - 1) / ranges + 63) & ~63;
    final AtomicReference<Throwable> failed = new AtomicReference<>();
    IntStream.range(0, ranges).parallel().forEach(r -> {
      final int from = r * rangeLen;
      final int to = Math.min(from + rangeLen, n);
      if (from >= to || failed.get() != null) {
        return;
      }
      try {
        task.run(from, to, r);
      } catch (final RuntimeException | Error rangeFailed) {
        failed.compareAndSet(null, rangeFailed);
      }
    });
    rethrowParallelFailure(failed.get());
  }

  private static void rethrowParallelFailure(final @Nullable Throwable failure) {
    if (failure instanceof Error error) {
      throw error;
    }
    if (failure instanceof RuntimeException exception) {
      throw exception;
    }
  }

  /** Whether a fill of {@code col} hit permanent decode corruption (memoized fail-fast). */
  public boolean columnKnownCorrupt(final int col) {
    return col >= 0 && col < corruptColumns.length && corruptColumns[col] != 0;
  }

  public int rowGroupCount() {
    return directories.size();
  }

  public int columnCount() {
    return columnKinds.length;
  }

  /** Column kind byte (from the descriptors — every leaf carries the same shape). */
  public byte columnKind(final int col) {
    return columnKinds[col];
  }

  /** Row count of 0-based leaf {@code i}, straight from its descriptor. */
  /**
   * The column's flags byte on {@code leaf}, straight from the descriptor.
   *
   * <p>
   * Identical to {@code ColumnSlice.flags()} — the encoder writes the one byte into both — but
   * obtainable without decoding the slice, and therefore without fetching the column's segments.
   *
   * @return the flags, or {@code COLUMN_FLAG_UNREPRESENTABLE} when the entry is missing, which fails
   *         closed exactly as an unreadable slice does
   */
  public byte columnFlags(final int leaf, final int col) {
    final byte[] descriptor = directories.get(leaf).descriptor();
    final int entry =
        RowGroupDescriptor.entryIndexOf(descriptor, ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col));
    if (entry < 0) {
      return ProjectionIndexRowGroupPage.COLUMN_FLAG_UNREPRESENTABLE;
    }
    return RowGroupDescriptor.entryColFlags(descriptor, entry);
  }

  /**
   * The column's zone-map range on {@code leaf} — {@code out2[0]} = min, {@code out2[1]} = max.
   *
   * <p>
   * Descriptor truth at ZERO I/O: the encoder writes the same pair into the descriptor entry that
   * {@link ColumnSlice#min()} / {@link ColumnSlice#max()} report, so a range read here is worth
   * exactly as much as one read off a decoded slice, without fetching the column's segments. A
   * {@code min > max} pair is the format's all-missing marker (rowless leaf, or every cell missing on
   * this leaf), never a real range — callers must skip such leaves rather than fold the sentinels in.
   *
   * @return {@code false} when the entry is absent, meaning the range is UNKNOWN. Callers fail closed
   *         on that; a fabricated range would under-report the union and let an index-by-subtraction
   *         accumulator address out of bounds.
   */
  public boolean columnZoneRange(final int leaf, final int col, final long[] out2) {
    if (out2 == null || out2.length < 2) {
      throw new IllegalArgumentException("out2 must hold at least two longs");
    }
    if (col < 0 || col >= columnKinds.length) {
      return false;
    }
    final byte[] descriptor = directories.get(leaf).descriptor();
    final int entry =
        RowGroupDescriptor.entryIndexOf(descriptor, ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col));
    if (entry < 0) {
      return false;
    }
    out2[0] = RowGroupDescriptor.entryMin(descriptor, entry);
    out2[1] = RowGroupDescriptor.entryMax(descriptor, entry);
    return true;
  }

  /** The leaf's descriptor — metadata this store already holds, needing no fetch. */
  public byte[] descriptor(final int leaf) {
    return directories.get(leaf).descriptor();
  }

  public int rowCount(final int leaf) {
    return RowGroupDescriptor.rowCount(directories.get(leaf).descriptor());
  }

  /**
   * Whether the column path can serve {@code col} at all: numeric, boolean, and both string kinds. A
   * per-leaf string column's fill fetches its DICT chain beside the BODY chain — two segment chains
   * instead of one, still only THIS column's bytes, never the whole leaf.
   *
   * <p>
   * {@link ProjectionIndexRowGroupPage#COLUMN_KIND_STRING_GLOBAL} is admitted through
   * {@link ProjectionIndexRowGroupPage#isLongLaneKind}: its slice carries dictionary ids in the
   * NUMERIC lane, which is the shape every consumer here already handles. What makes that safe is
   * that a predicate over such a column is resolved to an ID before it ever reaches a kernel (see the
   * executor's leaf conversion), so the numeric evaluator the slice's shape selects is asking the
   * right question. A string literal meeting a long-lane slice is a route defect, not a slow path,
   * and {@link ProjectionColumnScan#evaluateMask} refuses it loudly rather than comparing an unset
   * long against ids.
   */
  public boolean columnSliceable(final int col) {
    return col >= 0 && col < columnKinds.length
        && (ProjectionIndexRowGroupPage.isLongLaneKind(columnKinds[col])
            || columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_BOOLEAN
            || columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT
            || columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET);
  }

  /** RAW bytes one segment chain spans across every leaf that carries it. */
  private long projectedSegmentChainBytes(final int segId) {
    long total = 0;
    final int n = directories.size();
    for (int i = 0; i < n; i++) {
      final byte[] descriptor = directories.get(i).descriptor();
      final int entry = RowGroupDescriptor.entryIndexOf(descriptor, segId);
      if (entry >= 0) {
        total += RowGroupDescriptor.entryByteLen(descriptor, entry);
      }
    }
    return total;
  }

  /**
   * Bytes a {@link #recordKeys} fill costs: the raw KEYS chain plus the 8 B/row {@code long[]} it
   * DECODES INTO and retains. Unlike the column doors this counts the decoded form explicitly,
   * because that is the part that stays — a 100M-row store retains ~800 MB of keys whose raw chain is
   * a fraction of it, and charging only the chain would leave the larger half unaccounted.
   *
   * @return the projected record-key fill bytes
   */
  public long projectedRecordKeysFillBytes() {
    long total = projectedSegmentChainBytes(ProjectionIndexColumnSegmentCodec.keysColumnSegmentId());
    final int n = directories.size();
    for (int i = 0; i < n; i++) {
      total += 8L * RowGroupDescriptor.rowCount(directories.get(i).descriptor());
    }
    return total;
  }

  /** RAW bytes the BODY chain of {@code col} spans — what a raw-bytes fill retains. */
  private long projectedColumnBodyFillBytes(final int col) {
    if (col < 0 || col >= columnKinds.length) {
      return 0;
    }
    long[] cached = projectedBodyFillBytes.get();
    if (cached == null) {
      cached = new long[columnKinds.length];
      projectedBodyFillBytes.compareAndSet(null, cached);
      cached = projectedBodyFillBytes.get();
    }
    final long known = cached[col];
    if (known != 0) {
      return known;
    }
    final int bodySegId = ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col);
    final long total = sumOverLeaves(directories.size(), i -> {
      final byte[] descriptor = directories.get(i).descriptor();
      final int bodyEntry = RowGroupDescriptor.entryIndexOf(descriptor, bodySegId);
      return bodyEntry >= 0
          ? RowGroupDescriptor.entryByteLen(descriptor, bodyEntry)
          : 0L;
    });
    // A benign same-column race writes the identical sum twice.
    cached[col] = Math.max(1, total);
    return cached[col];
  }

  /**
   * Lazily-computed per-column projected BODY-chain bytes; 0 = not yet computed (a real sum is never
   * 0). Memoized for the same reason as {@link #projectedFillBytes}, and now for a sharper one:
   * {@link #incrementalFillBytes} puts this walk on the PLANNER path, so every gated column of every
   * group or aggregate query would otherwise redo a per-leaf descriptor probe over the whole store
   * once that column's raw BODY chain is published.
   */
  private final AtomicReference<long[]> projectedBodyFillBytes = new AtomicReference<>();

  /**
   * RAW bytes a MASKED fill of {@code col} would fetch: the same BODY (+DICT) walk
   * {@link #projectedColumnFillBytes} does, restricted to the leaves the keep mask leaves standing.
   * Exact rather than scaled, because the mask names the surviving leaf set and the descriptors are
   * already in hand — and because a prune that drops only the rowless leaves of a 3.5 GB column
   * leaves 3.5 GB, which a leaf-count ratio would not reveal.
   *
   * @param col the column
   * @param keepWords bitset over leaf indices; {@code null} means every leaf survives
   * @return the projected masked fill bytes
   */
  public long projectedMaskedFillBytes(final int col, final long @Nullable [] keepWords) {
    if (keepWords == null) {
      return projectedColumnFillBytes(col);
    }
    if (col < 0 || col >= columnKinds.length) {
      return 0;
    }
    final int bodySegId = ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col);
    final int dictSegId = ProjectionIndexColumnSegmentCodec.dictColumnSegmentId(col);
    final byte kind = columnKinds[col];
    return sumOverLeaves(directories.size(), i -> {
      final int word = i >>> 6;
      if (word >= keepWords.length || (keepWords[word] & (1L << (i & 63))) == 0) {
        return 0L;
      }
      final byte[] descriptor = directories.get(i).descriptor();
      long bytes = 0;
      final int bodyEntry = RowGroupDescriptor.entryIndexOf(descriptor, bodySegId);
      if (bodyEntry >= 0) {
        bytes += RowGroupDescriptor.entryByteLen(descriptor, bodyEntry);
      }
      final int dictEntry = RowGroupDescriptor.entryIndexOf(descriptor, dictSegId);
      if (dictEntry >= 0) {
        bytes += RowGroupDescriptor.entryByteLen(descriptor, dictEntry);
      }
      return bytes + decodedColumnResidentBytes(descriptor, col, kind);
    });
  }

  /**
   * Whether a WHOLE-COLUMN fill of {@code col} fits the fill budget — the size half of route
   * viability, which {@link #columnSliceable} (a KIND predicate) deliberately does not answer.
   *
   * @param col the column
   * @return {@code true} when {@link #projectedColumnFillBytes} is within the budget
   */
  public boolean columnFillWithinBudget(final int col) {
    return col >= 0 && col < columnKinds.length
        && fitsMakingRoom(incrementalFillBytes(col, projectedColumnFillBytes(col)), new int[] {col}, false);
  }

  /**
   * Whether the sliced whole-column route is VIABLE for {@code col}: the kind can be sliced AND the
   * fill either fits the budget or has already been paid for.
   *
   * <p>
   * This is the predicate a PLANNER needs, not {@link #columnSliceable} alone. Kind-sliceability says
   * the route could decode the column; it says nothing about the budget
   * {@link #column(int, ColumnSegmentFetcher)} enforces before its first fetch. A planner gating on
   * kind alone selects the sliced arm for an over-budget column, the fill then declines through the
   * budget door, and the exception escapes to a generic fail-soft catch — so the query takes the
   * SLOWEST route and trips a defect counter, instead of the whole-leaf windowed byte scan the budget
   * declined it toward. An already-filled column stays viable: its bytes are resident, so the budget
   * question is moot.
   *
   * @param col the column
   * @return {@code true} when the sliced route can actually serve this column
   */
  public boolean columnFillable(final int col) {
    return columnSliceable(col) && (columnFilled(col) || columnFillWithinBudget(col));
  }

  /**
   * The column's slices across all leaves (ascending rowGroupId), fetching + decoding its BODY
   * segments on first touch through the CALLER's own live {@code fetcher}.
   *
   * @throws IllegalStateException on missing/corrupt segments or a non-sliceable column
   */
  // Sonar S1143, S1163: cleanup is rethrown only without a primary failure. Otherwise it is
  // suppressed on that failure.
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The first
  // failure is rethrown with later ones attached.
  @SuppressWarnings({"java:S1143", "java:S1163", "java:S1181", "Finally"})
  public ColumnSlice[] column(final int col, final ColumnSegmentFetcher fetcher) {
    requireSliceable(col);
    ColumnSlice[] slices = columns[col];
    if (slices != null) {
      // Pin FIRST, then re-read the slot: a release that unpublished the slot after the first read
      // re-checks the pins before it frees the slab (releaseColumnLanes), so a slot still published
      // after this pin cannot be freed under this query. Read-then-pin left a window in which an
      // off-heap lane could be unmapped between the two.
      pinResident(col); // this query is now serving from these lanes — no close may release them
      slices = columns[col];
      if (slices != null) {
        return slices;
      }
    }
    if (corruptColumns[col] != 0) {
      throw new IllegalStateException("Column " + col + " has a known-corrupt BODY segment");
    }
    // BUDGET, before the first fetch (task #78). A whole-column slice fill holds every leaf's BODY
    // (and, for strings, DICT) bytes plus their decoded arrays resident AT ONCE — on a fat string
    // column at 100M rows that is ~8-10 GB and OOMed the heap before serving a row. Over the
    // budget, refuse THROUGH THE ESTABLISHED DECLINE DOOR (the same IllegalStateException callers
    // already answer by falling back to the whole-leaf byte-scan route, which now serves through
    // bounded windowed payload loads). Deliberately NOT memoized as corrupt: nothing is wrong with
    // the store — the projected size is a property of the column, recomputed cheaply, and a later
    // caller with a raised budget must be able to fill.
    final long projected = projectedColumnFillBytes(col);
    checkFillBudget(col, incrementalFillBytes(col, projected), "slice fill");
    // Fill OUTSIDE the monitor: the fetch+decode is the store's only I/O and must not
    // serialize other columns (or evidence readers) behind it. A same-column race does the
    // work twice with identical results — first publish wins.
    pinResident(col);
    final ColumnSlice[][] next = new ColumnSlice[columnKinds.length][];
    slices = fillColumn(col, fetcher);
    final MemorySegment slab = laneSlabOf(slices);
    boolean adopted = false;
    Throwable failure = null;
    try {
      synchronized (this) {
        final ColumnSlice[] existing = columns[col];
        if (existing != null) {
          return existing;
        }
        System.arraycopy(columns, 0, next, 0, next.length);
        next[col] = slices;
        final long charged = incrementalFillBytes(col, projected);
        if (slab != null) {
          columnSlabs.set(col, slab);
        }
        adopted = true;
        chargedSliceBytes[col] = charged;
        retainedFillBytes.addAndGet(charged);
        columns = next;
      }
      return slices;
    } catch (final Throwable primary) {
      failure = primary;
      throw primary;
    } finally {
      if (!adopted) {
        try {
          releaseLaneSlab(slab);
        } catch (final Throwable cleanup) {
          if (failure != null) {
            retainCleanupFailure(failure, cleanup);
          } else {
            throw cleanup;
          }
        }
      }
    }
  }

  private void requireSliceable(final int col) {
    if (!columnSliceable(col)) {
      throw new IllegalStateException("Column " + col + " is not sliceable (kind="
          + (col >= 0 && col < columnKinds.length
              ? columnKinds[col]
              : -1)
          + ")");
    }
  }

  /**
   * Byte budget above which {@link #column(int, ColumnSegmentFetcher)} declines a whole-column slice
   * fill. Same property and derivation as the catalog's whole-leaf eager budget
   * ({@code sirix.projection.eagerMaterializeBytes}): a fill's raw bytes live on the heap beside the
   * decoded slice arrays. The shared heap envelope assigns the projection ceiling and bounds this
   * per-store fill allowance within it.
   */
  private static final long COLUMN_FILL_BUDGET_DEFAULT = HeapCacheBudget.global().projectionFillBytes();

  private static volatile long columnFillBudgetBytes = COLUMN_FILL_BUDGET_DEFAULT;

  /**
   * Test seam: shrink the fill budget so a small store still exercises the decline.
   *
   * @param value the budget in bytes
   * @return the previous budget, for restoring in a finally block
   */
  public static long setColumnFillBudgetBytesForTesting(final long value) {
    final long previous = columnFillBudgetBytes;
    columnFillBudgetBytes = value;
    return previous;
  }

  /**
   * Kill switch: {@code false} restores the static budget with retention for the store's lifetime.
   */
  public static final String RESIDENCY_HEADROOM_PROPERTY = "sirix.projection.residency.headroom";

  /**
   * Whether the headroom share may LOWER what a store retains (R1). Opt-IN, and measured that way.
   *
   * <p>
   * R1 shipped on by default and was reverted to opt-in on the evidence of the 100M leg it was built
   * for. With it on, the same share gates three consumers at once — this budget, the group table and
   * the grouped-distinct ceiling — and a pessimistic sample at a query boundary releases what the
   * query just filled, so the next try re-reads it. Measured at 100M on the 69.6 GB rebuild, same
   * database and code, only this flag moving: q3 (projection-aggregate) 23.4 s cold / 21.1 s hot with
   * it on against 2.4 / 0.09 with it off — hot == cold being the signature of retaining nothing — and
   * q4 ({@code COUNT(DISTINCT UserID)}) never finished, thrashing at 12.6 cores and 16.9 GB RSS with
   * a 763-second concurrent mark cycle, against 1.50 / 1.46 with it off.
   * </p>
   *
   * <p>
   * The mechanism, its scope, its pins and its witnesses all stay: a store that genuinely must bound
   * what it keeps across queries turns it on with {@code -Dsirix.projection.residency.headroom=true}.
   * What it may not do is decide, from one process-wide sample, that a query should throw away the
   * column it is about to read again — and the per-consumer accounting that would make it safe (one
   * accumulator over every claimant of the share, not N independent tests against the whole of it)
   * does not exist yet.
   * </p>
   */
  private static volatile boolean residencyHeadroom =
      Boolean.parseBoolean(System.getProperty(RESIDENCY_HEADROOM_PROPERTY, "false"));

  /**
   * Test seam for the kill switch.
   *
   * @param value {@code false} for the pre-R1 behaviour (static budget, no release)
   * @return the previous value, for restoring in a finally block
   */
  public static boolean setResidencyHeadroomForTesting(final boolean value) {
    final boolean previous = residencyHeadroom;
    residencyHeadroom = value;
    return previous;
  }

  /** Whether headroom-gated residency (R1) is in effect. */
  public static boolean residencyHeadroomEnabled() {
    return residencyHeadroom;
  }

  /**
   * The heap share the retained fills may occupy, sampled at query-scope boundaries; {@code -1}
   * before the first sample.
   *
   * <p>
   * Sampled rather than read per call for two reasons. It is CONSTANT within a query, so every
   * planner predicate and every fill door of one query price against the same figure — a budget that
   * shrank between the route decision and the route's second fill would produce exactly the mid-route
   * decline that the combined-fit rule ({@link #columnsFitWithinBudget}) exists to prevent. And the
   * sample walks the heap pools' post-collection usage, which belongs at a query boundary, not on a
   * planner path a group arm re-enters per pass.
   * </p>
   */
  private static volatile long headroomShareBytes = -1L;

  /**
   * Re-read {@link HeapHeadroom#plannedShareBytes()} — called when a query scope opens and when one
   * closes, and by tests that move the headroom seam without running a query.
   *
   * @return the new share in bytes
   */
  public static long sampleHeadroomShare() {
    final long share = HeapHeadroom.plannedShareBytes();
    headroomShareBytes = share;
    return share;
  }

  /**
   * The budget every residency decision prices against: the static per-store fill budget, and — with
   * R1 in effect — no more than the shared {@link HeapHeadroom#plannedShareBytes() headroom share}.
   *
   * <p>
   * The SAME figure gates the planner predicates and the fill doors. A planner that priced against a
   * looser budget than the door enforces would admit a resident route whose second fill then throws
   * the decline door mid-kernel; the store answers one question with one number so that cannot
   * happen. Above the budget nothing is refused that is already resident, and nothing fails: the
   * windowed lanes serve every column without retention, so the budget only ever decides whether
   * bytes are KEPT.
   * </p>
   *
   * @return the effective residency budget in bytes
   */
  public static long residencyBudgetBytes() {
    final long stat = columnFillBudgetBytes;
    if (!residencyHeadroom) {
      return stat;
    }
    long share = headroomShareBytes;
    if (share < 0L) {
      share = sampleHeadroomShare();
    }
    return Math.min(stat, share);
  }

  /**
   * RESIDENT bytes ONE column of ONE leaf decodes into, on top of the raw segment bytes it is decoded
   * from — a bit-packed long lane becomes 8 B per value plus its presence words, a boolean column two
   * presence words, and everything else nothing extra.
   *
   * <p>
   * The single place this arithmetic lives. The budget that DECLINES a fill and the cache weight that
   * ADMITS the handle are two answers to one question — what does this column cost resident — and
   * they were answered by two formulas: the weigher counted the decoded lane, the fill doors counted
   * only packed bytes. A budget that prices packed bytes while the heap holds decoded ones admits
   * roughly 8x what it believes it is admitting on a long-lane column. Both sides now call here, so
   * they cannot disagree again.
   * </p>
   *
   * @param descriptor the leaf's row-group descriptor
   * @param kind the column's kind byte
   * @return the decoded residency of that column in that leaf
   */
  public static long decodedColumnResidentBytes(final byte[] descriptor, final int col, final byte kind) {
    final int rows = RowGroupDescriptor.rowCount(descriptor);
    final long presenceBytes = ((rows + 63L) >>> 6) << 3;
    // A LAYOUT question — how many bytes does a decoded slice occupy — so it asks the layout
    // predicate. A global string column decodes to the same eight bytes per row as any other long
    // lane, and counting it as weightless would let the cache hold more than it accounted for.
    if (ProjectionIndexRowGroupPage.isLongLaneKind(kind)) {
      return ((long) rows << 3) + presenceBytes;
    }
    if (kind == ProjectionIndexRowGroupPage.COLUMN_KIND_BOOLEAN) {
      return presenceBytes << 1;
    }
    if (kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT
        || kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET) {
      // The terms {@link #sliceRetainedBytes} reports for a filled string slice: the per-row id
      // lane, the presence words, and the dictionary in its DECODED form. Pricing these at zero
      // would exempt the exact column kind the windowed route exists to serve.
      long bytes = ((long) rows << 2) + presenceBytes;
      if (kind == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET) {
        // A set column keeps a per-row counts table beside the flat element run. The run itself can
        // exceed one element per row, which no descriptor field records — one element per row is
        // the floor, so a set column is the one shape this figure can still understate.
        bytes += (long) rows << 2;
      }
      final int dictEntry =
          RowGroupDescriptor.entryIndexOf(descriptor, ProjectionIndexColumnSegmentCodec.dictColumnSegmentId(col));
      if (dictEntry >= 0) {
        bytes += (long) RowGroupDescriptor.entryByteLen(descriptor, dictEntry) * DICT_DECODED_EXPANSION;
      }
      return bytes;
    }
    return 0;
  }

  /**
   * Multiple applied to a DICT segment's stored bytes to reach what a fill retains for it: an
   * FSST-compressed dictionary is DECOMPRESSED into a fresh array on decode, and a 4 B offset per
   * entry is built beside it. Neither the compression ratio nor the entry count is recorded in the
   * descriptor, so this is a deliberate over-estimate — the safe direction for a residency cap, which
   * declines a fill early rather than admitting one it cannot hold.
   */
  private static final int DICT_DECODED_EXPANSION = 4;

  /**
   * Decoded residency of a DISTINCT-IDENTITY slice: the per-row id lane and presence words, and NOT
   * the dictionary — that mode reads the 8 B/entry hash chain instead, whose stored bytes are already
   * its retained bytes.
   */
  private static long decodedIdentityResidentBytes(final byte[] descriptor) {
    final int rows = RowGroupDescriptor.rowCount(descriptor);
    return ((long) rows << 2) + (((rows + 63L) >>> 6) << 3);
  }

  /**
   * Lazily-computed per-column projected fill bytes; 0 = not yet computed (a real sum is never 0).
   */
  private final AtomicReference<long[]> projectedFillBytes = new AtomicReference<>();

  /**
   * RESIDENT bytes a full slice fill of {@code col} costs: the BODY segment's byteLen across every
   * leaf, plus the DICT segment's where the descriptor lists one, plus what those bytes DECODE INTO
   * ({@link #decodedColumnResidentBytes}) — the same figure the cache weigher charges for the same
   * column, because a fill retains both halves for the store's lifetime.
   */
  public long projectedColumnFillBytes(final int col) {
    long[] cached = projectedFillBytes.get();
    if (cached == null) {
      cached = new long[columnKinds.length];
      projectedFillBytes.compareAndSet(null, cached);
      cached = projectedFillBytes.get();
    }
    final long known = cached[col];
    if (known != 0) {
      return known;
    }
    final int bodySegId = ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col);
    final int dictSegId = ProjectionIndexColumnSegmentCodec.dictColumnSegmentId(col);
    final byte kind = columnKinds[col];
    final long total = sumOverLeaves(directories.size(), i -> {
      final byte[] descriptor = directories.get(i).descriptor();
      long bytes = 0;
      final int bodyEntry = RowGroupDescriptor.entryIndexOf(descriptor, bodySegId);
      if (bodyEntry >= 0) {
        bytes += RowGroupDescriptor.entryByteLen(descriptor, bodyEntry);
      }
      final int dictEntry = RowGroupDescriptor.entryIndexOf(descriptor, dictSegId);
      if (dictEntry >= 0) {
        bytes += RowGroupDescriptor.entryByteLen(descriptor, dictEntry);
      }
      return bytes + decodedColumnResidentBytes(descriptor, col, kind);
    });
    // A benign same-column race writes the identical sum twice.
    cached[col] = Math.max(1, total);
    return cached[col];
  }

  /** Leaves at or above which a pricing walk over the descriptors is reduced on the common pool. */
  private static final int PARALLEL_PRICING_MIN_LEAVES = 4096;

  /**
   * {@code Σ perLeaf(i)} over {@code [0, n)}. Every pricing walk of this store is a pure function of
   * the immutable descriptors, so a large store's sum is reduced over disjoint index ranges on the
   * common pool: the total is the same in any order, and the main thread no longer walks 100k
   * descriptors alone once per column and per pricing call. Small stores keep the serial loop.
   */
  private static long sumOverLeaves(final int n, final IntToLongFunction perLeaf) {
    if (n < PARALLEL_PRICING_MIN_LEAVES) {
      long total = 0;
      for (int i = 0; i < n; i++) {
        total += perLeaf.applyAsLong(i);
      }
      return total;
    }
    return IntStream.range(0, n).parallel().mapToLong(perLeaf).sum();
  }

  /**
   * Whether {@code col}'s full slices are ALREADY filled and cached. Lets a caller that would
   * otherwise ask for the cheaper distinct-identity fill reuse what another consumer has paid for,
   * instead of fetching a second chain for the same column.
   */
  public boolean columnFilled(final int col) {
    if (col < 0 || col >= columnKinds.length || columns[col] == null) {
      return false;
    }
    // A POSITIVE residency answer is what a planner turns into a resident route, so it pins for the
    // asking query exactly like a fill does. Without this a concurrent scope's close could release
    // the column between the planner's answer and the route's first read — and the route would then
    // meet the decline door mid-kernel instead of having been sent windowed up front. Pinned first,
    // then re-read, for the same reason as in column(): the answer is positive only for a slot that
    // was still published after the pin, which no release can free any more.
    pinResident(col);
    return columns[col] != null;
  }

  /**
   * Whether the KEYS chain is ALREADY decoded and retained — {@link #columnFilled} for record keys: a
   * positive answer pins the keys for the asking query, since the caller will serve from them.
   */
  public boolean recordKeysFilled() {
    final boolean filled = recordKeySlices != null;
    if (filled) {
      pinResident(keysPinSlot());
    }
    return filled;
  }

  /**
   * A fill DECLINED because its projected bytes exceed {@link #columnFillBudgetBytes} — not
   * corruption, and deliberately never memoized as such.
   *
   * <p>
   * A distinct type because the two conditions that reach a caller's {@code IllegalStateException}
   * handler mean opposite things: a corrupt or truncated segment is a defect worth counting and
   * logging, whereas this is the store REFUSING a fill it can price, so the caller should fall back
   * to the whole-leaf windowed route the budget declined it toward — quietly, and without ticking a
   * defect counter. It stays an {@code IllegalStateException} so every existing fail-soft handler
   * keeps working unchanged; handlers that distinguish declines catch this first.
   * </p>
   */
  public static final class FillBudgetExceededException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    public FillBudgetExceededException(final String message) {
      super(message);
    }
  }

  /**
   * Bytes this store has RETAINED across every published fill — the cumulative half of the budget.
   *
   * <p>
   * {@code columnFillBudgetBytes} is a per-column figure, but published fills are kept for the
   * store's whole cache lifetime, so a handle's residency is the SUM over the columns a query mix
   * touches, not any one of them. Without this ledger a ten-column projection with eight columns each
   * just under the budget retains eight budgets' worth while the cache weigher charges one. Charging
   * every publish makes that weight an honest upper bound by construction.
   * </p>
   *
   * <p>
   * Every retained byte is counted exactly ONCE. A slice fill and an identity fill both reach
   * {@link #columnBytes}, which publishes and charges the BODY chain itself, so the outer door adds
   * only what it brings on top — see {@link #incrementalFillBytes}, which the budget CHECK and this
   * ledger's CHARGE both consume so the gate and the total cannot disagree about what a fill costs.
   * </p>
   */
  private final AtomicLong retainedFillBytes = new AtomicLong();

  /** Bytes retained by published fills so far — observability for the budget witness. */
  public long retainedFillBytes() {
    return retainedFillBytes.get();
  }

  /**
   * Per-slot pin counts: how many open {@link ProjectionResidencyScope}s have published or observed
   * this column (or the KEYS lane) resident. A COUNTER per slot, not a list per query: the release
   * only has to know whether anyone still holds a column, and a counter answers that in one read on a
   * path that must not allocate.
   */
  private final AtomicIntegerArray residencyPins;

  /**
   * Bytes each published lane charged to {@link #retainedFillBytes}; {@code 0} = not published.
   * Guarded by {@code this}, like the publish sites that write them.
   *
   * <p>
   * The charge is recorded rather than recomputed, because it is NOT a function of the column alone:
   * a slice fill that follows a raw-BODY fill of the same column charges only its decoded arrays
   * ({@link #incrementalFillBytes}). Releasing a lane must return exactly what that lane added, or
   * the ledger drifts from the heap in the one direction a budget cannot survive — downward.
   * </p>
   */
  private final long[] chargedSliceBytes;

  private final long[] chargedIdentityBytes;

  private final long[] chargedBodyBytes;

  private long chargedKeysBytes;

  /** Bytes returned to the heap by {@link #releaseUnpinnedOverBudget()} process-wide. */
  private static final LongAdder RESIDENCY_RELEASED_BYTES = new LongAdder();

  /** Lanes released process-wide (one per column-with-its-lanes, or the KEYS lane). */
  private static final LongAdder RESIDENCY_RELEASES = new LongAdder();

  /**
   * Kill switch: {@code false} makes a fit door refuse whenever the retained total plus the fill
   * exceeds the budget, retaining whatever was filled first for the store's lifetime.
   */
  public static final String RESIDENCY_EVICT_PROPERTY = "sirix.projection.residency.evict";

  /**
   * Whether a fit door may EVICT unpinned fills to admit the one being priced
   * ({@link #fitsMakingRoom}). Without it residency is first-come-first-served: once earlier queries'
   * columns filled the budget (a leg at 100M sat at 5.07 GB of a 5.37 GB budget from its 19th query
   * on) every later column was refused for the store's lifetime and re-decoded on every read, while
   * the columns holding the budget were never read again.
   */
  private static volatile boolean residencyEvict =
      Boolean.parseBoolean(System.getProperty(RESIDENCY_EVICT_PROPERTY, "true"));

  /**
   * Test seam for the eviction kill switch.
   *
   * @param value {@code false} for first-come-first-served retention (no fit door evicts)
   * @return the previous value, for restoring in a finally block
   */
  public static boolean setResidencyEvictForTesting(final boolean value) {
    final boolean previous = residencyEvict;
    residencyEvict = value;
    return previous;
  }

  /** The empty keep set of a KEYS-lane fill. */
  private static final int[] NO_COLUMNS = new int[0];

  /** Lanes evicted by a fit door process-wide, to make room for the fill it admitted. */
  private static final LongAdder RESIDENCY_EVICTIONS = new LongAdder();

  /** Bytes evicted by fit doors process-wide. */
  private static final LongAdder RESIDENCY_EVICTED_BYTES = new LongAdder();

  /** Test observability: lanes a fit door evicted to admit a fill, process-wide. */
  public static long residencyEvictionCount() {
    return RESIDENCY_EVICTIONS.sum();
  }

  /** Test observability: bytes fit doors evicted, process-wide. */
  public static long residencyEvictedBytes() {
    return RESIDENCY_EVICTED_BYTES.sum();
  }

  /**
   * Whether {@code needed} more retained bytes fit the budget beside what this store retains,
   * EVICTING unpinned fills to make room when they do not. The one rule every fit door prices against
   * ({@link #columnFillWithinBudget}, {@link #columnIdentityFillable},
   * {@link #columnsFitWithinBudget}, {@link #leafAccess}): a fill that fits the budget on its own is
   * admitted, and the fills it displaces are those no open query pins and the caller is not about to
   * read — largest first, like the scope-exit release, so the fewest columns are dropped.
   *
   * <p>
   * Retention is an optimisation (every route also reads through the windowed lanes), so evicting can
   * cost a re-fetch, never an answer. Nothing is evicted unless the evictable total actually makes
   * the fill fit: a dry pass sums what could go before a single lane is dropped, so a fill that could
   * never fit leaves the store exactly as it found it.
   * </p>
   *
   * @param needed the bytes the fill would charge (already-resident lanes excluded)
   * @param keep columns the caller is about to read — never evicted, even when unpinned
   * @param keepKeys whether the caller is about to read the resident KEYS lane
   * @return {@code true} when the fill fits, after any eviction it needed
   */
  private boolean fitsMakingRoom(final long needed, final int[] keep, final boolean keepKeys) {
    final long budget = residencyBudgetBytes();
    if (retainedFillBytes.get() + needed <= budget) {
      return true;
    }
    if (!residencyEvict || needed > budget) {
      return false;
    }
    final Reclaimed evicted = new Reclaimed();
    synchronized (this) {
      final long retained = retainedFillBytes.get();
      if (retained + needed <= budget) {
        return true;
      }
      final boolean[] kept = keptColumns(keep);
      final boolean keysEvictable = !keepKeys && residencyPins.get(keysPinSlot()) == 0;
      final long evictable = releasableColumnBytes(kept) + (keysEvictable
          ? chargedKeysBytes
          : 0L);
      if (retained - evictable + needed > budget) {
        return false; // could not fit even with everything evictable gone: touch nothing
      }
      // The dry pass admitted this fit, so running out of units is unreachable; fail closed if it is not.
      boolean more = true;
      while (more && retainedFillBytes.get() + needed > budget) {
        more = releaseLargestUnit(kept, keysEvictable, evicted);
      }
      rethrowCleanupFailure(evicted.failure);
      if (retainedFillBytes.get() + needed > budget) {
        return false;
      }
    }
    final int evictions = evicted.units;
    final long freed = evicted.bytes;
    RESIDENCY_EVICTIONS.add(evictions);
    RESIDENCY_EVICTED_BYTES.add(freed);
    if (Boolean.getBoolean(PROJ_DIAG_PROPERTY)) {
      System.err.println("[proj] residency evict: " + evictions + " lane(s), " + (freed >> 20)
          + " MB returned to admit a " + (needed >> 20) + " MB fill; retained " + (retainedFillBytes.get() >> 20)
          + " MB of a " + (budget >> 20) + " MB budget");
    }
    return true;
  }

  /** Test observability: bytes released at query-scope exits process-wide. */
  public static long residencyReleasedBytes() {
    return RESIDENCY_RELEASED_BYTES.sum();
  }

  /** Test observability: released columns (and KEYS lanes) process-wide. */
  public static long residencyReleaseCount() {
    return RESIDENCY_RELEASES.sum();
  }

  /** Pin slots: one per column plus one for the store-wide KEYS lane. */
  int pinSlotCount() {
    return columnKinds.length + 1;
  }

  /** The pin slot of the store-wide KEYS lane. */
  public int keysPinSlot() {
    return columnKinds.length;
  }

  /** Pin {@code slot} for one open scope. */
  void acquirePin(final int slot) {
    residencyPins.incrementAndGet(slot);
  }

  /** Drop the pins one closing scope holds, named by the set bits of {@code bits}. */
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The first
  // failure is rethrown with later ones attached.
  @SuppressWarnings("java:S1181")
  void dropPins(final long[] bits) {
    final int slots = pinSlotCount();
    Throwable failure = null;
    for (int word = 0; word < bits.length; word++) {
      long remaining = bits[word];
      while (remaining != 0) {
        final int bit = Long.numberOfTrailingZeros(remaining);
        remaining &= remaining - 1;
        final int slot = (word << 6) + bit;
        if (slot < slots && residencyPins.decrementAndGet(slot) == 0 && retired) {
          try {
            releaseRetiredSlot(slot);
          } catch (final Throwable cleanup) {
            failure = retainCleanupFailure(failure, cleanup);
          }
        }
      }
    }
    rethrowCleanupFailure(failure);
  }

  /**
   * Pin {@code col} resident for a cache entry that reads its slab lanes in place (no query scope
   * covers an entry's lifetime); the residency release skips pinned columns. Paired with
   * {@link #releaseColumn}.
   */
  public void retainColumn(final int col) {
    residencyPins.incrementAndGet(col);
  }

  /** Drop a {@link #retainColumn} pin; on a retired store the last pin releases the column. */
  public void releaseColumn(final int col) {
    final int remaining = residencyPins.decrementAndGet(col);
    if (remaining < 0) {
      throw new IllegalStateException("column " + col + " released more often than retained");
    }
    if (remaining == 0 && retired) {
      releaseRetiredSlot(col);
    }
  }

  /**
   * The handle over this store left the catalog: release every column and the KEYS lane that no query
   * pins, now; a pinned one is released by its last unpin. A retired store still serves (a query that
   * looked its handle up before the eviction keeps using it, under its own pins), and what it fills
   * afterwards leaves the same way, or through the {@link ColumnSlabs} backstop once the store is
   * unreachable. Idempotent.
   */
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The first
  // failure is rethrown with later ones attached.
  @SuppressWarnings("java:S1181")
  public void retire() {
    long freed = 0L;
    synchronized (this) {
      if (retired) {
        return;
      }
      retired = true;
      Throwable failure = null;
      for (int col = 0; col < columnKinds.length; col++) {
        try {
          freed += releaseColumnLanes(col);
        } catch (final Throwable cleanup) {
          failure = retainCleanupFailure(failure, cleanup);
        }
      }
      if (recordKeySlices != null && residencyPins.get(keysPinSlot()) == 0) {
        recordKeySlices = null;
        freed += chargedKeysBytes;
        retainedFillBytes.addAndGet(-chargedKeysBytes);
        chargedKeysBytes = 0L;
      }
      rethrowCleanupFailure(failure);
    }
    if (freed > 0L) {
      RESIDENCY_RELEASED_BYTES.add(freed);
    }
  }

  /** Whether {@link #retire()} ran. */
  public boolean retired() {
    return retired;
  }

  /** A pin of {@code slot} dropped to zero on a retired store: release what it held. */
  private void releaseRetiredSlot(final int slot) {
    long freed = 0L;
    synchronized (this) {
      if (slot == keysPinSlot()) {
        if (recordKeySlices != null && residencyPins.get(slot) == 0) {
          recordKeySlices = null;
          freed = chargedKeysBytes;
          retainedFillBytes.addAndGet(-chargedKeysBytes);
          chargedKeysBytes = 0L;
        }
      } else {
        freed = releaseColumnLanes(slot);
      }
    }
    if (freed > 0L) {
      RESIDENCY_RELEASED_BYTES.add(freed);
    }
  }

  /** Test observability: scopes currently pinning {@code slot}. */
  public int residencyPins(final int slot) {
    return slot >= 0 && slot < residencyPins.length()
        ? residencyPins.get(slot)
        : 0;
  }

  /**
   * Pin the column (or KEYS) slot in every open query scope — see {@link ProjectionResidencyScope}.
   */
  private void pinResident(final int slot) {
    ProjectionResidencyScope.pin(this, slot);
  }

  /**
   * Release published fills that no open query pins, largest first, until this store's retained total
   * is back within {@link #residencyBudgetBytes()}. Called at a query-scope exit — never on a timer,
   * never from a cache listener, never while a query that observed a column resident is still open.
   *
   * <p>
   * Retention is an OPTIMISATION: every route that reads a resident column also reads it through the
   * windowed lanes ({@link #leafAccess}, {@link WindowedLeafAccess}), which retain nothing. So
   * releasing can cost a re-fetch, never an answer — and keeping instead is what made a leg's later
   * queries plan their group tables against a heap the earlier queries' fills had already taken.
   * </p>
   *
   * <p>
   * A column's lanes are released TOGETHER (slices, distinct-identity slices, raw BODY bytes). They
   * are one column's residency, priced incrementally against each other, and releasing the raw bytes
   * out from under the decoded slices they were decoded from would leave the ledger describing a
   * combination that never existed. The store-wide KEYS lane is its own unit. Fingerprint chains are
   * deliberately NOT released: they are what lets a predicate prune leaves before a single BODY byte
   * is fetched, so dropping them to save their own bytes would cost the pruning that keeps the fills
   * small — the same economics that made them charged-but-never-refused.
   * </p>
   */
  void releaseUnpinnedOverBudget() {
    if (!residencyHeadroom) {
      return; // kill switch: retain for the store's lifetime, exactly as before R1
    }
    final long budget = residencyBudgetBytes();
    if (retainedFillBytes.get() <= budget) {
      return;
    }
    final Reclaimed released = new Reclaimed();
    synchronized (this) {
      final int keysSlot = keysPinSlot();
      // A column whose release found a reader (see releaseColumnLanes) stays and is not asked again.
      final boolean[] kept = new boolean[columnKinds.length];
      boolean more = true;
      while (more && retainedFillBytes.get() > budget) {
        more = releaseLargestUnit(kept, residencyPins.get(keysSlot) == 0, released);
      }
    }
    rethrowCleanupFailure(released.failure);
    if (released.bytes > 0L) {
      noteResidencyRelease(released.bytes, released.units, budget);
    }
  }

  /** The running totals of one eviction or release round. */
  private static final class Reclaimed {
    private long bytes;
    private int units;
    private @Nullable Throwable failure;
  }

  /**
   * Release the largest unit that may go, under the monitor: the resident KEYS lane when
   * {@code keysReleasable} and it is larger than every releasable column, else the largest column
   * that is neither kept nor pinned. Largest first is not an LRU (no recency is consulted, and none
   * is recorded), simply the choice that reaches a budget in the fewest drops and therefore
   * re-fetches the fewest columns if they are wanted again. A column whose release fails or finds a
   * reader is marked in {@code kept} and not asked again.
   *
   * @return {@code false} when nothing releasable is left, {@code true} while another call may free
   *         more
   */
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The first
  // failure is rethrown with later ones attached.
  @SuppressWarnings("java:S1181")
  private boolean releaseLargestUnit(final boolean[] kept, final boolean keysReleasable, final Reclaimed totals) {
    assert Thread.holdsLock(this);
    final int bestColumn = largestReleasableColumn(kept);
    final long largestColumnBytes = bestColumn < 0
        ? 0L
        : chargedColumnBytes(bestColumn);
    if (keysReleasable && chargedKeysBytes > largestColumnBytes) {
      final long keysBytes = chargedKeysBytes;
      recordKeySlices = null;
      chargedKeysBytes = 0L;
      retainedFillBytes.addAndGet(-keysBytes);
      totals.bytes += keysBytes;
      totals.units++;
      return true;
    }
    if (bestColumn < 0) {
      return false; // everything left is pinned or already released
    }
    final long released;
    try {
      released = releaseColumnLanes(bestColumn);
    } catch (final Throwable cleanup) {
      totals.failure = retainCleanupFailure(totals.failure, cleanup);
      kept[bestColumn] = true;
      return true;
    }
    if (released == 0L) {
      kept[bestColumn] = true; // a reader pinned it meanwhile: it stays, and is not asked again
      return true;
    }
    totals.bytes += released;
    totals.units++;
    return true;
  }

  /** The columns of {@code keep} as marks: what a caller is about to read is never evicted. */
  private boolean[] keptColumns(final int[] keep) {
    final boolean[] kept = new boolean[columnKinds.length];
    for (final int col : keep) {
      if (col >= 0 && col < kept.length) {
        kept[col] = true;
      }
    }
    return kept;
  }

  /** What the ledger holds for every column that is neither kept nor pinned. */
  private long releasableColumnBytes(final boolean[] kept) {
    assert Thread.holdsLock(this);
    long bytes = 0L;
    for (int col = 0; col < columnKinds.length; col++) {
      if (!kept[col] && residencyPins.get(col) == 0) {
        bytes += chargedColumnBytes(col);
      }
    }
    return bytes;
  }

  /**
   * What the ledger holds for the lanes of {@code col}: slices, identity slices and raw BODY bytes.
   */
  private long chargedColumnBytes(final int col) {
    return chargedSliceBytes[col] + chargedIdentityBytes[col] + chargedBodyBytes[col];
  }

  /**
   * The unpinned column holding the most charged bytes among those not in {@code kept}, or {@code -1}
   * when none of them holds any; the caller holds the monitor.
   */
  private int largestReleasableColumn(final boolean[] kept) {
    assert Thread.holdsLock(this);
    int bestColumn = -1;
    long bestBytes = 0L;
    for (int col = 0; col < columnKinds.length; col++) {
      if (kept[col] || residencyPins.get(col) != 0) {
        continue;
      }
      final long bytes = chargedColumnBytes(col);
      if (bytes > bestBytes) {
        bestBytes = bytes;
        bestColumn = col;
      }
    }
    return bestColumn;
  }

  /** Count a residency release and, under {@code sirix.projDiag}, say what it returned. */
  // Sonar S106: an opt-in diagnostic line, written to standard error like every other one here. The
  // measuring rigs read them there.
  @SuppressWarnings("java:S106")
  private void noteResidencyRelease(final long freed, final int releases, final long budget) {
    RESIDENCY_RELEASED_BYTES.add(freed);
    RESIDENCY_RELEASES.add(releases);
    if (Boolean.getBoolean(PROJ_DIAG_PROPERTY)) {
      System.err.println("[proj] residency release: " + releases + " column(s), " + (freed >> 20)
          + " MB returned, retained " + (retainedFillBytes.get() >> 20) + " MB of a " + (budget >> 20) + " MB budget");
    }
  }

  /**
   * Drop every published lane of {@code col} unless a query holds it; the caller holds the monitor
   * and receives the released bytes from the ledger. The slot is unpublished BEFORE the pins are
   * checked a second time: a reader pins and then re-reads the slot ({@link #column},
   * {@link #columnFilled}), so a pin seen after the unpublish may belong to a reader that holds these
   * slices, and the column is republished instead of freed. An off-heap lane is unmapped only when no
   * reader can have it; the heap arrays would merely have stayed reachable, the slab would not.
   *
   * @return the bytes returned to the ledger, {@code 0} when the column stays resident
   */
  private long releaseColumnLanes(final int col) {
    assert Thread.holdsLock(this);
    if (residencyPins.get(col) != 0) {
      return 0L;
    }
    final ColumnSlice[] slices = columns[col];
    final ColumnSlice[] identity = identityColumns[col];
    final byte[][] bodies = columnBytes[col];
    final long bytes = chargedSliceBytes[col] + chargedIdentityBytes[col] + chargedBodyBytes[col];
    if (slices == null && identity == null && bodies == null) {
      return 0L;
    }
    publishColumn(col, null, null, null);
    if (residencyPins.get(col) != 0) {
      publishColumn(col, slices, identity, bodies); // a reader pinned between the checks: it may hold these
      return 0L;
    }
    chargedSliceBytes[col] = 0L;
    chargedIdentityBytes[col] = 0L;
    chargedBodyBytes[col] = 0L;
    retainedFillBytes.addAndGet(-bytes);
    releaseLaneSlab(columnSlabs.take(col));
    return bytes;
  }

  /** Publish (or unpublish, with nulls) the three retained representations of {@code col} at once. */
  // Identity decides whether the published array can be reused without cloning it.
  @SuppressWarnings("ReferenceEquality")
  private void publishColumn(final int col, final ColumnSlice @Nullable [] slices,
      final ColumnSlice @Nullable [] identity, final byte[] @Nullable [] bodies) {
    assert Thread.holdsLock(this);
    final ColumnSlice[][] nextColumns = columns[col] == slices
        ? columns
        : columns.clone();
    final ColumnSlice[][] nextIdentity = identityColumns[col] == identity
        ? identityColumns
        : identityColumns.clone();
    final byte[][][] nextBodies = columnBytes[col] == bodies
        ? columnBytes
        : columnBytes.clone();
    nextColumns[col] = slices;
    nextIdentity[col] = identity;
    nextBodies[col] = bodies;
    columns = nextColumns;
    identityColumns = nextIdentity;
    columnBytes = nextBodies;
  }

  /** Whether {@code col}'s raw BODY chain is already published — and therefore already charged. */
  private boolean columnBytesFilled(final int col) {
    final byte[][][] slots = columnBytes;
    return col >= 0 && col < slots.length && slots[col] != null;
  }

  /**
   * What a fill of {@code col} priced at {@code projected} would ADD to this store's residency: the
   * gross projection minus the bytes already retained AND already charged for that same column.
   *
   * <p>
   * The one place that subtraction lives, because the budget CHECK and the ledger CHARGE have to
   * agree about it. A slice fill and an identity fill both reach {@link #columnBytes}, which
   * publishes and charges the BODY chain on its own account — so once a fused fold scan has filled
   * those raw bytes, a later slice fill of the same column adds only its decoded arrays. Pricing the
   * check at the gross figure while charging the increment made the gate refuse fills whose true
   * residency fit the budget, steering servable queries onto the slower whole-leaf route for bytes
   * that were already counted.
   * </p>
   *
   * <p>
   * Only for the doors that REUSE the published BODY arrays. A masked fill re-fetches the surviving
   * leaves into fresh arrays and a record-key fill has no column, so both are priced gross.
   * </p>
   *
   * <p>
   * Evaluated TWICE per fill, deliberately: once before the fetch to gate it, once at publish to
   * charge it. What is already retained legitimately changes in between — the fill itself runs the
   * inner raw-BODY door — so a single value captured up front would charge for bytes the inner door
   * had just accounted for.
   * </p>
   *
   * @param col the column, or negative for a store-wide fill
   * @param projected the fill's gross projection
   * @return the bytes the fill would add
   */
  private long incrementalFillBytes(final int col, final long projected) {
    final long alreadyRetained = columnBytesFilled(col)
        ? projectedColumnBodyFillBytes(col)
        : 0;
    return Math.max(0, projected - alreadyRetained);
  }

  /**
   * Refuse a fill whose bytes would not fit beside what this store already retains, after
   * {@link #fitsMakingRoom} has evicted what it may to admit it.
   *
   * @param col the column
   * @param projected the fill's projected bytes
   * @param mode names the fill mode in the decline message
   * @throws FillBudgetExceededException when the cumulative cap would be exceeded
   */
  private void checkFillBudget(final int col, final long projected, final String mode) {
    if (fitsMakingRoom(projected, col < 0
        ? NO_COLUMNS
        : new int[] {col}, col < 0)) {
      return;
    }
    final long retained = retainedFillBytes.get();
    final long budget = residencyBudgetBytes();
    throw new FillBudgetExceededException((col < 0
        ? "The store's "
        : "Column " + col + " ") + mode + " adds " + projected + " B beside " + retained
        + " B already retained, over the " + budget + " B residency budget (min of " + columnFillBudgetBytes
        + " B sirix.projection.eagerMaterializeBytes and the " + (residencyHeadroom
            ? headroomShareBytes + " B heap headroom share"
            : "static budget: " + RESIDENCY_HEADROOM_PROPERTY + "=false")
        + ") — declining the fill; the caller falls back to the whole-leaf windowed route");
  }

  /** Whether {@code col}'s DISTINCT-IDENTITY slices are already filled and cached. */
  public boolean columnIdentityFilled(final int col) {
    final ColumnSlice[][] slots = identityColumns;
    final boolean filled = col >= 0 && col < slots.length && slots[col] != null;
    if (filled) {
      pinResident(col); // see columnFilled: a positive residency answer pins for the asking query
    }
    return filled;
  }

  /** Lazily-computed per-column projected DISTINCT-IDENTITY fill bytes; 0 = not yet computed. */
  private final AtomicReference<long[]> projectedIdentityFillBytes = new AtomicReference<>();

  /**
   * RAW bytes a {@link #columnDistinctIdentity} fill of {@code col} would fetch, which is a different
   * — and on a fat dictionary a far smaller — figure than {@link #projectedColumnFillBytes}: the BODY
   * chain plus the ~8 B/entry {@link ProjectionIndexColumnSegmentCodec#SEG_KIND_DICT_HASHES} chain,
   * and the DICTIONARY only for the leaves that carry no hash segment (exactly the fallback keep-mask
   * {@code fillIdentityColumn} builds).
   *
   * <p>
   * Falls back to {@link #projectedColumnFillBytes} for a non-STRING_DICT column and for the case
   * {@code fillIdentityColumn} declines outright — NO row-bearing leaf carries hashes — because that
   * is when the identity request becomes a full fill.
   * </p>
   *
   * @param col the column
   * @return the projected identity fill bytes
   */
  public long projectedColumnIdentityFillBytes(final int col) {
    if (col < 0 || col >= columnKinds.length
        || columnKinds[col] != ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT) {
      return projectedColumnFillBytes(col);
    }
    long[] cached = projectedIdentityFillBytes.get();
    if (cached == null) {
      cached = new long[columnKinds.length];
      projectedIdentityFillBytes.compareAndSet(null, cached);
      cached = projectedIdentityFillBytes.get();
    }
    final long known = cached[col];
    if (known != 0) {
      return known;
    }
    final int bodySegId = ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col);
    final int dictSegId = ProjectionIndexColumnSegmentCodec.dictColumnSegmentId(col);
    final int hashSegId = ProjectionIndexColumnSegmentCodec.dictHashColumnSegmentId(col);
    long total = 0;
    int rowLeaves = 0;
    int fallbackLeaves = 0;
    final int n = directories.size();
    for (int i = 0; i < n; i++) {
      final byte[] descriptor = directories.get(i).descriptor();
      final int bodyEntry = RowGroupDescriptor.entryIndexOf(descriptor, bodySegId);
      if (bodyEntry >= 0) {
        total += RowGroupDescriptor.entryByteLen(descriptor, bodyEntry);
      }
      if (RowGroupDescriptor.rowCount(descriptor) == 0) {
        continue;
      }
      rowLeaves++;
      final int hashEntry = RowGroupDescriptor.entryIndexOf(descriptor, hashSegId);
      if (hashEntry >= 0) {
        total += RowGroupDescriptor.entryByteLen(descriptor, hashEntry);
        continue;
      }
      fallbackLeaves++;
      final int dictEntry = RowGroupDescriptor.entryIndexOf(descriptor, dictSegId);
      if (dictEntry >= 0) {
        total += RowGroupDescriptor.entryByteLen(descriptor, dictEntry);
      }
    }
    for (int i = 0; i < n; i++) {
      total += decodedIdentityResidentBytes(directories.get(i).descriptor());
    }
    if (rowLeaves > 0 && fallbackLeaves == rowLeaves) {
      return projectedColumnFillBytes(col);
    }
    cached[col] = Math.max(1, total);
    return cached[col];
  }

  /**
   * Whether the WHOLE-COLUMN fills of every not-yet-resident column in {@code columns} fit the budget
   * TOGETHER — the route-level twin of {@link #columnFillWithinBudget}, which prices ONE column
   * against the remainder. Two columns that each fit the remainder need not fit together: the first
   * fill would succeed and retain its bytes, the second would throw the budget door mid-route (a
   * whole-leaf re-entry, or a decline). {@code identityColumn} ({@code -1} for none) is priced in
   * DISTINCT-IDENTITY mode, as {@link #columnIdentityFillable} prices it; a column already resident
   * in either mode costs nothing; a repeated column counts once.
   *
   * @param columns the columns a route would fill resident (predicates, keys, aggregates, conditions)
   * @param identityColumn the {@code COUNT(DISTINCT)} operand filled in identity mode, or {@code -1}
   * @return {@code true} when the combined fill fits beside what the store already retains
   */
  public boolean columnsFitWithinBudget(final int[] columns, final int identityColumn) {
    return columnsFitWithinBudget(columns, identityColumn, 0L);
  }

  public boolean columnsFitWithinBudget(final int[] columns, final int identityColumn, final long additionalBytes) {
    if (additionalBytes < 0L) {
      throw new IllegalArgumentException("additionalBytes must be non-negative");
    }
    long needed = additionalBytes;
    final boolean[] counted = new boolean[columnKinds.length];
    final StringBuilder diag = Boolean.getBoolean(PROJ_DIAG_PROPERTY)
        ? new StringBuilder()
        : null;
    boolean keysPriced = false;
    int storedColumns = 0;
    for (final int col : columns) {
      if (col == KEYS_COLUMN) {
        // The row source's virtual column is the KEYS chain, priced once unless already retained.
        if (!keysPriced && recordKeySlices == null) {
          needed += projectedRecordKeysFillBytes();
        }
        keysPriced = true;
        continue;
      }
      storedColumns++;
      if (col < 0 || col >= columnKinds.length) {
        return false;
      }
      if (counted[col] || columnFilled(col)) {
        continue;
      }
      counted[col] = true;
      final long priced = incrementalRouteFillBytes(col, identityColumn);
      needed += priced;
      if (diag != null) {
        diag.append(" col=")
            .append(col)
            .append(":kind=")
            .append(columnKinds[col])
            .append(":")
            .append(priced >> 20)
            .append("MB");
      }
    }
    final int[] stored = storedColumns(columns, storedColumns);
    final boolean fits = fitsMakingRoom(needed, stored, keysPriced);
    if (diag != null && !fits) {
      System.err.println("[store] combined fit REFUSED: needed=" + (needed >> 20) + "MB retained="
          + (retainedFillBytes.get() >> 20) + "MB budget=" + (residencyBudgetBytes() >> 20) + "MB" + diag);
    }
    return fits;
  }

  /**
   * Whether the sliced route is VIABLE for {@code col} when it will be filled in DISTINCT-IDENTITY
   * mode — the {@code COUNT(DISTINCT)} operand's mode. Asking {@link #columnFillable} instead rejects
   * a fat dictionary column on a projection the identity fill never fetches.
   *
   * @param col the column
   * @return {@code true} when the identity fill can actually serve this column
   */
  public boolean columnIdentityFillable(final int col) {
    return columnSliceable(col) && (columnFilled(col) || columnIdentityFilled(col)
        || fitsMakingRoom(incrementalFillBytes(col, projectedColumnIdentityFillBytes(col)), new int[] {col}, false));
  }

  /**
   * A STRING_DICT column's slices in DISTINCT-IDENTITY mode: per-row dict ids beside the
   * {@link ProjectionIndexColumnSegmentCodec#SEG_KIND_DICT_HASHES} segment's precomputed content
   * hashes, with NO dictionary bytes fetched and no FSST decode.
   *
   * <p>
   * For a {@code COUNT(DISTINCT s)} fold that is the whole dictionary: dict ids are leaf-local, so
   * the set member has to be the entry's 64-bit content hash, and nothing else about the string is
   * ever read. On a high-cardinality column the dictionary chain is the dominant cold cost of such a
   * query — the hashes are ~8 B/entry against a dictionary entry's tens of bytes, and cost no decode.
   *
   * <p>
   * FAIL-SOFT per leaf: a leaf whose descriptor lists no hash segment (written before the kind
   * existed) falls back to the full BODY+DICT decode for that leaf alone, and the kernels hash its
   * entries on the fly exactly as before — the identity is the same function over the same bytes, so
   * a mixed column is as correct as a uniform one.
   *
   * <p>
   * The result is NOT published to the full-slice cache: these slices deliberately lack the
   * dictionary every other consumer needs. They get their own cache slot instead.
   *
   * @throws IllegalStateException on missing/corrupt segments, or a column that is not STRING_DICT
   */
  public ColumnSlice[] columnDistinctIdentity(final int col, final ColumnSegmentFetcher fetcher) {
    if (col < 0 || col >= columnKinds.length
        || columnKinds[col] != ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT) {
      throw new IllegalStateException("Column " + col + " is not STRING_DICT (kind="
          + (col >= 0 && col < columnKinds.length
              ? columnKinds[col]
              : -1)
          + ")");
    }
    // Another consumer already paid for the dictionary: its slices answer identity too (the kernels
    // hash on the fly), and reusing them beats fetching a second chain.
    final ColumnSlice[][] full = columns;
    if (full[col] != null) {
      pinResident(col);
      return full[col];
    }
    final ColumnSlice[][] slots = identityColumns;
    ColumnSlice[] slices = slots[col];
    if (slices != null) {
      pinResident(col);
      return slices;
    }
    if (corruptColumns[col] != 0) {
      throw new IllegalStateException("Column " + col + " has a known-corrupt BODY segment");
    }
    final long projectedIdentity = projectedColumnIdentityFillBytes(col);
    checkFillBudget(col, incrementalFillBytes(col, projectedIdentity), "distinct-identity fill");
    slices = fillIdentityColumn(col, fetcher);
    if (slices == null) {
      return column(col, fetcher); // no leaf carries hashes — the whole column falls back
    }
    pinResident(col);
    synchronized (this) {
      final ColumnSlice[] existing = identityColumns[col];
      if (existing != null) {
        return existing;
      }
      final ColumnSlice[][] next = identityColumns.clone();
      next[col] = slices;
      identityColumns = next;
      final long charged = incrementalFillBytes(col, projectedIdentity);
      chargedIdentityBytes[col] = charged;
      retainedFillBytes.addAndGet(charged);
    }
    return slices;
  }

  /**
   * @return the identity slices, or {@code null} when NO leaf carries a hash segment (the caller
   *         falls back to the full fill wholesale rather than decoding dictionaries twice)
   */
  // Sonar S1181: a worker's failure, an Error included, is handed to the calling thread, which
  // rethrows it.
  // Sonar S3776: runs for every page and is kept as one compiled unit. Splitting it changes what the
  // compiler inlines on that path.
  @SuppressWarnings({"java:S1181", "java:S3776"})
  private ColumnSlice @Nullable [] fillIdentityColumn(final int col, final ColumnSegmentFetcher fetcher) {
    final boolean diag = Boolean.getBoolean(PROJ_DIAG_PROPERTY);
    final long startNanos = diag
        ? System.nanoTime()
        : 0L;
    final int n = directories.size();
    // Which leaves lack the segment — decided from the DESCRIPTORS, which this store already holds,
    // so an OLD projection is recognised before a single page is read (and never confused with a
    // fetch hole). Ordered ahead of any I/O for exactly that reason.
    long[] fallbackWords = null;
    int fallbackLeaves = 0;
    int rowLeaves = 0;
    final int hashSegId = ProjectionIndexColumnSegmentCodec.dictHashColumnSegmentId(col);
    for (int i = 0; i < n; i++) {
      final byte[] descriptor = directories.get(i).descriptor();
      if (RowGroupDescriptor.rowCount(descriptor) == 0) {
        continue; // a rowless leaf writes neither dictionary nor hashes
      }
      rowLeaves++;
      if (RowGroupDescriptor.entryIndexOf(descriptor, hashSegId) < 0) {
        if (fallbackWords == null) {
          fallbackWords = new long[(n + 63) >>> 6];
        }
        fallbackWords[i >>> 6] |= 1L << (i & 63);
        fallbackLeaves++;
      }
    }
    if (fallbackLeaves == rowLeaves && rowLeaves > 0) {
      if (diag) {
        System.err.println("[proj] identity fill col=" + col + " DECLINED: no leaf of " + rowLeaves
            + " carries a DICT_HASHES segment");
      }
      return null; // no leaf carries hashes — one full fill beats a per-leaf fallback everywhere
    }
    final byte[][] bodySegments = columnBytes(col, fetcher);
    final long tBody = diag
        ? System.nanoTime()
        : 0L;
    final byte[][] hashSegments =
        fetchSegmentChain(col, hashSegId, ProjectionIndexColumnSegmentCodec.SEG_KIND_DICT_HASHES, true, fetcher);
    // Only the leaves that lack hashes pay for a dictionary — the keep-mask is exactly what stops
    // this from degenerating into the full fill it exists to avoid.
    final byte[][] dictSegments = fallbackWords != null
        ? fetchSegmentChain(col, ProjectionIndexColumnSegmentCodec.dictColumnSegmentId(col),
            ProjectionIndexColumnSegmentCodec.SEG_KIND_DICT, true, fetcher, fallbackWords)
        : null;
    final long tHash = diag
        ? System.nanoTime()
        : 0L;
    final long[] fallback = fallbackWords;
    final ColumnSlice[] slices = new ColumnSlice[n];
    try {
      if (n >= PARALLEL_DECODE_MIN) {
        final AtomicReference<Throwable> failed = new AtomicReference<>();
        IntStream.range(0, n).parallel().forEach(i -> {
          if (failed.get() != null) {
            return;
          }
          try {
            slices[i] = decodeOneIdentitySlice(i, col, bodySegments, hashSegments, dictSegments, fallback);
          } catch (final RuntimeException | Error failure) {
            failed.compareAndSet(null, failure);
          }
        });
        rethrowParallelFailure(failed.get());
      } else {
        for (int i = 0; i < n; i++) {
          slices[i] = decodeOneIdentitySlice(i, col, bodySegments, hashSegments, dictSegments, fallback);
        }
      }
    } catch (final ProjectionStoreInconsistentException inconsistent) {
      // Leaves that disagree about a column's encoding are a WRITER fault, not undecodable bytes.
      // Decline the store, but do NOT record this column as corrupt: that memo is store-wide and
      // lives for the process, so one mis-dispatch would permanently disable every fast path on a
      // column whose bytes were never in question (task #50).
      throw inconsistent;
    } catch (final IllegalStateException corrupt) {
      corruptColumns[col] = 1;
      throw corrupt;
    }
    if (diag) {
      final long tDone = System.nanoTime();
      System.err.printf(
          "[proj] identity fill col=%d leaves=%d hashed=%d fallback=%d in %.1f ms | body=%.1f ms "
              + "hash+dict=%.1f ms decode=%.1f ms | t=%.1f..%.1f%n",
          col, n, rowLeaves - fallbackLeaves, fallbackLeaves, (tDone - startNanos) / 1e6, (tBody - startNanos) / 1e6,
          (tHash - tBody) / 1e6, (tDone - tHash) / 1e6, startNanos / 1e6, tDone / 1e6);
    }
    return slices;
  }

  private ColumnSlice decodeOneIdentitySlice(final int i, final int col, final byte[][] bodySegments,
      final byte[] @Nullable [] hashSegments, final byte[] @Nullable [] dictSegments,
      final long @Nullable [] fallbackWords) {
    final byte[] descriptor = directories.get(i).descriptor();
    if (fallbackWords != null && (fallbackWords[i >>> 6] & 1L << (i & 63)) != 0) {
      return ProjectionIndexColumnSegmentCodec.decodeStringSlice(descriptor, bodySegments[i], dictSegments[i], col);
    }
    final long[] hashes = hashSegments == null
        ? null
        : ProjectionIndexColumnSegmentCodec.decodeDictHashes(descriptor, hashSegments[i], col);
    return hashes == null
        // A rowless leaf writes neither dictionary nor hashes; the body decode yields the empty slice
        // every evaluator skips, and passing an empty hash array keeps that path allocation-free.
        ? ProjectionIndexColumnSegmentCodec.decodeStringIdentitySlice(descriptor, bodySegments[i], NO_HASHES, col)
        : ProjectionIndexColumnSegmentCodec.decodeStringIdentitySlice(descriptor, bodySegments[i], hashes, col);
  }

  private static final long[] NO_HASHES = new long[0];

  /** Number of row-group leaves this store spans. */
  public int leafCount() {
    return directories.size();
  }

  /** Leaf {@code i}'s zone-map descriptor — the pruning evidence a caller consults pre-fetch. */
  public byte[] leafDescriptor(final int i) {
    return directories.get(i).descriptor();
  }

  long physicalSlot(final int leaf) {
    return directories.get(leaf).rowGroupId();
  }

  ProjectionRecordKeySet.Masks recordKeyMasks(final long[] sortedKeys, final ColumnSegmentFetcher fetcher) {
    if (sortedKeys.length == 0) {
      return ProjectionRecordKeySet.map(sortedKeys, new long[0][]);
    }
    long rows = 0;
    for (int leaf = 0; leaf < leafCount(); leaf++) {
      rows += rowCount(leaf);
    }
    return sortedKeys.length * 4L >= rows
        ? ProjectionRecordKeySet.map(sortedKeys, recordKeys(fetcher), this::physicalSlot)
        : fetcher.recordKeyMasks(indexNumber, sortedKeys);
  }

  /**
   * Per-leaf {@link ProjectionIndexColumnSegmentCodec#SEG_KIND_STRING_BLOOM} payloads for a string
   * column, or {@code null} when the column is not a string kind. Individual entries are {@code null}
   * for leaves without a fingerprint (rowless, or written before the segment kind existed) — the
   * caller keeps those leaves, so an old index simply never prunes.
   */
  private byte @Nullable [] @Nullable [] stringBloomSegments(final int col, final ColumnSegmentFetcher fetcher) {
    if (!columnSliceable(col) || (columnKinds[col] != ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT
        && columnKinds[col] != ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET)) {
      return null;
    }
    // Cached like the column fills: the fingerprints are literal-INDEPENDENT, and the morsel
    // chain resolves predicate columns once per worker range — without this cache every range
    // re-fetched the whole ~N-leaf fingerprint chain, which cost more than the pruning saved
    // (measured: S6 381 → ~950 ms). Same double-checked volatile publish as {@link #column}.
    final byte[][][] cached = bloomBytes;
    byte[][] chain = cached[col];
    if (chain != null) {
      return chain;
    }
    // CHARGED but never REFUSED. The fingerprints are what let a predicate prune leaves before any
    // BODY/DICT byte is fetched, so refusing them to protect the budget would forfeit the pruning
    // that keeps fills under it — the economics invert. Charging them still keeps the ledger an
    // honest account of residency, and the pressure lands where it belongs: on the next column fill.
    final long projectedBloom = projectedSegmentChainBytes(ProjectionIndexColumnSegmentCodec.bloomColumnSegmentId(col));
    chain = fetchSegmentChain(col, ProjectionIndexColumnSegmentCodec.bloomColumnSegmentId(col),
        ProjectionIndexColumnSegmentCodec.SEG_KIND_STRING_BLOOM, true, fetcher, null);
    synchronized (this) {
      final byte[][] existing = bloomBytes[col];
      if (existing != null) {
        return existing;
      }
      final byte[][][] next = bloomBytes.clone();
      next[col] = chain;
      bloomBytes = next;
      retainedFillBytes.addAndGet(projectedBloom);
    }
    return chain;
  }

  /** Canonical pruned slice: {@code rowCount == 0} short-circuits every evaluator. */
  private static final long[] NO_WORDS = new long[0];
  private static final ColumnSlice PRUNED_SLICE =
      new ColumnSlice(0, (byte) 0, Long.MAX_VALUE, Long.MIN_VALUE, NO_WORDS, null, null, null, null, null);

  /** The shared rowless sentinel every evaluator skips, for query-local derived columns. */
  static ColumnSlice prunedSlice() {
    return PRUNED_SLICE;
  }

  /**
   * Presence words of the virtual KEYS column: every row carries a key, so one shared all-ones array
   * (sized for the largest leaf) serves every record-key slice. Read-only by contract.
   */
  private static final long[] ALL_PRESENT_WORDS = allPresentWords();

  private static long[] allPresentWords() {
    final long[] words = new long[(ProjectionIndexRowGroupPage.MAX_ROWS + 63) >>> 6];
    Arrays.fill(words, -1L);
    return words;
  }

  /**
   * The virtual slice of the KEYS column on one leaf: the leaf's record keys in the long lane, every
   * row present, and the EXACT key range as the zone so {@code zoneSkip} prunes a leaf no key of the
   * set can be in. A rowless leaf is the pruned sentinel.
   */
  static ColumnSlice recordKeySlice(final long[] leafKeys) {
    if (leafKeys.length == 0) {
      return PRUNED_SLICE;
    }
    long min = Long.MAX_VALUE;
    long max = Long.MIN_VALUE;
    for (final long key : leafKeys) {
      if (key < min) {
        min = key;
      }
      if (key > max) {
        max = key;
      }
    }
    return new ColumnSlice(leafKeys.length, (byte) 0, min, max, ALL_PRESENT_WORDS, leafKeys, null, null, null, null);
  }

  /**
   * The predicate view of the virtual KEYS column: one record-key slice per kept leaf (the pruned
   * sentinel for a leaf {@code keepWords} dropped, or for every leaf when {@code keepWords} is
   * {@code null} and the leaf is rowless). Reads KEYS only for kept leaves unless the full chain is
   * already retained; the per-leaf slice objects are query-local and never cached.
   */
  public ColumnSlice[] recordKeyPredicateView(final ColumnSegmentFetcher fetcher, final long @Nullable [] keepWords) {
    final long[][] keys = recordKeysMasked(fetcher, keepWords);
    final ColumnSlice[] view = new ColumnSlice[keys.length];
    for (int leaf = 0; leaf < keys.length; leaf++) {
      final int word = leaf >>> 6;
      final boolean kept =
          keepWords == null || (word < keepWords.length && (keepWords[word] & 1L << (leaf & 63)) != 0L);
      view[leaf] = kept
          ? recordKeySlice(keys[leaf])
          : PRUNED_SLICE;
    }
    return view;
  }

  /**
   * Like {@link #column(int, ColumnSegmentFetcher)} but fetching and decoding ONLY the leaves set in
   * {@code keepWords} (a bitset over leaf indices); dropped leaves yield a shared
   * {@code rowCount == 0} slice that every evaluator already skips. The result is predicate-specific,
   * so it is NOT published to the column cache.
   */
  /**
   * The keep-masked slices of {@code col} WITHOUT a second fetch or a second budget charge when the
   * column is already resident: the retained slices behind a mask (dropped leaves yield the shared
   * {@code rowCount == 0} sentinel, exactly what {@link #columnMasked} decodes to). A column that is
   * not resident takes the masked fill. The residency decisions price a resident column's fill at
   * zero, so re-fetching it masked — and pricing the masked bytes against a budget the column's own
   * body already fills — declined q19 at 100M/8 GB ("masked slice fill adds 117 MB beside 2,118 MB
   * already retained") on every try inside a leg, while it served alone in a fresh JVM.
   *
   * @param col the column
   * @param fetcher the caller's own live fetcher (used only when the column is not resident)
   * @param keepWords the leaf keep mask, or {@code null} for every leaf
   * @return one slice per leaf
   */
  public ColumnSlice[] columnMaskedView(final int col, final ColumnSegmentFetcher fetcher,
      final long @Nullable [] keepWords) {
    return columnMaskedView(col, fetcher, keepWords, null);
  }

  /**
   * {@link #columnMaskedView(int, ColumnSegmentFetcher, long[])} decoding a non-resident long-lane
   * column's surviving leaves into {@code target} (laid out by {@link #maskedLaneLayout}) instead of
   * a separately owned masked slab, and reporting through it how the view was served. A resident
   * column is served pruned from its own slab, whatever the target.
   */
  public ColumnSlice[] columnMaskedView(final int col, final ColumnSegmentFetcher fetcher,
      final long @Nullable [] keepWords, final @Nullable LaneTarget target) {
    if (col == KEYS_COLUMN) {
      return recordKeyPredicateView(fetcher, keepWords);
    }
    if (keepWords == null) {
      final ColumnSlice[] slices = column(col, fetcher);
      if (target != null) {
        target.resident = true;
      }
      return slices;
    }
    if (!columnFilled(col)) {
      if (target != null && target.slab != null && columnLongLane(col)) {
        final ColumnSlice[] view = columnMasked(col, fetcher, keepWords, target.slab, target.laneBases);
        target.filled = true;
        return view;
      }
      return columnMasked(col, fetcher, keepWords);
    }
    if (target != null) {
      target.resident = true;
    }
    // A resident column is pruned by the mask: no per-query decode.
    final ColumnSlice[] resident = column(col, fetcher);
    final ColumnSlice[] view = new ColumnSlice[resident.length];
    for (int i = 0; i < resident.length; i++) {
      final int word = i >>> 6;
      view[i] = word < keepWords.length && (keepWords[word] & 1L << (i & 63)) != 0L
          ? resident[i]
          : PRUNED_SLICE;
    }
    return view;
  }

  /**
   * Query-local representative values for one numeric grouping transform. Every present cell maps to
   * the same transformed value as its original cell; missing cells remain missing. Ordinary
   * predicates and aggregates must use {@link #column}, never this derived view. Only verified BODY
   * bytes enter the shared cache, so another transform or an ordinary read cannot observe
   * substitutes.
   */
  public ColumnSlice[] numericBucketKeyColumn(final int col, final ColumnSegmentFetcher fetcher, final long offset,
      final long divisor, final long modulus, final MemorySegment target) {
    if (col < 0 || col >= columnKinds.length || columnKinds[col] != ProjectionIndexRowGroupPage.COLUMN_KIND_NUMERIC_LONG
        || divisor < 1 || modulus < 0) {
      throw new IllegalArgumentException("unsupported numeric bucket column or transform");
    }
    if (columnFilled(col)) {
      return column(col, fetcher);
    }
    final int count = rowGroupCount();
    final long[] nativeBases = new long[count];
    long nativeBytes = 0L;
    for (int leaf = 0; leaf < count; leaf++) {
      nativeBases[leaf] = nativeBytes;
      nativeBytes += (long) rowCount(leaf) * Long.BYTES;
    }
    if (target.byteSize() < nativeBytes) {
      throw new IllegalArgumentException("numeric bucket target is too small");
    }
    final int ranges = count >= PARALLEL_DECODE_MIN
        ? Math.min(8, Math.min(Runtime.getRuntime().availableProcessors(), Math.max(1, count / 1024)))
        : 1;
    final long representativeBytes = Math.min(count, ranges * NumericBucketDecoder.MAX_BUCKETS) * 2L
        * ProjectionIndexRowGroupPage.MAX_ROWS * Long.BYTES + ranges * NumericBucketDecoder.MAX_BUCKETS * 32L;
    final long required = incrementalFillBytes(col, Math.addExact(projectedColumnFillBytes(col), representativeBytes));
    if (!fitsMakingRoom(required, new int[] {col}, false)) {
      // The optional representatives need extra scratch space. Preserve the ordinary column
      // route whenever it fits, instead of declining a previously servable grouped query.
      return column(col, fetcher);
    }
    if (corruptColumns[col] != 0) {
      throw new IllegalStateException("Column " + col + " has a known-corrupt BODY segment");
    }
    final ColumnSlice[] proven =
        numericProofColumn(col, fetcher, offset, divisor, modulus, ranges, required, target, nativeBases);
    if (proven != null) {
      return proven;
    }
    final VerifiedBodyColumn bodies = new VerifiedBodyColumn(this, col, fetcher);
    final ColumnSlice[] slices = new ColumnSlice[count];
    try {
      forEachMemoRange(count, ranges, (from, to, range) -> {
        final NumericBucketDecoder decoder =
            new NumericBucketDecoder(offset, divisor, modulus, target, nativeBases[from]);
        for (int leaf = from; leaf < to; leaf++) {
          slices[leaf] = decoder.decodeVerified(bodies, leaf);
        }
      });
    } catch (final ProjectionStoreInconsistentException inconsistent) {
      throw inconsistent;
    } catch (final IllegalStateException corrupt) {
      corruptColumns[col] = 1;
      throw corrupt;
    }
    return slices;
  }

  /** Bound optional proof scratch to 20 MiB, and read BODYs only for leaves lacking usable proof. */
  private ColumnSlice @Nullable [] numericProofColumn(final int col, final ColumnSegmentFetcher fetcher,
      final long offset, final long divisor, final long modulus, final int ranges, final long ordinaryRequired,
      final MemorySegment target, final long[] nativeBases) {
    final int count = directories.size();
    if (indexNumber < 0 || count > 1 << 20 || columnBytes[col] != null
        || "false".equals(System.getProperty("sirix.projection.numericProofs"))) {
      return null;
    }
    final int bodyId = ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col);
    final IntOpenHashSet requested = new IntOpenHashSet();
    long eligibleBytes = 0;
    for (int leaf = 0; leaf < count; leaf++) {
      final RowGroupDirectory directory = directories.get(leaf);
      final byte[] descriptor = directory.descriptor();
      final int entry = RowGroupDescriptor.entryIndexOf(descriptor, bodyId);
      if (RowGroupDescriptor.rowCount(descriptor) > 0 && RowGroupDescriptor.entryColFlags(descriptor, entry) == 0
          && NumericBucketDecoder.oneQuotient(RowGroupDescriptor.entryMin(descriptor, entry),
              RowGroupDescriptor.entryMax(descriptor, entry), offset, divisor)) {
        requested.add(ProjectionNumericProofs.chunk(directory.rowGroupId()));
        eligibleBytes += RowGroupDescriptor.entryByteLen(descriptor, entry);
        if (requested.size() > 8192) {
          return null;
        }
      }
    }
    final long scratch = count * 16L + requested.size() * (long) (ProjectionNumericProofs.CHUNK_BYTES + 64);
    if (requested.isEmpty() || scratch > 20L << 20
        || eligibleBytes < requested.size() * (long) ProjectionNumericProofs.CHUNK_BYTES * 4
        || !fitsMakingRoom(Math.addExact(ordinaryRequired, scratch), new int[] {col}, false)) {
      return null;
    }
    final int[] chunks = requested.toIntArray();
    Arrays.sort(chunks);
    final long[] slots = new long[chunks.length];
    for (int i = 0; i < chunks.length; i++) {
      slots[i] = ProjectionNumericProofs.slot(col, chunks[i]);
    }
    final byte[][] bytes = fetcher.fetchNumericProofs(indexNumber, col, slots);
    if (bytes == null) {
      return null;
    }
    if (bytes.length != chunks.length) {
      throw new IllegalStateException("numeric proof fetch returned an unexpected chunk count");
    }
    final ProjectionNumericProofs.Chunk[] evidence = new ProjectionNumericProofs.Chunk[chunks.length];
    for (int i = 0; i < chunks.length; i++) {
      if (bytes[i] != null) {
        evidence[i] = new ProjectionNumericProofs.Chunk(bytes[i], col, chunks[i]);
      }
    }
    final ColumnSlice[] slices = new ColumnSlice[count];
    final NumericBucketDecoder[] decoders = new NumericBucketDecoder[ranges];
    forEachMemoRange(count, ranges, (from, to, range) -> {
      final NumericBucketDecoder decoder =
          new NumericBucketDecoder(offset, divisor, modulus, target, nativeBases[from]);
      decoders[range] = decoder;
      for (int leaf = from; leaf < to; leaf++) {
        final RowGroupDirectory directory = directories.get(leaf);
        final int index = Arrays.binarySearch(chunks, ProjectionNumericProofs.chunk(directory.rowGroupId()));
        if (index >= 0 && evidence[index] != null) {
          slices[leaf] = evidence[index].decode(directory.descriptor(), directory.rowGroupId(), decoder);
        }
      }
    });
    final long[] residual = new long[(count + 63) >>> 6];
    int proven = 0;
    for (int leaf = 0; leaf < count; leaf++) {
      if (slices[leaf] == null) {
        residual[leaf >>> 6] |= 1L << (leaf & 63);
      } else {
        proven++;
      }
    }
    if (proven == 0) {
      return null;
    }
    if (proven != count) {
      final byte[][] bodies = fetchSegmentChain(col, bodyId, ProjectionIndexColumnSegmentCodec.SEG_KIND_BODY, false,
          fetcher, residual, true);
      try {
        forEachMemoRange(count, ranges, (from, to, range) -> {
          final NumericBucketDecoder decoder = decoders[range];
          for (int leaf = from; leaf < to; leaf++) {
            if (slices[leaf] == null) {
              slices[leaf] = decoder.decode(directories.get(leaf).descriptor(), bodies[leaf], col);
            }
          }
        });
      } catch (final ProjectionStoreInconsistentException inconsistent) {
        throw inconsistent;
      } catch (final IllegalStateException corrupt) {
        corruptColumns[col] = 1;
        throw corrupt;
      }
    }
    return slices;
  }

  /** Whether {@code col} decodes to an off-heap long lane (the numeric, id and temporal kinds). */
  public boolean columnLongLane(final int col) {
    return ProjectionIndexColumnSegmentCodec.bodyLongLane(columnKinds[col]);
  }

  /**
   * The lane layout of a masked fill of {@code col}: for every surviving leaf its byte base in a slab
   * that starts at {@code offset} (64-byte aligned, leaf order; {@code -1} for a pruned leaf),
   * written to {@code laneBasesOut}; returns the byte offset after the last lane.
   */
  public long maskedLaneLayout(final int col, final long[] keepWords, final long[] laneBasesOut, final long offset) {
    if (!columnLongLane(col)) {
      throw new IllegalStateException("Column " + col + " has no long lane");
    }
    final int n = directories.size();
    if (laneBasesOut.length != n) {
      throw new IllegalArgumentException("lane bases for " + laneBasesOut.length + " leaves, store has " + n);
    }
    long cursor = offset;
    for (int i = 0; i < n; i++) {
      if ((keepWords[i >>> 6] & 1L << (i & 63)) == 0) {
        laneBasesOut[i] = -1L;
        continue;
      }
      laneBasesOut[i] = cursor;
      cursor += (8L * RowGroupDescriptor.rowCount(directories.get(i).descriptor()) + 63L) & ~63L;
    }
    return cursor;
  }

  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The first
  // failure is rethrown with later ones attached.
  @SuppressWarnings("java:S1181")
  public ColumnSlice[] columnMasked(final int col, final ColumnSegmentFetcher fetcher, final long[] keepWords) {
    if (!columnLongLane(col)) {
      return columnMasked(col, fetcher, keepWords, null, null);
    }
    final long[] bases = new long[directories.size()];
    final long bytes = maskedLaneLayout(col, keepWords, bases, 0L);
    if (bytes == 0L) {
      return columnMasked(col, fetcher, keepWords, MemorySegment.NULL, bases);
    }
    final MemorySegmentAllocator allocator = Allocators.getInstance();
    final MemorySegment allocation = allocator.allocateSlab(bytes);
    if (allocation == null) {
      SLAB_FILLS_DECLINED.increment();
      throw new FillBudgetExceededException("Allocator refused masked numeric column slab");
    }
    final MaskedColumnSlab owner;
    try {
      owner = new MaskedColumnSlab(allocator, allocation);
    } catch (final RuntimeException | Error failure) {
      try {
        allocator.releaseSlab(allocation);
      } catch (final Throwable cleanup) {
        retainCleanupFailure(failure, cleanup);
      }
      throw failure;
    }
    try {
      return columnMasked(col, fetcher, keepWords, owner.segment(), bases);
    } catch (final RuntimeException | Error failure) {
      try {
        owner.run();
      } catch (final Throwable cleanup) {
        retainCleanupFailure(failure, cleanup);
      }
      throw failure;
    }
  }

  /**
   * {@link #columnMasked(int, ColumnSegmentFetcher, long[])} decoding the surviving leaves' lanes of
   * a long-lane column into the caller's {@code providedSlab} at {@code providedBases} (from
   * {@link #maskedLaneLayout}).
   */
  private ColumnSlice[] columnMasked(final int col, final ColumnSegmentFetcher fetcher, final long[] keepWords,
      final @Nullable MemorySegment providedSlab, final long @Nullable [] providedBases) {
    requireSliceableUncorrupted(col);
    // Priced INCREMENTALLY, like every residency decision: a column whose body bytes are already
    // retained (an identity fill, a previous plain fill) adds nothing the ledger has not counted, and
    // re-charging its masked projection against a budget it already fills declined q19 at 100M/8 GB.
    checkFillBudget(col, incrementalFillBytes(col, projectedMaskedFillBytes(col, keepWords)), "masked slice fill");
    // These buffers remain local until the checked slice decoders finish. Each decoder verifies
    // length, checksum and descriptor mirrors before parsing; a separate verification pass here
    // would hash the same immutable bytes twice. Raw column caches use the verified fetch below.
    final byte[][] segments = fetchSegmentChain(col, ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col),
        ProjectionIndexColumnSegmentCodec.SEG_KIND_BODY, false, fetcher, keepWords, true);
    final boolean set = columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET;
    final boolean string = set || columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT;
    final byte[][] dictSegments = string
        ? fetchSegmentChain(col, ProjectionIndexColumnSegmentCodec.dictColumnSegmentId(col),
            ProjectionIndexColumnSegmentCodec.SEG_KIND_DICT, true, fetcher, keepWords, true)
        : null;
    final int n = directories.size();
    final ColumnSlice[] slices = new ColumnSlice[n];
    // The surviving leaves' lanes of a long-lane column decode straight into the caller's slab.
    final boolean offHeapLane =
        providedSlab != null && !string && ProjectionIndexColumnSegmentCodec.bodyLongLane(columnKinds[col]);
    if (offHeapLane && (providedBases == null || providedBases.length != n)) {
      throw new IllegalArgumentException("a provided slab needs one lane base per leaf");
    }
    final MemorySegment laneSlab = offHeapLane
        ? providedSlab
        : null;
    final long[] laneBases = offHeapLane
        ? providedBases
        : null;
    try {
      decodeMaskedSlices(slices, col, set, string, segments, dictSegments, keepWords, laneSlab, laneBases);
    } catch (final ProjectionStoreInconsistentException inconsistent) {
      // Leaves that disagree about a column's encoding are a WRITER fault, not undecodable bytes.
      // Decline the store, but do NOT record this column as corrupt: that memo is store-wide and
      // lives for the process, so one mis-dispatch would permanently disable every fast path on a
      // column whose bytes were never in question (task #50).
      throw inconsistent;
    } catch (final IllegalStateException corrupt) {
      corruptColumns[col] = 1;
      throw corrupt;
    }
    return slices;
  }

  /** A masked fill reads only a sliceable column whose BODY segments are not known to be corrupt. */
  private void requireSliceableUncorrupted(final int col) {
    if (!columnSliceable(col)) {
      throw new IllegalStateException("Column " + col + " is not sliceable (kind="
          + (col >= 0 && col < columnKinds.length
              ? columnKinds[col]
              : -1)
          + ")");
    }
    if (corruptColumns[col] != 0) {
      throw new IllegalStateException("Column " + col + " has a known-corrupt BODY segment");
    }
  }

  /**
   * Every leaf of a masked fill into {@code slices}: across the common pool from the parallel minimum
   * on.
   */
  // Sonar S107: the resolved inputs of this step, passed as they are. An object around them would
  // only move the list into a constructor.
  // Sonar S1181: a worker's failure, an Error included, is handed to the calling thread, which
  // rethrows it.
  @SuppressWarnings({"java:S107", "java:S1181"})
  private void decodeMaskedSlices(final ColumnSlice[] slices, final int col, final boolean set, final boolean string,
      final byte[][] segments, final byte[][] dictSegments, final long[] keepWords,
      final @Nullable MemorySegment laneSlab, final long @Nullable [] laneBases) {
    final int n = slices.length;
    if (n >= PARALLEL_DECODE_MIN) {
      // Across the common pool, exactly as the unmasked fill decodes — and for the SAME reason,
      // with more at stake: masked slices are predicate-specific and therefore never cached, so
      // every execution of a pruning query pays this decode again. Serially it is the whole hot
      // time of a repeated group-by (measured: ~1.33 s of a 1.35 s JSONBench Q4 at 100M rows,
      // 97,656 leaves, on the CALLING thread while twenty scan workers waited for it).
      final AtomicReference<Throwable> failed = new AtomicReference<>();
      IntStream.range(0, n).parallel().forEach(i -> {
        if (failed.get() != null) {
          return;
        }
        try {
          slices[i] = decodeMaskedSlice(i, col, set, string, segments, dictSegments, keepWords, laneSlab, laneBases);
        } catch (final RuntimeException | Error failure) {
          failed.compareAndSet(null, failure);
        }
      });
      rethrowParallelFailure(failed.get());
    } else {
      for (int i = 0; i < n; i++) {
        slices[i] = decodeMaskedSlice(i, col, set, string, segments, dictSegments, keepWords, laneSlab, laneBases);
      }
    }
  }

  /** One leaf of a masked fill: the canonical pruned slice, or the same decode the full fill does. */
  private ColumnSlice decodeMaskedSlice(final int i, final int col, final boolean set, final boolean string,
      final byte[][] segments, final byte[][] dictSegments, final long[] keepWords,
      final @Nullable MemorySegment laneSlab, final long @Nullable [] laneBases) {
    if ((keepWords[i >>> 6] & 1L << (i & 63)) == 0) {
      return PRUNED_SLICE;
    }
    return decodeOneSlice(i, col, set, string, segments, dictSegments, laneSlab, laneBases);
  }


  // Sonar S1181: a worker's failure, an Error included, is handed to the calling thread, which
  // rethrows it.
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The first
  // failure is rethrown with later ones attached.
  // Sonar S3776: runs for every page and is kept as one compiled unit. Splitting it changes what the
  // compiler inlines on that path.
  @SuppressWarnings({"java:S1181", "java:S3776"})
  private ColumnSlice[] fillColumn(final int col, final ColumnSegmentFetcher fetcher) {
    final long tEnter = FILL_DIAG
        ? System.nanoTime()
        : 0L;
    // Bytes-first: the raw-segment cache does the fetch + verification; slice decode is a
    // pure in-memory transform over the already-verified bytes.
    final byte[][] segments = columnBytes(col, fetcher);
    final long tBody = FILL_DIAG
        ? System.nanoTime()
        : 0L;
    // A string column needs its DICT chain beside the BODY chain — ids without the dictionary
    // are meaningless. The chain is OPTIONAL per leaf: a rowless leaf writes no DICT segment.
    final boolean set = columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET;
    final boolean string = set || columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT;
    final byte[][] dictSegments = string
        ? fetchSegmentChain(col, ProjectionIndexColumnSegmentCodec.dictColumnSegmentId(col),
            ProjectionIndexColumnSegmentCodec.SEG_KIND_DICT, true, fetcher)
        : null;
    final long tDict = FILL_DIAG
        ? System.nanoTime()
        : 0L;
    final int n = directories.size();
    final ColumnSlice[] slices = new ColumnSlice[n];
    // Numeric lanes decode straight into one allocator slab per column, leaf after leaf at 64-byte
    // aligned bases; the slices only point into it. Presence words stay heap arrays (one bit per row).
    final boolean offHeapLane = !string && ProjectionIndexColumnSegmentCodec.bodyLongLane(columnKinds[col]);
    final long[] laneBases = offHeapLane
        ? new long[n]
        : null;
    MemorySegment slab = null;
    if (offHeapLane) {
      final long total = laneBases(laneBases);
      if (total != 0L) {
        slab = Allocators.getInstance().allocateSlab(total);
        if (slab == null) {
          SLAB_FILLS_DECLINED.increment();
          throw new FillBudgetExceededException("Allocator refused numeric column slab");
        }
      }
    }
    final MemorySegment laneSlab = slab;
    try {
      if (n >= PARALLEL_DECODE_MIN) {
        // The per-leaf decode is a pure in-memory transform over already-verified bytes
        // (no shared state) — and for FSST string dictionaries it is the COLD whale: a
        // serial fill measured ~120 ms behind the 15-worker whole-leaf assembly on a 1M-row
        // URL grouping. Decode across the common pool; first failure wins the rethrow.
        final AtomicReference<Throwable> failed = new AtomicReference<>();
        IntStream.range(0, n).parallel().forEach(i -> {
          if (failed.get() != null) {
            return;
          }
          try {
            slices[i] = decodeOneSlice(i, col, set, string, segments, dictSegments, laneSlab, laneBases);
          } catch (final RuntimeException | Error failure) {
            failed.compareAndSet(null, failure);
          }
        });
        rethrowParallelFailure(failed.get());
      } else {
        for (int i = 0; i < n; i++) {
          slices[i] = decodeOneSlice(i, col, set, string, segments, dictSegments, laneSlab, laneBases);
        }
      }
    } catch (final ProjectionStoreInconsistentException inconsistent) {
      // Leaves that disagree about a column's encoding are a WRITER fault, not undecodable bytes.
      // Decline the store, but do NOT record this column as corrupt: that memo is store-wide and
      // lives for the process, so one mis-dispatch would permanently disable every fast path on a
      // column whose bytes were never in question (task #50).
      try {
        releaseLaneSlab(slab);
      } catch (final Throwable cleanup) {
        retainCleanupFailure(inconsistent, cleanup);
      }
      throw inconsistent;
    } catch (final IllegalStateException corrupt) {
      corruptColumns[col] = 1;
      try {
        releaseLaneSlab(slab);
      } catch (final Throwable cleanup) {
        retainCleanupFailure(corrupt, cleanup);
      }
      throw corrupt;
    } catch (final RuntimeException | Error failure) {
      try {
        releaseLaneSlab(slab);
      } catch (final Throwable cleanup) {
        retainCleanupFailure(failure, cleanup);
      }
      throw failure;
    }
    try {
      if (FILL_DIAG) {
        final long tDone = System.nanoTime();
        long decoded = 0;
        long raw = 0;
        for (final ColumnSlice s : slices) {
          decoded += sliceRetainedBytes(s);
        }
        for (final byte[] b : segments) {
          raw += b == null
              ? 0
              : b.length;
        }
        if (dictSegments != null) {
          for (final byte[] b : dictSegments) {
            raw += b == null
                ? 0
                : b.length;
          }
        }
        final long total = FILL_DECODED_BYTES.addAndGet(decoded);
        final long rawTotal = FILL_RAW_BYTES.addAndGet(raw);
        System.err.printf(
            "[fill] col=%d kind=%d leaves=%d decoded=%.1f MB raw=%.1f MB | body=%.1f ms dict=%.1f ms "
                + "decode=%.1f ms (par=%s) | t=%.1f..%.1f | store totals: decoded=%.1f MB raw=%.1f MB%n",
            col, columnKinds[col], n, decoded / 1048576.0, raw / 1048576.0, (tBody - tEnter) / 1e6,
            (tDict - tBody) / 1e6, (tDone - tDict) / 1e6, n >= PARALLEL_DECODE_MIN, tEnter / 1e6, tDone / 1e6,
            total / 1048576.0, rawTotal / 1048576.0);
      }
      return slices;
    } catch (final Throwable failure) {
      try {
        releaseLaneSlab(slab);
      } catch (final Throwable cleanup) {
        retainCleanupFailure(failure, cleanup);
      }
      throw failure;
    }
  }

  /**
   * {@code -Dsirix.projection.fillDiag=true} reports what each column fill retains. A filled column
   * is held for the store's lifetime, so at large leaf counts the fills — not the query's own working
   * set — dominate the heap, and nothing else makes that visible.
   */
  private static final boolean FILL_DIAG = Boolean.getBoolean("sirix.projection.fillDiag");

  /** Running total of decoded slice bytes retained across every store, for {@link #FILL_DIAG}. */
  private static final java.util.concurrent.atomic.AtomicLong FILL_DECODED_BYTES =
      new java.util.concurrent.atomic.AtomicLong();

  /** Running total of raw segment bytes retained across every store, for {@link #FILL_DIAG}. */
  private static final java.util.concurrent.atomic.AtomicLong FILL_RAW_BYTES =
      new java.util.concurrent.atomic.AtomicLong();

  private static long sliceRetainedBytes(final ColumnSlice s) {
    if (s == null) {
      return 0;
    }
    long b = 0;
    b += s.presenceWords() == null
        ? 0
        : s.presenceWords().length * 8L;
    if (s.lane() != null) {
      b += 8L * s.rowCount();
    } else if (s.numericValues() != null) {
      b += s.numericValues().length * 8L;
    }
    b += s.boolWords() == null
        ? 0
        : s.boolWords().length * 8L;
    // Keep the conservative dense budget without forcing lazy IDs to materialize during a fill.
    b += s.packedStringIds() != null
        ? 64L + s.rowCount() * 4L
        : s.stringDictIds() == null
            ? 0
            : s.stringDictIds().length * 4L;
    b += s.dictBytes() == null
        ? 0
        : s.dictBytes().length;
    b += s.dictOffsets() == null
        ? 0
        : s.dictOffsets().length * 4L;
    b += s.setCounts() == null
        ? 0
        : s.setCounts().length * 4L;
    b += s.dictHashes() == null
        ? 0
        : s.dictHashes().length * 8L;
    return b;
  }

  /** Leaves below this count decode serially — fork/join overhead beats the win. */
  private static final int PARALLEL_DECODE_MIN = 128;

  /**
   * The byte base of every leaf's lane in a whole-column slab (64-byte aligned, leaf order), copied
   * into {@code out}; returns the slab size. The layout depends only on the leaf row counts, so it is
   * computed once per store and shared by every numeric column.
   */
  private long laneBases(final long[] out) {
    LaneLayout layout = laneLayout;
    if (layout == null) {
      final int n = directories.size();
      final long[] bases = new long[n];
      long total = 0L;
      for (int i = 0; i < n; i++) {
        bases[i] = total;
        total += (8L * RowGroupDescriptor.rowCount(directories.get(i).descriptor()) + 63L) & ~63L;
      }
      layout = new LaneLayout(bases, total);
      laneLayout = layout; // idempotent: a racing computation publishes an equal layout
    }
    System.arraycopy(layout.leafBases(), 0, out, 0, out.length);
    return layout.bytes();
  }

  private ColumnSlice decodeOneSlice(final int i, final int col, final boolean set, final boolean string,
      final byte[][] segments, final byte[] @Nullable [] dictSegments, final @Nullable MemorySegment laneSlab,
      final long @Nullable [] laneBases) {
    final byte[] descriptor = directories.get(i).descriptor();
    if (columnLongLane(col)) {
      return ProjectionIndexColumnSegmentCodec.decodeBodySliceInto(descriptor, segments[i], col, laneSlab == null
          ? MemorySegment.NULL
          : laneSlab, requireNonNull(laneBases)[i]);
    }
    return set
        ? ProjectionIndexColumnSegmentCodec.decodeStringSetSlice(descriptor, segments[i], dictSegments[i], col)
        : string
            ? ProjectionIndexColumnSegmentCodec.decodeStringSlice(descriptor, segments[i], dictSegments[i], col)
            : ProjectionIndexColumnSegmentCodec.decodeBodySlice(descriptor, segments[i], col);
  }

  /** The slab a column fill decoded into, from its slices ({@code null} for a heap fill). */
  private static @Nullable MemorySegment laneSlabOf(final ColumnSlice[] slices) {
    for (final ColumnSlice slice : slices) {
      final NumericLane lane = slice == null
          ? null
          : slice.lane();
      if (lane != null) {
        return lane.segment();
      }
    }
    return null;
  }

  private static void releaseLaneSlab(final @Nullable MemorySegment slab) {
    if (slab != null) {
      Allocators.getInstance().releaseSlab(slab);
    }
  }

  /** Fills declined because the allocator refused their slab, process-wide. */
  public static long slabFillsDeclinedCount() {
    return SLAB_FILLS_DECLINED.sum();
  }

  /** Count a masked fill whose caller could not get a slab. */
  public static void noteSlabFillDeclined() {
    SLAB_FILLS_DECLINED.increment();
  }

  /**
   * Per-leaf {@link ProjectionIndexColumnSegmentCodec#SEG_KIND_SET_COUNTS} payloads.
   *
   * <p>
   * These segments are bounded by the 512-byte segment-slot inline threshold, so their bytes are
   * captured with the directories and {@code fetchAll} is handed nothing to fetch — the whole chain
   * resolves without an overflow-page read. That is the difference between this and
   * {@link #dictRowCounts}, which needs the dictionary segment and therefore a page per leaf.
   *
   * @return one payload per leaf, or {@code null} when the column has none
   */
  public byte[][] setCountsSegments(final int col, final ColumnSegmentFetcher fetcher) {
    if (!columnSliceable(col) || columnKinds[col] != ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET) {
      return null;
    }
    return fetchSegmentChain(col, ProjectionIndexColumnSegmentCodec.setCountsColumnSegmentId(col),
        ProjectionIndexColumnSegmentCodec.SEG_KIND_SET_COUNTS, true, fetcher);
  }

  /**
   * Per-leaf dictionaries WITH their per-value row counts, fetching ONLY the DICT chain.
   *
   * <p>
   * The point of the counts living in the dictionary: a bare membership count needs the dictionary to
   * resolve its literal and nothing else, so this never touches the BODY segments — the per-row
   * cardinalities and the flat element run, which are the bulk of the column. On the movies corpus
   * that is a 41-entry dictionary per leaf instead of ~6.2M elements in total.
   *
   * @return one entry per leaf, ascending rowGroupId; an entry is {@code null} for a rowless leaf,
   *         and its {@code rowCounts} is {@code null} when that leaf predates the counts
   */
  public ProjectionIndexColumnSegmentCodec.DictWithRowCounts[] dictRowCounts(final int col,
      final ColumnSegmentFetcher fetcher) {
    if (!columnSliceable(col) || columnKinds[col] != ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET) {
      return null;
    }
    final byte[][] dictSegments = fetchSegmentChain(col, ProjectionIndexColumnSegmentCodec.dictColumnSegmentId(col),
        ProjectionIndexColumnSegmentCodec.SEG_KIND_DICT, true, fetcher);
    if (dictSegments == null) {
      return null;
    }
    final int n = directories.size();
    final var out = new ProjectionIndexColumnSegmentCodec.DictWithRowCounts[n];
    for (int i = 0; i < n; i++) {
      out[i] = ProjectionIndexColumnSegmentCodec.decodeDictWithRowCounts(directories.get(i).descriptor(),
          dictSegments[i], col);
    }
    return out;
  }

  /**
   * The column's VERIFIED raw BODY segment bytes across all leaves (ascending rowGroupId), fetching
   * them on first touch through the CALLER's own live {@code fetcher} — the fused fold kernels'
   * substrate. Same laziness, threading, and failure contract as
   * {@link #column(int, ColumnSegmentFetcher)}.
   *
   * @throws IllegalStateException on missing/corrupt segments or a non-sliceable column
   */
  public byte[][] columnBytes(final int col, final ColumnSegmentFetcher fetcher) {
    if (!columnSliceable(col)) {
      throw new IllegalStateException("Column " + col + " is not sliceable (kind="
          + (col >= 0 && col < columnKinds.length
              ? columnKinds[col]
              : -1)
          + ")");
    }
    final byte[][][] slots = columnBytes;
    byte[][] segments = slots[col];
    if (segments != null) {
      pinResident(col);
      return segments;
    }
    if (corruptColumns[col] != 0) {
      throw new IllegalStateException("Column " + col + " has a known-corrupt BODY segment");
    }
    final long projectedBody = projectedColumnBodyFillBytes(col);
    checkFillBudget(col, projectedBody, "raw BODY fill");
    segments = fetchColumnBytes(col, fetcher);
    pinResident(col);
    synchronized (this) {
      final byte[][] existing = columnBytes[col];
      if (existing != null) {
        return existing;
      }
      final byte[][][] next = columnBytes.clone();
      next[col] = segments;
      columnBytes = next;
      chargedBodyBytes[col] = projectedBody;
      retainedFillBytes.addAndGet(projectedBody);
    }
    return segments;
  }

  /**
   * Fill {@code offsets} with each row group's page offset for segment {@code segId}, and return the
   * parallel array of INLINE bytes for the row groups that have no page — {@code null} when the whole
   * column is referenced, which is the common case at scale.
   *
   * <p>
   * An inline entry gets the {@link Constants#NULL_ID_LONG} sentinel in {@code offsets} so the
   * batched fetch skips it (the fetcher yields {@code null} there) and the caller patches its bytes
   * in afterwards. With {@code optional}, a leaf whose descriptor lists no such segment gets the same
   * sentinel and simply stays absent — the shape of a DICT chain, which a rowless leaf never writes;
   * a required chain still refuses the whole fill on a missing entry.
   */
  private byte @Nullable [][] collectColumnOffsets(final int segId, final long[] offsets, final boolean optional,
      final boolean[] absent) {
    final int n = directories.size();
    byte[][] inlineBytes = null;
    for (int i = 0; i < n; i++) {
      final RowGroupDirectory dir = directories.get(i);
      final byte[] desc = dir.descriptor();
      // ONE lookup per row group. The directory's columnSegmentIds / columnSegmentOffsets /
      // inlineColumnSegmentBytes are filled in descriptor-entry order, so this single binary search
      // indexes all three; resolving each of them by scanning for the id separately made a column
      // fill O(rowGroups × segments), which the widened column cap turned into the dominant cost.
      final int entry = RowGroupDescriptor.entryIndexOf(desc, segId);
      if (entry < 0) {
        if (optional) {
          absent[i] = true;
          offsets[i] = Constants.NULL_ID_LONG;
          continue;
        }
        throw new IllegalStateException("Descriptor of leaf " + dir.rowGroupId() + " lists no segment id " + segId);
      }
      // A small segment lives inline in its OWN segment slot and was captured while the directory
      // was built. The descriptor never carries segment payload bytes.
      final byte[] inlineForEntry = dir.inlineBytesAt(entry);
      if (inlineForEntry != null) {
        if (inlineBytes == null) {
          inlineBytes = new byte[n][];
        }
        inlineBytes[i] = inlineForEntry;
        offsets[i] = Constants.NULL_ID_LONG;
      } else {
        offsets[i] = dir.columnSegmentOffsets()[entry];
      }
    }
    return inlineBytes;
  }

  /**
   * How many ranges a chain fetch of {@code n} leaves splits into: one (i.e. stay serial) below
   * {@link #PARALLEL_CHAIN_MIN}, else at most one worker per {@link #CHAIN_RANGE_MIN} leaves and
   * never more than there are cores. A small store keeps the single batched call it was tuned for.
   */
  private static int chainWorkers(final int n) {
    // Read per CHAIN, not per leaf — this runs a handful of times per query, so the property
    // lookups are free here and they are what lets a test drive the parallel path without a
    // 97k-leaf fixture. Same pattern the diagnostics in this file already use.
    if (!PARALLEL_CHAIN_FETCH || n < Integer.getInteger("sirix.projection.chainFetchMinLeaves", PARALLEL_CHAIN_MIN)) {
      return 1;
    }
    final int rangeMin = Math.max(1, Integer.getInteger("sirix.projection.chainFetchRangeLeaves", CHAIN_RANGE_MIN));
    return Math.max(1, Math.min(Runtime.getRuntime().availableProcessors(), n / rangeMin));
  }

  /**
   * Whether ANY leaf in {@code [from, to)} resolves to a segment PAGE. False for a chain that is
   * inline throughout, and for a range the keep-mask pruned away entirely — neither has anything to
   * fetch, and the fetch is the only step that costs a transaction.
   */
  private static boolean hasResolvableOffset(final long[] offsets, final int from, final int to) {
    for (int i = from; i < to; i++) {
      final long off = offsets[i];
      if (off >= 0 && off != Constants.NULL_ID_LONG) {
        return true;
      }
    }
    return false;
  }

  /**
   * Rollback switch for the parallel chain fetch
   * ({@code -Dsirix.projection.parallelChainFetch=false}).
   */
  private static final boolean PARALLEL_CHAIN_FETCH =
      !"false".equals(System.getProperty("sirix.projection.parallelChainFetch"));

  /**
   * Chain fetches that actually ran across ranges. A fast path that silently fails to engage looks
   * exactly like one that engages and does not help, so the split reports itself: a test asserts on
   * this rather than on the threshold arithmetic it is trying to prove.
   */
  private static final java.util.concurrent.atomic.AtomicLong PARALLEL_CHAIN_FETCHES =
      new java.util.concurrent.atomic.AtomicLong();

  /** @return how many chain fetches have been split across ranges in this JVM */
  public static long parallelChainFetchCount() {
    return PARALLEL_CHAIN_FETCHES.get();
  }

  /** Below this many leaves a chain fetch stays serial — the fan-out costs more than the walk. */
  private static final int PARALLEL_CHAIN_MIN = 8192;

  /** Fewest leaves a chain-fetch range carries, so the split never degenerates into tiny tasks. */
  private static final int CHAIN_RANGE_MIN = 1024;

  /**
   * {@link #collectColumnOffsets} split across {@code workers} contiguous leaf ranges. Identical
   * output: the ranges are disjoint, {@code offsets}/{@code absent} are written per index, and the
   * inline carrier is allocated at most once and then written per index too.
   */
  private byte @Nullable [][] collectColumnOffsetsParallel(final int segId, final long[] offsets,
      final boolean optional, final boolean[] absent, final int workers) {
    final int n = directories.size();
    final int chunk = (n + workers - 1) / workers;
    // One carrier for the whole fan-out. Allocating lazily inside each worker let CAS losers discard
    // one n-entry array apiece under an inline-heavy first touch.
    final byte[][] inline = new byte[n][];
    final AtomicBoolean hasInline = new AtomicBoolean();
    final AtomicReference<RuntimeException> failed = new AtomicReference<>();
    IntStream.range(0, workers).parallel().forEach(w -> {
      final int from = w * chunk;
      final int to = Math.min(from + chunk, n);
      if (from >= to || failed.get() != null) {
        return;
      }
      try {
        collectColumnOffsetsRange(segId, offsets, optional, absent, from, to, inline, hasInline);
      } catch (final RuntimeException malformed) {
        failed.compareAndSet(null, malformed);
      }
    });
    final RuntimeException malformed = failed.get();
    if (malformed != null) {
      throw malformed;
    }
    return hasInline.get()
        ? inline
        : null;
  }

  /** One worker's leaf range of {@link #collectColumnOffsetsParallel}. */
  private void collectColumnOffsetsRange(final int segId, final long[] offsets, final boolean optional,
      final boolean[] absent, final int from, final int to, final byte[][] inlineBytes, final AtomicBoolean hasInline) {
    for (int i = from; i < to; i++) {
      final RowGroupDirectory dir = directories.get(i);
      final byte[] desc = dir.descriptor();
      final int entry = RowGroupDescriptor.entryIndexOf(desc, segId);
      if (entry < 0) {
        if (optional) {
          absent[i] = true;
          offsets[i] = Constants.NULL_ID_LONG;
          continue;
        }
        throw new IllegalStateException("Descriptor of leaf " + dir.rowGroupId() + " lists no segment id " + segId);
      }
      final byte[] inlineForEntry = dir.inlineBytesAt(entry);
      if (inlineForEntry != null) {
        inlineBytes[i] = inlineForEntry;
        hasInline.set(true);
        offsets[i] = Constants.NULL_ID_LONG;
      } else {
        offsets[i] = dir.columnSegmentOffsets()[entry];
      }
    }
  }

  /**
   * Fetch every leaf's segment through {@code workers} contiguous ranges at once. Only ever called
   * for a fetcher that declares {@link ColumnSegmentFetcher#rangedFetchIsConcurrent()}, which is what
   * promises each range a transaction of its own.
   */
  private byte[][] fetchRangesParallel(final ColumnSegmentFetcher fetcher, final long[] offsets, final int n,
      final int workers) {
    final byte[][] segments = new byte[n][];
    final int chunk = (n + workers - 1) / workers;
    final AtomicReference<RuntimeException> failed = new AtomicReference<>();
    IntStream.range(0, workers).parallel().forEach(w -> {
      final int from = w * chunk;
      final int to = Math.min(from + chunk, n);
      if (from >= to || failed.get() != null || !hasResolvableOffset(offsets, from, to)) {
        return; // a range of inline-only or pruned leaves needs no transaction at all
      }
      try {
        fetchSegmentRange(fetcher, offsets, from, to, segments);
      } catch (final RuntimeException fetchFailed) {
        failed.compareAndSet(null, fetchFailed);
      }
    });
    final RuntimeException fetchFailed = failed.get();
    if (fetchFailed != null) {
      throw fetchFailed;
    }
    return segments;
  }

  private void fetchSegmentRange(final ColumnSegmentFetcher fetcher, final long[] addresses, final int from,
      final int to, final byte[][] out) {
    if (logicalSlotIndexNumber >= 0) {
      fetcher.fetchSlotRange(logicalSlotIndexNumber, addresses, from, to, out);
    } else {
      fetcher.fetchRange(addresses, from, to, out);
    }
  }

  private byte[][] fetchAllSegments(final ColumnSegmentFetcher fetcher, final long[] addresses) {
    if (logicalSlotIndexNumber < 0) {
      return fetcher.fetchAll(addresses);
    }
    final byte[][] out = new byte[addresses.length][];
    fetcher.fetchSlotRange(logicalSlotIndexNumber, addresses, 0, addresses.length, out);
    return out;
  }

  boolean hasLogicalSlotSources() {
    return logicalSlotIndexNumber >= 0;
  }

  public boolean hasBoundedDirectoryWindows() {
    return directories instanceof ProjectionDirectoryWindows;
  }

  /** {@link #verifyFetchedSegments} split across {@code workers} contiguous leaf ranges. */
  private void verifyFetchedSegmentsParallel(final int n, final byte[][] segments, final int segId, final byte segKind,
      final boolean @Nullable [] absent, final long @Nullable [] keepWords, final int workers) {
    final int chunk = (n + workers - 1) / workers;
    final AtomicReference<IllegalStateException> failed = new AtomicReference<>();
    IntStream.range(0, workers).parallel().forEach(w -> {
      final int from = w * chunk;
      final int to = Math.min(from + chunk, n);
      if (from >= to || failed.get() != null) {
        return;
      }
      for (int i = from; i < to; i++) {
        if (absent != null && absent[i]) {
          continue;
        }
        if (keepWords != null && (keepWords[i >>> 6] & 1L << (i & 63)) == 0) {
          continue;
        }
        try {
          ProjectionIndexColumnSegmentCodec.verifyColumnSegment(directories.get(i).descriptor(), segments[i], segId,
              segKind);
        } catch (final IllegalStateException corrupt) {
          failed.compareAndSet(null, corrupt);
          return;
        }
      }
    });
    final IllegalStateException corrupt = failed.get();
    if (corrupt != null) {
      throw corrupt;
    }
  }

  private byte[][] fetchColumnBytes(final int col, final ColumnSegmentFetcher fetcher) {
    return fetchSegmentChain(col, ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col),
        ProjectionIndexColumnSegmentCodec.SEG_KIND_BODY, false, fetcher);
  }

  /**
   * Every leaf's per-row record keys (ascending rowGroupId), fetched and decoded from the KEYS chain
   * on first touch — what a sorted collection returns for lazy materialization, without ever
   * hydrating a whole leaf.
   *
   * @throws IllegalStateException on missing/corrupt KEYS segments
   */
  public long[][] recordKeys(final ColumnSegmentFetcher fetcher) {
    long[][] slices = recordKeySlices;
    if (slices != null) {
      pinResident(keysPinSlot());
      return slices;
    }
    if (keysCorrupt) {
      throw new IllegalStateException("The KEYS chain has a known-corrupt segment");
    }
    final long projectedKeys = projectedRecordKeysFillBytes();
    checkFillBudget(-1, projectedKeys, "record-key fill");
    // Fill outside the monitor, first publish wins — same discipline as column fills.
    final byte[][] segments = fetchSegmentChain(-1, ProjectionIndexColumnSegmentCodec.keysColumnSegmentId(),
        ProjectionIndexColumnSegmentCodec.SEG_KIND_KEYS, false, fetcher);
    final int n = directories.size();
    final long[][] decoded = new long[n][];
    try {
      for (int i = 0; i < n; i++) {
        decoded[i] = ProjectionIndexColumnSegmentCodec.decodeKeysSlice(directories.get(i).descriptor(), segments[i]);
      }
    } catch (final IllegalStateException corrupt) {
      keysCorrupt = true;
      throw corrupt;
    }
    pinResident(keysPinSlot());
    synchronized (this) {
      slices = recordKeySlices;
      if (slices != null) {
        return slices;
      }
      recordKeySlices = decoded;
      chargedKeysBytes = projectedKeys;
      retainedFillBytes.addAndGet(projectedKeys);
    }
    return decoded;
  }

  public long[][] recordKeysMasked(final ColumnSegmentFetcher fetcher, final long @Nullable [] keepWords) {
    if (keepWords != null && keepWords.length < (leafCount() + 63) >>> 6) {
      throw new IllegalArgumentException("record-key keep mask must cover every leaf");
    }
    if (keepWords == null || recordKeySlices != null) {
      return recordKeys(fetcher);
    }
    final long[][] keys = new long[leafCount()][];
    final byte[][] segments = fetchSegmentChain(-1, ProjectionIndexColumnSegmentCodec.keysColumnSegmentId(),
        ProjectionIndexColumnSegmentCodec.SEG_KIND_KEYS, false, fetcher, keepWords);
    for (int leaf = 0; leaf < keys.length; leaf++) {
      keys[leaf] = (keepWords[leaf >>> 6] & 1L << (leaf & 63)) == 0L
          ? NO_WORDS
          : ProjectionIndexColumnSegmentCodec.decodeKeysSlice(directories.get(leaf).descriptor(), segments[leaf]);
    }
    return keys;
  }

  /**
   * Fetch and verify one segment chain (ascending rowGroupId) for {@code col} — the BODY chain for
   * every sliceable column, and additionally the DICT chain for a string column's fill.
   */
  private byte[][] fetchSegmentChain(final int col, final int segId, final byte segKind, final boolean optional,
      final ColumnSegmentFetcher fetcher) {
    return fetchSegmentChain(col, segId, segKind, optional, fetcher, null);
  }

  /**
   * As above, but when {@code keepWords} is non-null, leaves whose bit is clear are neither fetched
   * (their offset is replaced by the no-page sentinel), filled from an inline segment slot, nor
   * verified — a leaf the caller has already proven irrelevant costs zero I/O and zero CPU.
   */
  private byte[][] fetchSegmentChain(final int col, final int segId, final byte segKind, final boolean optional,
      final ColumnSegmentFetcher fetcher, final long @Nullable [] keepWords) {
    return fetchSegmentChain(col, segId, segKind, optional, fetcher, keepWords, false);
  }

  /**
   * {@code sliceDecoderWillVerify} is only for temporary masked-fill buffers. They must go directly
   * to the checked slice decoders, and must never be published in a raw-byte cache.
   */
  @SuppressWarnings("ReferenceEquality") // Deferred segments are recognized by marker identity.
  private byte[][] fetchSegmentChain(final int col, final int segId, final byte segKind, final boolean optional,
      final ColumnSegmentFetcher fetcher, final long @Nullable [] keepWords, final boolean sliceDecoderWillVerify) {
    final int n = directories.size();
    // Leaf order IS file order to within noise: the builder persists leaves 1..N in one
    // sequential commit, so a column's segment offsets ascend with the leaf index — no
    // explicit sort needed for read locality. One batched fetch = one read transaction.
    // A segment stored inline in its own slot carries no page; its bytes were captured with the
    // directory, so it is skipped in the offset batch (NULL_ID_LONG makes the fetcher yield null)
    // and filled afterwards. inlineBytes stays null when the whole column is referenced.
    final long[] offsets = new long[n];
    final boolean[] absent = optional
        ? new boolean[n]
        : null;
    // Every step of a chain fetch is per-leaf and independent — the descriptor binary search, the
    // page read, and the integrity check. Serially that is ONE core walking 97k leaves while the
    // other nineteen idle, and at that scale it was measured at 2x the (already parallel) decode it
    // feeds. Ranges are contiguous so the backend's run coalescing survives: only a range boundary
    // loses a merge.
    final int workers = chainWorkers(n);
    if (workers > 1) {
      PARALLEL_CHAIN_FETCHES.incrementAndGet();
    }
    final byte[][] inlineBytes = workers > 1
        ? collectColumnOffsetsParallel(segId, offsets, optional, absent, workers)
        : collectColumnOffsets(segId, offsets, optional, absent);
    if (keepWords != null) {
      dropPrunedLeaves(n, keepWords, offsets, inlineBytes);
    }
    if (SEGMENT_DIAG && (segKind == ProjectionIndexColumnSegmentCodec.SEG_KIND_BODY
        || segKind == ProjectionIndexColumnSegmentCodec.SEG_KIND_KEYS)) {
      long requested = 0;
      for (int leaf = 0; leaf < n; leaf++) {
        if (offsets[leaf] != Constants.NULL_ID_LONG || (inlineBytes != null && inlineBytes[leaf] != null)) {
          requested++;
        }
      }
      (segKind == ProjectionIndexColumnSegmentCodec.SEG_KIND_BODY
          ? BODY_SEGMENTS_FETCHED
          : KEY_SEGMENTS_FETCHED).add(requested);
    }
    final byte[][] segments;
    try {
      // A chain can be entirely INLINE — every leaf's bytes ride its descriptor and not one page is
      // referenced. Several chains per query are exactly that, and the fetch for them resolved
      // nothing while still opening a read transaction and allocating a reference per leaf. Answer
      // it from the offsets instead: no page to read, no transaction to open.
      segments = !hasResolvableOffset(offsets, 0, n)
          ? new byte[n][]
          : workers > 1 && fetcher.rangedFetchIsConcurrent()
              ? fetchRangesParallel(fetcher, offsets, n, workers)
              : fetchAllSegments(fetcher, offsets);
    } catch (final RuntimeException fetchFailed) {
      // Fetch-level failure (session closed mid-read, transient I/O): NOT memoized —
      // the next query retries against the caller's own live fetcher.
      throw new IllegalStateException("Segment fetch failed for column " + col + ": " + fetchFailed.getMessage(),
          fetchFailed);
    }
    if (segments == null || segments.length != n) {
      throw new IllegalStateException("Segment fetcher returned " + (segments == null
          ? "null"
          : segments.length + " results") + " for " + n + " offsets");
    }
    if (inlineBytes != null) {
      for (int i = 0; i < n; i++) {
        if (inlineBytes[i] != null) {
          final byte[] inline = inlineBytes[i];
          if (inline == RowGroupDirectory.DEFERRED_TAIL_SEGMENT) {
            final RowGroupDirectory directory = directories.get(i);
            segments[i] = fetcher.fetchTailSegment(indexNumber, directory.rowGroupId(), directory.descriptor(), segId);
          } else {
            segments[i] = inline;
          }
        }
      }
    }
    if (sliceDecoderWillVerify) {
      return segments;
    }
    try {
      if (workers > 1) {
        verifyFetchedSegmentsParallel(n, segments, segId, segKind, absent, keepWords, workers);
      } else {
        verifyFetchedSegments(n, segments, segId, segKind, absent, keepWords);
      }
    } catch (final ProjectionStoreInconsistentException inconsistent) {
      // Leaves that disagree about a column's encoding are a WRITER fault, not undecodable bytes.
      // Decline the store, but do NOT record this column as corrupt: that memo is store-wide and
      // lives for the process, so one mis-dispatch would permanently disable every fast path on a
      // column whose bytes were never in question (task #50).
      throw inconsistent;
    } catch (final IllegalStateException corrupt) {
      // Structural corruption (missing segment at a resolved offset, hash/length/kind
      // mismatch) cannot heal for this build — memoize so later touches fail fast.
      if (col >= 0) {
        corruptColumns[col] = 1;
      } else {
        keysCorrupt = true; // the KEYS chain carries no column index
      }
      throw corrupt;
    }
    return segments;
  }

  /**
   * Blank out the leaves the keep-mask excludes, so the batch neither resolves their offsets nor
   * carries their inline bytes — the whole point of pruning is that those pages are never read.
   */
  private static void dropPrunedLeaves(final int n, final long[] keepWords, final long[] offsets,
      final byte[] @Nullable [] inlineBytes) {
    for (int i = 0; i < n; i++) {
      if ((keepWords[i >>> 6] & 1L << (i & 63)) == 0) {
        offsets[i] = Constants.NULL_ID_LONG;
        if (inlineBytes != null) {
          inlineBytes[i] = null;
        }
      }
    }
  }

  /**
   * Check each fetched segment against its descriptor, skipping the leaves that were never fetched:
   * those the descriptor lists no such segment for, and those the keep-mask pruned.
   */
  private void verifyFetchedSegments(final int n, final byte[][] segments, final int segId, final byte segKind,
      final boolean @Nullable [] absent, final long @Nullable [] keepWords) {
    for (int i = 0; i < n; i++) {
      if (absent != null && absent[i]) {
        continue; // the descriptor genuinely lists no such segment for this leaf
      }
      if (keepWords != null && (keepWords[i >>> 6] & 1L << (i & 63)) == 0) {
        continue; // pruned — nothing was fetched, nothing to verify
      }
      ProjectionIndexColumnSegmentCodec.verifyColumnSegment(directories.get(i).descriptor(), segments[i], segId,
          segKind);
    }
  }

  /**
   * Advisory readahead of EVERY sliceable column's segment chains (BODY + DICT), issued as batched
   * span hints through the reader — descriptor-only offset gathering, zero decode. A fresh process
   * otherwise demand-faults these pages column-by-column across its first queries; one background
   * sweep turns that into streaming readahead overlapped with early query compute. Purely a hint:
   * failures are ignored and nothing is retained.
   */
  public void prefetchAllSegments(final StorageEngineReader reader) {
    if (hasLogicalSlotSources()) {
      // Resolving every column here would undo descriptor-only hydration. A demanded chain resolves
      // its own slots and retains the backend's ordinary batch/coalesced read behavior.
      return;
    }
    final boolean diag = Boolean.getBoolean(PROJ_DIAG_PROPERTY);
    final long startNanos = diag
        ? System.nanoTime()
        : 0L;
    int sweptSegmentChains = 0;
    int hintedPages = 0;
    final int n = directories.size();
    final long[] offsets = new long[n];
    final boolean[] sweepAbsent = new boolean[directories.size()];
    final PageReference[] batch = new PageReference[128];
    int fill = 0;
    for (int col = 0; col < columnKinds.length; col++) {
      if (!columnSliceable(col)) {
        continue;
      }
      final boolean string = columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT
          || columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET;
      // A STRING_DICT column has a third chain — the dict-entry hashes a distinct fold reads INSTEAD
      // of the dictionary. Sweeping it costs ~8 B/entry and is what makes that fold's first touch
      // land in cache; a leaf without the segment contributes no offset (optional collect).
      final int passes = columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT
          ? 3
          : string
              ? 2
              : 1;
      for (int pass = 0; pass < passes; pass++) {
        final int segId = switch (pass) {
          case 0 -> ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col);
          case 1 -> ProjectionIndexColumnSegmentCodec.dictColumnSegmentId(col);
          default -> ProjectionIndexColumnSegmentCodec.dictHashColumnSegmentId(col);
        };
        try {
          // A real absent array, never null: the optional=true arm WRITES absent[i] for a leaf
          // that lacks the segment, and a null here NPEd on the first such leaf — swallowed by
          // the advisory catch below, silently skipping the whole column's readahead. Absence
          // itself is normal (sparse columns); only the offsets matter to this sweep.
          collectColumnOffsets(segId, offsets, true, sweepAbsent);
        } catch (final RuntimeException ignored) {
          continue; // advisory — a malformed descriptor is the sync path's error to report
        }
        sweptSegmentChains++;
        for (int leaf = 0; leaf < n; leaf++) {
          final long off = offsets[leaf];
          if (off < 0 || off == Constants.NULL_ID_LONG) {
            continue;
          }
          PageReference ref = batch[fill];
          if (ref == null) {
            ref = batch[fill] = new PageReference();
          }
          ref.setKey(off);
          hintedPages++;
          if (++fill == batch.length) {
            reader.prefetchPageSpans(batch, fill);
            fill = 0;
          }
        }
        if (diag) {
          System.err.printf("[prefetchAll] col=%d pass=%d done t=%.1f%n", col, pass, System.nanoTime() / 1e6);
        }
      }
    }
    if (fill > 0) {
      reader.prefetchPageSpans(batch, fill);
    }
    if (diag) {
      final long doneNanos = System.nanoTime();
      System.err.printf("[prefetchAll] swept segment chains: %d pages=%d in %.1f ms | t=%.1f..%.1f%n",
          sweptSegmentChains, hintedPages, (doneNanos - startNanos) / 1e6, startNanos / 1e6, doneNanos / 1e6);
    }
  }


  // ==================== per-leaf column access (resident or windowed) ====================

  /**
   * Per-leaf access to a column store for kernels that visit ONE leaf at a time — the sorted top-k
   * scan and its kin. The resident form hands out the store's retained slices; the windowed form
   * decodes leaves per window through the caller's fetcher and keeps a handful of windows in a small
   * clock cache, so a column whose whole-column fill would exceed the heap budget (a fat string
   * column at 100M rows, ~8 GB of per-leaf dictionaries) still serves the kernel exactly, at a
   * bounded working set. Single-threaded by contract: the kernels that take it run on one thread.
   */
  public interface LeafColumnAccess extends AutoCloseable {
    /**
     * The slice of {@code col} on {@code leaf}, never masked — sort keys, best-first and zone reads.
     */
    ColumnSlice slice(int col, int leaf);

    /**
     * The slice of predicate column {@code col} on {@code leaf}: the pruned sentinel when the zone-map
     * keep mask dropped the leaf, exactly as the masked resident fill hands it out.
     */
    ColumnSlice predicateSlice(int col, int leaf);

    /** The record keys of {@code leaf} in row order. */
    long[] recordKeys(int leaf);

    /** Whether leaves are decoded per window instead of held resident. */
    boolean windowed();

    /**
     * Ends the access. An access whose windows borrow their lanes from the allocator returns them here,
     * and no slice it handed out may be read afterwards; every other access holds nothing to return.
     */
    @Override
    default void close() {}
  }

  private static final boolean SEGMENT_DIAG = Boolean.getBoolean("sirix.projection.segmentDiag");
  private static final LongAdder BODY_SEGMENTS_FETCHED = new LongAdder();
  private static final LongAdder KEY_SEGMENTS_FETCHED = new LongAdder();

  public static boolean segmentDiagEnabled() {
    return SEGMENT_DIAG;
  }

  /** Packed codes decoded with one load each (FMT-240). */
  public static long codesLoadedOneByOne() {
    return ProjectionIndexRowGroupCodec.codesLoadedOneByOne();
  }

  /** Packed codes decoded two to a load (FMT-240). */
  public static long codesDecodedInPairs() {
    return ProjectionIndexRowGroupCodec.codesDecodedInPairs();
  }

  /**
   * Packed codes summed by a loop that looks for the end of the segment before each load (FMT-240).
   */
  public static long codesReadAtEnd() {
    return ProjectionIndexRowGroupCodec.codesReadAtEnd();
  }

  /** Blocks of two to eight packed codes that a sum added up at once (FMT-240). */
  public static long blocksSummed() {
    return ProjectionIndexRowGroupCodec.blocksSummed();
  }

  /** Entries of integer dictionaries read from their segments (FMT-240). */
  public static long dictionaryEntriesRead() {
    return ProjectionIntegerForms.entriesRead();
  }

  /** Places looked at while a writer searched the dictionary entries of integer cells (FMT-240). */
  public static long dictionarySlotsProbed() {
    return ProjectionIntegerForms.slotsProbed();
  }

  public static long bodySegmentsFetched() {
    return BODY_SEGMENTS_FETCHED.sum();
  }

  public static long keySegmentsFetched() {
    return KEY_SEGMENTS_FETCHED.sum();
  }

  private static final LongAdder WINDOWED_LEAF_ACCESSES = new LongAdder();

  /** Test observability: how often a kernel took the windowed (non-retaining) access. */
  public static long windowedLeafAccessCount() {
    return WINDOWED_LEAF_ACCESSES.sum();
  }

  /** Leaves per decoded window of the windowed access — the LRU keeps a few of these per column. */
  public static final int LEAF_ACCESS_WINDOW = 64;

  /**
   * Resident when every one of {@code columns} (and the KEYS chain, when {@code needKeys}) fits the
   * fill budget or is already filled — the retained slices serve as always; otherwise the windowed
   * access, which retains nothing.
   */
  public LeafColumnAccess leafAccess(final ColumnSegmentFetcher fetcher, final long @Nullable [] keepWords,
      final int[] columns, final boolean needKeys) {
    // The COMBINED projected fill of everything not yet resident, against what the budget has left —
    // not each column alone. Two fat columns that each fit the remainder do not fit together: the
    // first fill would succeed and the second throw the budget door mid-kernel, declining the try to
    // the interpreter, while the next try (first column now retained) would go windowed and serve.
    boolean resident = true;
    long needed = 0L;
    final boolean[] counted = new boolean[columnKinds.length];
    // The virtual KEYS column is the KEYS chain: a KEY_IN predicate in `columns` asks for the keys,
    // not for a stored column.
    boolean keysNeeded = needKeys;
    int storedColumns = 0;
    for (final int col : columns) {
      if (col == KEYS_COLUMN) {
        keysNeeded = true;
        continue;
      }
      storedColumns++;
      if (!columnSliceable(col)) {
        resident = false;
        break;
      }
      if (counted[col] || columnFilled(col)) {
        continue;
      }
      counted[col] = true;
      needed += incrementalFillBytes(col, projectedColumnFillBytes(col));
    }
    final int[] stored = storedColumns(columns, storedColumns);
    if (resident && keysNeeded && recordKeySlices == null) {
      needed += projectedRecordKeysFillBytes();
    }
    if (resident && !fitsMakingRoom(needed, stored, keysNeeded)) {
      resident = false;
    }
    if (resident) {
      // Admitted as resident: pin every lane the access will fill, so a concurrent scope's close
      // cannot release one of them between this decision and the access's first read.
      for (final int col : stored) {
        pinResident(col);
      }
      if (keysNeeded) {
        pinResident(keysPinSlot());
      }
      return new ResidentLeafAccess(fetcher, keepWords);
    }
    WINDOWED_LEAF_ACCESSES.increment();
    return new WindowedLeafAccess(fetcher, keepWords, LEAF_ACCESS_WINDOW, WindowedLeafAccess.DEFAULT_LEAVES_PER_COLUMN);
  }

  /** The resident access regardless of budget (tests and callers that already hold the fills). */
  public LeafColumnAccess residentLeafAccess(final ColumnSegmentFetcher fetcher, final long @Nullable [] keepWords) {
    return new ResidentLeafAccess(fetcher, keepWords);
  }

  /** The windowed access regardless of budget (tests), with the default per-column leaf cache. */
  public LeafColumnAccess windowedLeafAccess(final ColumnSegmentFetcher fetcher, final long @Nullable [] keepWords,
      final int windowLeaves) {
    return windowedLeafAccess(fetcher, keepWords, windowLeaves, WindowedLeafAccess.DEFAULT_LEAVES_PER_COLUMN);
  }

  /**
   * The windowed access with an explicit per-column leaf cache: a sequential kernel that consumes one
   * sub-chunk at a time needs only a couple of windows, a top-k heap wants room for its entries.
   */
  public LeafColumnAccess windowedLeafAccess(final ColumnSegmentFetcher fetcher, final long @Nullable [] keepWords,
      final int windowLeaves, final int cacheLeaves) {
    WINDOWED_LEAF_ACCESSES.increment();
    return new WindowedLeafAccess(fetcher, keepWords, windowLeaves, cacheLeaves);
  }

  /**
   * Count a kernel's use of a NON-RETAINING access that is not one of the store's own windowed
   * accesses — the sorted scan's per-slab leaf-set accesses, counted once per scan rather than once
   * per slab, so the witness keeps meaning "the kernel did not fill a column for this".
   */
  static void noteWindowedLeafAccess() {
    WINDOWED_LEAF_ACCESSES.increment();
  }

  /**
   * An access over an explicit SET of leaves — {@code leaves[from..to)}, ascending and distinct —
   * that decodes each column it is asked for exactly once, for exactly those leaves, in ONE batched
   * fetch per chain. The shape a best-first top-k hands each of its workers: a handful of leaves
   * scattered across the store, rarely two in the same window, so a windowed access would decode a
   * 64-leaf window per leaf and a resident one would fill the whole column for ten rows. Columns the
   * store already holds resident are read from the retained slices, captured once at construction
   * (the caller pinned what it observed resident, see {@link #columnFilled}); everything else is
   * decoded into arrays owned by this access and dropped with it. {@link LeafColumnAccess#windowed()}
   * is {@code true}: nothing is retained in the store.
   *
   * <p>
   * Not thread-safe — one instance per worker, like every access in this file.
   * </p>
   *
   * @throws IllegalArgumentException when the leaves are not strictly ascending or out of range
   */
  public LeafColumnAccess leafSetAccess(final ColumnSegmentFetcher fetcher, final long @Nullable [] keepWords,
      final int[] leaves, final int from, final int to) {
    if (fetcher == null) {
      throw new IllegalArgumentException("fetcher must not be null");
    }
    if (leaves == null || from < 0 || to > leaves.length || from > to) {
      throw new IllegalArgumentException("leaf range [" + from + ", " + to + ") of " + (leaves == null
          ? "null"
          : leaves.length));
    }
    final int leafCount = directories.size();
    for (int i = from; i < to; i++) {
      final int leaf = leaves[i];
      if (leaf < 0 || leaf >= leafCount) {
        throw new IllegalArgumentException("leaf " + leaf + " of " + leafCount);
      }
      if (i > from && leaves[i - 1] >= leaf) {
        throw new IllegalArgumentException("leaves must be strictly ascending: " + leaves[i - 1] + " before " + leaf);
      }
    }
    return new LeafSetAccess(fetcher, keepWords, leaves, from, to);
  }

  /**
   * Fetch, verify and hand back one chain's segments for {@code len} leaves — leaf {@code i} of the
   * batch is {@code leaves[base + i]} when {@code leaves} is given (ascending, distinct), else
   * {@code base + i} (a contiguous window). Absent optional segments (a rowless leaf's DICT) are
   * {@code null} in the result; a missing REQUIRED one throws.
   *
   * <p>
   * The offsets are collected HERE, for these leaves only: an access used to collect the chain of
   * every leaf of the store once per column (97,654 descriptor binary searches per column at 100M)
   * and every worker builds its own access, so a pruned scan that touched twelve windows still paid
   * twenty whole-column collections — ~100 ms per column per worker, the entire cost of a pruned
   * q36–q42 once the fetch itself was gone. Per batch the collection is {@code len} lookups and the
   * fetch arrays are batch-sized instead of {@code leafCount} entries zeroed per call.
   * </p>
   */
  @SuppressWarnings("ReferenceEquality") // Deferred segments are recognized by marker identity.
  private byte[][] fetchLeafSegments(final int @Nullable [] leaves, final int base, final int len, final int segId,
      final byte segKind, final boolean optional, final ColumnSegmentFetcher fetcher) {
    final long[] offsets = new long[len];
    byte[][] inlineBytes = null;
    boolean[] absent = null;
    boolean any = false;
    for (int i = 0; i < len; i++) {
      final int leaf = leaves == null
          ? base + i
          : leaves[base + i];
      final RowGroupDirectory dir = directories.get(leaf);
      final int entry = RowGroupDescriptor.entryIndexOf(dir.descriptor(), segId);
      if (entry < 0) {
        if (!optional) {
          throw new IllegalStateException("Descriptor of leaf " + dir.rowGroupId() + " lists no segment id " + segId);
        }
        if (absent == null) {
          absent = new boolean[len];
        }
        absent[i] = true;
        offsets[i] = Constants.NULL_ID_LONG;
        continue;
      }
      // A small segment lives inline in its OWN segment slot, captured while the directory was built.
      final byte[] inlineForEntry = dir.inlineBytesAt(entry);
      if (inlineForEntry != null) {
        if (inlineBytes == null) {
          inlineBytes = new byte[len][];
        }
        inlineBytes[i] = inlineForEntry;
        offsets[i] = Constants.NULL_ID_LONG;
      } else {
        offsets[i] = dir.columnSegmentOffsets()[entry];
        any = true;
      }
    }
    final byte[][] out = new byte[len][];
    if (any) {
      // Pruned leaves of a window are fetched with it (their offsets stay real); the kernel never
      // reads them, and the window's contiguity is what the backend's run coalescing lives on.
      try {
        fetchSegmentRange(fetcher, offsets, 0, len, out);
      } catch (final RuntimeException fetchFailed) {
        throw new IllegalStateException(
            "Segment fetch failed for segment id " + segId + ": " + fetchFailed.getMessage(), fetchFailed);
      }
    }
    for (int i = 0; i < len; i++) {
      if (absent != null && absent[i]) {
        out[i] = null;
        continue;
      }
      byte[] segment = out[i];
      if (inlineBytes != null && inlineBytes[i] != null) {
        segment = inlineBytes[i];
        if (segment == RowGroupDirectory.DEFERRED_TAIL_SEGMENT) {
          final int leaf = leaves == null
              ? base + i
              : leaves[base + i];
          final RowGroupDirectory directory = directories.get(leaf);
          segment = fetcher.fetchTailSegment(indexNumber, directory.rowGroupId(), directory.descriptor(), segId);
        }
        out[i] = segment;
      }
      final int leaf = leaves == null
          ? base + i
          : leaves[base + i];
      if (segment == null) {
        throw new IllegalStateException("Fetch returned no segment " + segId + " for leaf " + leaf);
      }
      ProjectionIndexColumnSegmentCodec.verifyColumnSegment(directories.get(leaf).descriptor(), segment, segId,
          segKind);
    }
    return out;
  }

  /**
   * Decode {@code col}'s slices for a batch of leaves (addressed as in {@link #fetchLeafSegments}):
   * the BODY chain, plus the DICT chain for the string kinds. Every leaf of the batch is decoded;
   * pruning is the predicate view's business ({@link LeafColumnAccess#predicateSlice}).
   */
  private ColumnSlice[] decodeLeafSlices(final int col, final int @Nullable [] leaves, final int base, final int len,
      final ColumnSegmentFetcher fetcher, final @Nullable MemorySegment lanes) {
    if (!columnSliceable(col)) {
      throw new IllegalStateException("Column " + col + " is not sliceable");
    }
    final boolean string = columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET
        || columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT;
    final byte[][] bodies =
        fetchLeafSegments(leaves, base, len, ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col),
            ProjectionIndexColumnSegmentCodec.SEG_KIND_BODY, false, fetcher);
    final byte[][] dicts = string
        ? fetchLeafSegments(leaves, base, len, ProjectionIndexColumnSegmentCodec.dictColumnSegmentId(col),
            ProjectionIndexColumnSegmentCodec.SEG_KIND_DICT, true, fetcher)
        : null;
    final ColumnSlice[] decoded = new ColumnSlice[len];
    long laneBase = 0L;
    for (int i = 0; i < len; i++) {
      final int leaf = leaves == null
          ? base + i
          : leaves[base + i];
      final byte[] descriptor = directories.get(leaf).descriptor();
      final byte[] bodySeg = bodies[i];
      final byte[] dictSeg = dicts != null
          ? dicts[i]
          : null;
      decoded[i] = decodeLeafSlice(col, descriptor, bodySeg, dictSeg, lanes, laneBase);
      laneBase += (long) decoded[i].rowCount() * Long.BYTES;
    }
    return decoded;
  }

  /**
   * One leaf's slice of {@code col}, decoded by the column's kind: a long lane into {@code lanes} at
   * {@code laneBase}, a string set or a dictionary string from its BODY and DICT segments, anything
   * else from its BODY segment alone.
   */
  private ColumnSlice decodeLeafSlice(final int col, final byte[] descriptor, final byte[] bodySeg,
      final byte @Nullable [] dictSeg, final @Nullable MemorySegment lanes, final long laneBase) {
    if (columnLongLane(col)) {
      return ProjectionIndexColumnSegmentCodec.decodeBodySliceInto(descriptor, bodySeg, col,
          requireNonNull(lanes, "numeric leaf decode needs allocator memory"), laneBase);
    }
    if (columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_SET) {
      return ProjectionIndexColumnSegmentCodec.decodeStringSetSlice(descriptor, bodySeg, dictSeg, col);
    }
    if (columnKinds[col] == ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_DICT) {
      return ProjectionIndexColumnSegmentCodec.decodeStringSlice(descriptor, bodySeg, dictSeg, col);
    }
    return ProjectionIndexColumnSegmentCodec.decodeBodySlice(descriptor, bodySeg, col);
  }

  /** Bytes the long lanes of leaves {@code [base, base + len)} occupy back to back: eight per row. */
  private long laneBytes(final int base, final int len) {
    long rows = 0L;
    for (int leaf = base; leaf < base + len; leaf++) {
      rows += RowGroupDescriptor.rowCount(directories.get(leaf).descriptor());
    }
    return rows * Long.BYTES;
  }

  /**
   * {@link #decodeLeafSlices} for a long-lane column over the leaves {@code [base, base + len)}, the
   * values of every leaf written into {@code lanes} back to back in leaf order: each slice with rows
   * carries a {@link NumericLane} over its part and no heap value array. Presence words stay on the
   * heap, sixteen longs per full leaf, in the arrays {@code presence} has to spare.
   *
   * @param lanes at least {@link #laneBytes} bytes; the caller owns it and every lane handed out
   */
  // Sonar S3398: the lane form of the leaf decode above, kept beside it. Both read the directories
  // and the fetch path of the store.
  @SuppressWarnings("java:S3398")
  private ColumnSlice[] decodeLeafLanesInto(final int col, final int base, final int len,
      final ColumnSegmentFetcher fetcher, final MemorySegment lanes, final SparePresenceWords presence) {
    final byte[][] bodies =
        fetchLeafSegments(null, base, len, ProjectionIndexColumnSegmentCodec.bodyColumnSegmentId(col),
            ProjectionIndexColumnSegmentCodec.SEG_KIND_BODY, false, fetcher);
    final ColumnSlice[] decoded = new ColumnSlice[len];
    long laneBase = 0L;
    for (int i = 0; i < len; i++) {
      final byte[] descriptor = directories.get(base + i).descriptor();
      decoded[i] = ProjectionIndexColumnSegmentCodec.decodeBodySliceInto(descriptor, bodies[i], col, lanes, laneBase,
          presence.take());
      laneBase += (long) decoded[i].rowCount() * Long.BYTES;
    }
    return decoded;
  }

  /**
   * The presence-word arrays a windowed access took back from slices that left its cache, for the
   * leaves it decodes next. A slice's values live in a lane the access borrows per window; its
   * presence words are sixteen longs on the heap, because every kernel reads them as an array. Kept
   * here they are typed scratch of their one owner: single-threaded like the access, never more
   * arrays than the access caches leaves of one column, and gone with the access. Without it every
   * decoded leaf of every column would allocate one, 144 bytes each, pass after pass.
   *
   * <p>
   * {@link ProjectionIndexColumnSegmentCodec#decodeBodySliceInto} uses an array only for a leaf of
   * exactly its length and fills every word, so nothing of a previous slice reaches the next.
   */
  private static final class SparePresenceWords {
    private final long[][] spare;
    private int count;

    SparePresenceWords(final int capacity) {
      this.spare = new long[capacity][];
    }

    /** An array no reader holds any more, or {@code null} when none is spare. */
    long @Nullable [] take() {
      if (count == 0) {
        return null;
      }
      final long[] words = spare[--count];
      spare[count] = null;
      return words;
    }

    /** Take back the presence words of a slice that left its access's cache. */
    void give(final long[] words) {
      if (words.length > 0 && count < spare.length) {
        spare[count++] = words;
      }
    }

  }

  /** Decode the record keys of a batch of leaves (addressed as in {@link #fetchLeafSegments}). */
  private long[][] decodeLeafKeys(final int @Nullable [] leaves, final int base, final int len,
      final ColumnSegmentFetcher fetcher) {
    final byte[][] segments =
        fetchLeafSegments(leaves, base, len, ProjectionIndexColumnSegmentCodec.keysColumnSegmentId(),
            ProjectionIndexColumnSegmentCodec.SEG_KIND_KEYS, false, fetcher);
    final long[][] decoded = new long[len][];
    for (int i = 0; i < len; i++) {
      final int leaf = leaves == null
          ? base + i
          : leaves[base + i];
      decoded[i] = ProjectionIndexColumnSegmentCodec.decodeKeysSlice(directories.get(leaf).descriptor(), segments[i]);
    }
    return decoded;
  }

  /** See {@link #leafSetAccess}. */
  private final class LeafSetAccess implements LeafColumnAccess {
    private final ColumnSegmentFetcher fetcher;
    private final long @Nullable [] keepWords;
    private final int[] leaves;
    private final int from;
    private final int to;
    /** The store's retained slices per column at construction ({@code null} where not resident). */
    private final ColumnSlice[][] retained;
    private final long @Nullable [][] retainedKeys;
    /**
     * Per column, the set's decoded slices aligned to {@code leaves[from..to)}; built on first touch.
     */
    private final ColumnSlice[][] decoded = new ColumnSlice[columnKinds.length][];
    private long @Nullable [][] decodedKeys;
    private final ScratchLease[] laneLeases = new ScratchLease[columnKinds.length];

    LeafSetAccess(final ColumnSegmentFetcher fetcher, final long @Nullable [] keepWords, final int[] leaves,
        final int from, final int to) {
      this.fetcher = fetcher;
      this.keepWords = keepWords;
      this.leaves = leaves;
      this.from = from;
      this.to = to;
      this.retained = columns;
      this.retainedKeys = recordKeySlices;
    }

    @Override
    public boolean windowed() {
      return true;
    }

    private int position(final int leaf) {
      final int pos = Arrays.binarySearch(leaves, from, to, leaf);
      if (pos < 0) {
        throw new IllegalArgumentException("leaf " + leaf + " is not in this access's set");
      }
      return pos - from;
    }

    // Sonar S1181: an Error must not leak what is rolled back here, which no collector frees. The
    // failure is rethrown.
    @SuppressWarnings("java:S1181")
    @Override
    public ColumnSlice slice(final int col, final int leaf) {
      final ColumnSlice[] resident = retained[col];
      if (resident != null) {
        return resident[leaf];
      }
      ColumnSlice[] set = decoded[col];
      if (set == null) {
        ScratchLease lease = null;
        if (columnLongLane(col)) {
          long bytes = 0L;
          for (int pos = from; pos < to; pos++) {
            bytes += (long) rowCount(leaves[pos]) * Long.BYTES;
          }
          lease = ScratchLease.of(Math.max(1L, bytes), ScratchUse.PROJECTION);
        }
        try {
          set = decodeLeafSlices(col, leaves, from, to - from, fetcher, lease == null
              ? null
              : lease.segment());
          laneLeases[col] = lease;
          decoded[col] = set;
        } catch (final RuntimeException | Error failure) {
          if (lease != null) {
            lease.close();
          }
          throw failure;
        }
      }
      return set[position(leaf)];
    }

    @Override
    public ColumnSlice predicateSlice(final int col, final int leaf) {
      if (keepWords != null && (keepWords[leaf >>> 6] & 1L << (leaf & 63)) == 0L) {
        return PRUNED_SLICE;
      }
      if (col == KEYS_COLUMN) {
        return recordKeySlice(recordKeys(leaf));
      }
      return slice(col, leaf);
    }

    @Override
    public long[] recordKeys(final int leaf) {
      if (retainedKeys != null) {
        return retainedKeys[leaf];
      }
      long[][] set = decodedKeys;
      if (set == null) {
        set = decodeLeafKeys(leaves, from, to - from, fetcher);
        decodedKeys = set;
      }
      return set[position(leaf)];
    }

    // Sonar S1181: an Error must not leak what is released here, which no collector frees. The first
    // failure is rethrown with later ones attached.
    @SuppressWarnings("java:S1181")
    @Override
    public void close() {
      Throwable failure = null;
      for (int col = 0; col < laneLeases.length; col++) {
        final ScratchLease lease = laneLeases[col];
        laneLeases[col] = null;
        decoded[col] = null;
        if (lease != null) {
          try {
            lease.close();
          } catch (final Throwable cleanup) {
            failure = retainCleanupFailure(failure, cleanup);
          }
        }
      }
      decodedKeys = null;
      rethrowCleanupFailure(failure);
    }
  }

  private final class ResidentLeafAccess implements LeafColumnAccess {
    private final ColumnSegmentFetcher fetcher;
    private final long @Nullable [] keepWords;
    private final ColumnSlice[][] byColumn = new ColumnSlice[columnKinds.length][];
    private final ColumnSlice[][] byPredicateColumn = new ColumnSlice[columnKinds.length][];
    private long @Nullable [][] keys;

    ResidentLeafAccess(final ColumnSegmentFetcher fetcher, final long @Nullable [] keepWords) {
      this.fetcher = fetcher;
      this.keepWords = keepWords;
    }

    @Override
    public ColumnSlice slice(final int col, final int leaf) {
      ColumnSlice[] slices = byColumn[col];
      if (slices == null) {
        slices = column(col, fetcher);
        byColumn[col] = slices;
      }
      return slices[leaf];
    }

    @Override
    public ColumnSlice predicateSlice(final int col, final int leaf) {
      if (col == KEYS_COLUMN) {
        if (keepWords != null && (keepWords[leaf >>> 6] & 1L << (leaf & 63)) == 0L) {
          return PRUNED_SLICE;
        }
        return recordKeySlice(recordKeys(leaf));
      }
      if (keepWords == null) {
        return slice(col, leaf);
      }
      ColumnSlice[] slices = byPredicateColumn[col];
      if (slices == null) {
        slices = columnMaskedView(col, fetcher, keepWords);
        byPredicateColumn[col] = slices;
      }
      return slices[leaf];
    }

    @Override
    public long[] recordKeys(final int leaf) {
      long[][] k = keys;
      if (k == null) {
        k = ProjectionColumnStore.this.recordKeysMasked(fetcher, keepWords);
        keys = k;
      }
      return k[leaf];
    }

    @Override
    public boolean windowed() {
      return false;
    }
  }

  private final class WindowedLeafAccess implements LeafColumnAccess {
    /**
     * Decoded leaves kept per column, LRU. A miss decodes the leaf's whole window (sequential scans
     * then touch each window once), and the capacity is well above a top-k heap's size plus a window,
     * so the heap comparisons that resolve OTHER leaves' entries hit the cache instead of re-decoding a
     * window per comparison — the pathology that made a 100M sorted scan slower than the interpreter.
     */
    static final int DEFAULT_LEAVES_PER_COLUMN = 512;
    private final int cacheLeaves;
    private final ColumnSegmentFetcher fetcher;
    private final long @Nullable [] keepWords;
    private final int windowLeaves;
    private final int leafCount = directories.size();
    @SuppressWarnings("unchecked")
    private final Int2ObjectLinkedOpenHashMap<ColumnSlice>[] leafCache =
        new Int2ObjectLinkedOpenHashMap[columnKinds.length];
    private final Int2ObjectLinkedOpenHashMap<long[]> keyCache = new Int2ObjectLinkedOpenHashMap<>();

    /**
     * The borrowed lane buffers of the windows that still have a slice in the cache, by the segment the
     * slices' lanes name.
     */
    private final Reference2ObjectOpenHashMap<MemorySegment, WindowLanes> windowLanes;

    /**
     * The presence words of evicted slices, for the leaves decoded next; used with borrowed lanes only.
     */
    private final SparePresenceWords sparePresence;

    /** One window's lanes of one column: the borrow, and how many cached slices still read it. */
    private static final class WindowLanes {
      private final ScratchLease lease;
      private int cachedSlices;

      WindowLanes(final ScratchLease lease, final int cachedSlices) {
        this.lease = lease;
        this.cachedSlices = cachedSlices;
      }
    }

    WindowedLeafAccess(final ColumnSegmentFetcher fetcher, final long @Nullable [] keepWords, final int windowLeaves,
        final int cacheLeaves) {
      if (windowLeaves <= 0) {
        throw new IllegalArgumentException("windowLeaves must be positive: " + windowLeaves);
      }
      if (cacheLeaves < windowLeaves) {
        throw new IllegalArgumentException("cacheLeaves " + cacheLeaves + " below one window of " + windowLeaves);
      }
      this.fetcher = fetcher;
      this.keepWords = keepWords;
      this.windowLeaves = windowLeaves;
      this.cacheLeaves = cacheLeaves;
      this.windowLanes = new Reference2ObjectOpenHashMap<>();
      this.sparePresence = new SparePresenceWords(cacheLeaves);
    }

    @Override
    public boolean windowed() {
      return true;
    }

    private boolean pruned(final int leaf) {
      return keepWords != null && (keepWords[leaf >>> 6] & 1L << (leaf & 63)) == 0L;
    }

    @Override
    public ColumnSlice predicateSlice(final int col, final int leaf) {
      if (leaf >= 0 && leaf < leafCount && pruned(leaf)) {
        return PRUNED_SLICE;
      }
      if (col == KEYS_COLUMN) {
        return recordKeySlice(recordKeys(leaf));
      }
      return slice(col, leaf);
    }

    @Override
    public ColumnSlice slice(final int col, final int leaf) {
      if (leaf < 0 || leaf >= leafCount) {
        throw new IndexOutOfBoundsException("leaf " + leaf + " of " + leafCount);
      }
      if (!columnSliceable(col)) {
        throw new IllegalStateException("Column " + col + " is not sliceable");
      }
      Int2ObjectLinkedOpenHashMap<ColumnSlice> cache = leafCache[col];
      if (cache == null) {
        cache = new Int2ObjectLinkedOpenHashMap<>(cacheLeaves * 2);
        leafCache[col] = cache;
      }
      final ColumnSlice hit = cache.getAndMoveToLast(leaf);
      if (hit != null) {
        return hit;
      }
      final int window = leaf / windowLeaves;
      final ColumnSlice[] decoded = decodeWindow(col, window);
      final int from = window * windowLeaves;
      for (int i = 0; i < decoded.length; i++) {
        // A window decoded again while some of its leaves were still cached replaces their slices.
        leftCache(cache.putAndMoveToLast(from + i, decoded[i]));
      }
      while (cache.size() > cacheLeaves) {
        // Leaving the cache is a slice's death under the windowed contract.
        leftCache(cache.removeFirst());
      }
      return decoded[leaf - from];
    }

    /**
     * A slice left the cache. When it was the last cached slice of its window's borrowed lanes, the
     * buffer goes back to the allocator: nothing may read those lanes any more.
     */
    private void leftCache(final @Nullable ColumnSlice slice) {
      if (slice == null) {
        return;
      }
      final NumericLane lane = slice.lane();
      if (lane == null) {
        return;
      }
      // The slice was decoded by this access and nothing reads it any more: its presence words serve
      // a leaf decoded next.
      sparePresence.give(slice.presenceWords());
      final WindowLanes lanes = windowLanes.get(lane.segment());
      if (lanes != null && --lanes.cachedSlices == 0) {
        windowLanes.remove(lane.segment());
        lanes.lease.close();
      }
    }

    // Sonar S1181: an Error must not leak what is rolled back here, which no collector frees. The
    // failure is rethrown.
    @SuppressWarnings("java:S1181")
    private ColumnSlice[] decodeWindow(final int col, final int window) {
      final int from = window * windowLeaves;
      final int len = Math.min(from + windowLeaves, leafCount) - from;
      if (!ProjectionIndexColumnSegmentCodec.bodyLongLane(columnKinds[col])) {
        return decodeLeafSlices(col, null, from, len, fetcher, null);
      }
      final long bytes = laneBytes(from, len);
      if (bytes == 0L) {
        return decodeLeafSlices(col, null, from, len, fetcher, MemorySegment.NULL);
      }
      // One buffer for the window's lanes of this column, borrowed until its last slice is evicted.
      final ScratchLease lease = ScratchLease.of(bytes, ScratchUse.PROJECTION);
      try {
        final ColumnSlice[] decoded = decodeLeafLanesInto(col, from, len, fetcher, lease.segment(), sparePresence);
        int withLane = 0;
        for (final ColumnSlice slice : decoded) {
          if (slice.lane() != null) {
            withLane++;
          }
        }
        if (withLane == 0) {
          lease.close();
        } else {
          windowLanes.put(lease.segment(), new WindowLanes(lease, withLane));
        }
        return decoded;
      } catch (final Throwable failure) {
        // A segment that fails to fetch, verify or decode: no slice of this window was handed out.
        lease.close();
        throw failure;
      }
    }

    // Sonar S1181: an Error must not leak what is released here, which no collector frees. The first
    // failure is rethrown with later ones attached.
    @SuppressWarnings("java:S1181")
    @Override
    public void close() {
      for (final Int2ObjectLinkedOpenHashMap<ColumnSlice> cache : leafCache) {
        if (cache != null) {
          cache.clear();
        }
      }
      keyCache.clear();
      Throwable failure = null;
      for (final WindowLanes lanes : windowLanes.values()) {
        try {
          lanes.lease.close();
        } catch (final Throwable cleanup) {
          failure = retainCleanupFailure(failure, cleanup);
        }
      }
      windowLanes.clear();
      rethrowCleanupFailure(failure);
    }

    @Override
    public long[] recordKeys(final int leaf) {
      if (leaf < 0 || leaf >= leafCount) {
        throw new IndexOutOfBoundsException("leaf " + leaf + " of " + leafCount);
      }
      final long[] hit = keyCache.getAndMoveToLast(leaf);
      if (hit != null) {
        return hit;
      }
      final int window = leaf / windowLeaves;
      final int from = window * windowLeaves;
      final int to = Math.min(from + windowLeaves, leafCount);
      final long[][] decoded = decodeLeafKeys(null, from, to - from, fetcher);
      for (int i = from; i < to; i++) {
        keyCache.putAndMoveToLast(i, decoded[i - from]);
      }
      while (keyCache.size() > cacheLeaves) {
        keyCache.removeFirst();
      }
      return decoded[leaf - from];
    }
  }

  private static int[] storedColumns(final int[] columns, final int storedColumns) {
    int[] stored = columns;
    if (storedColumns != columns.length) {
      stored = new int[storedColumns];
      int at = 0;
      for (final int col : columns) {
        if (col != KEYS_COLUMN) {
          stored[at++] = col;
        }
      }
    }
    return stored;
  }

  private long incrementalRouteFillBytes(final int col, final int identityColumn) {
    if (col == identityColumn) {
      return columnIdentityFilled(col)
          ? 0L
          : incrementalFillBytes(col, projectedColumnIdentityFillBytes(col));
    }
    return incrementalFillBytes(col, projectedColumnFillBytes(col));
  }

}
