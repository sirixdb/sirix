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

package io.sirix.index.hot.page;

import io.sirix.page.OlderFragmentChecksums;
import io.sirix.page.OverflowPage;
import io.sirix.page.PageReference;
import io.sirix.cache.CacheablePage;
import io.sirix.cache.CompactImagePool;
import io.sirix.cache.FrameReusedException;
import io.sirix.settings.VersioningType;
import io.sirix.exception.SirixIOException;
import io.sirix.io.PageHasher;
import io.sirix.io.Writer;
import io.sirix.node.LE;
import io.sirix.node.SegmentAccess;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.settings.Constants;
import io.sirix.cache.Allocators;
import io.sirix.index.hot.DiscriminativeBitComputer;
import io.sirix.index.hot.HOTIncrementalInsert;
import io.sirix.index.hot.NodeReferencesSerializer;
import io.sirix.index.hot.PathKeySerializer;
import io.sirix.index.hot.PostingDeltas;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.MemorySegmentAllocator;
import io.sirix.index.IndexType;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.interfaces.KeyValuePage;
import io.sirix.settings.DiagnosticSettings;
import io.sirix.utils.NativeVectors;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.ShortVector;
import jdk.incubator.vector.VectorMask;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorSpecies;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.IntConsumer;

/**
 * HOT (Height Optimized Trie) leaf page for cache-friendly secondary indexes.
 * 
 * <p>
 * Stores sorted key-value entries with off-heap MemorySegment storage. Implements KeyValuePage for
 * versioning compatibility with existing infrastructure.
 * </p>
 * 
 * <p>
 * <b>Key Features:</b>
 * </p>
 * <ul>
 * <li>Off-heap storage via MemorySegment (zero-copy deserialization)</li>
 * <li>Sorted entries for O(log n) binary search within page</li>
 * <li>Guard-based lifetime management (LeanStore/Umbra pattern)</li>
 * <li>No sibling pointers (COW-compatible)</li>
 * <li>SIMD-optimized key comparison via MemorySegment.mismatch()</li>
 * </ul>
 * 
 * <p>
 * The two memory layouts, ordinary slots and stored sections, and their copy ownership are
 * documented in {@code docs/HOT_INDEX_SPECIFICATION.md}, sections 3.2 and 3.4.
 * </p>
 * 
 * @author Johannes Lichtenberger
 * @see KeyValuePage
 * @see HOTIndirectPage
 */
public final class HOTLeafPage implements KeyValuePage<DataRecord>, CacheablePage {

  /** Sentinel value for "not found" in binary search. */
  public static final int NOT_FOUND = -1;

  /** Immutable read-fragment policy: never lazily publish a routing index on a shared image. */
  private final boolean binarySearchOnly;
  private final @Nullable HOTLeafBody packedBody;

  /** Default page size for off-heap allocation (64KB). */
  public static final int DEFAULT_SIZE = 64 * 1024;

  /** The longest value that fits a page of its own, beside the two length fields of its entry. */
  public static final int MAX_STORABLE_VALUE_LENGTH = DEFAULT_SIZE - 2 * Short.BYTES;

  /**
   * Page-envelope flag bit: this leaf serializes a trailing overflow-page-reference section (the side
   * map of {@link OverflowPage} references keyed by {@link #overflowPageRefKey(long, int)} — a
   * generic leaf-page facility used by projection segments and referenced posting chunks).
   */
  public static final byte FLAG_OVERFLOW_PAGE_REFS = 0x01;

  /** Every envelope flag of a stored leaf; behind {@code 0x40} its checksum list stands (FMT-249). */
  public static final byte ENVELOPE_FLAGS = FLAG_OVERFLOW_PAGE_REFS | OlderFragmentChecksums.FLAG;

  /** Maximum sub-id in a side-map composite key (occupies the low 16 bits). */
  public static final int MAX_OVERFLOW_PAGE_REF_SUB_ID = 0xFFFF;

  /**
   * THE side-map key convention, in one place so the writer and the decoder
   * ({@link #moveOverflowPageRefsAfterSplit}) cannot drift: a side-map entry's key is
   * {@code (ownerSlotKey << 16) | subId}. For projection entries, {@code ownerSlotKey}'s
   * {@code PathKeySerializer} encoding is the owning slot's stored key bytes. Posting entries use
   * {@link PostingDeltas#referenceKey} and route by {@link #findReferencedPostingOwner} instead.
   * Validates both halves — a truncated owner key would collide two distinct owners and mis-route
   * refs after splits (sign-extended {@code >> 16} recovery), so it fails loudly here instead.
   *
   * <p>
   * The sub-id occupies 16 bits (was 8): the projection index encodes a column's segment id here, and
   * 8 bits capped it at 84 columns ({@code (255-2)/3}). 16 bits lifts that to ~21,844 (see
   * {@code RowGroupDescriptor.MAX_COLUMNS}). The trade is owner-slot headroom — |ownerSlotKey| must
   * now be {@code < 2^47} instead of {@code 2^55} — still ~1.4e14 slot keys, far beyond any row-group
   * count.
   * </p>
   *
   * @throws IllegalArgumentException when {@code subId} is outside [0, 65535] or {@code ownerSlotKey}
   *         does not survive the {@code << 16 >> 16} round-trip (|ownerSlotKey| ≥ 2^47)
   */
  public static long overflowPageRefKey(final long ownerSlotKey, final int subId) {
    if (subId < 0 || subId > MAX_OVERFLOW_PAGE_REF_SUB_ID) {
      throw new IllegalArgumentException("subId must be in [0, " + MAX_OVERFLOW_PAGE_REF_SUB_ID + "]: " + subId);
    }
    if ((ownerSlotKey << 16) >> 16 != ownerSlotKey) {
      throw new IllegalArgumentException("ownerSlotKey out of range for the side-map composite encoding"
          + " (|ownerSlotKey| must be < 2^47): " + ownerSlotKey);
    }
    return (ownerSlotKey << 16) | subId;
  }

  /**
   * Inverse of {@link #overflowPageRefKey}; a posting reference's high field is a hash, not a slot.
   */
  public static long overflowPageRefOwnerSlot(final long refKey) {
    return refKey >> 16;
  }

  /** Maximum entries per page before split. */
  public static final int MAX_ENTRIES = 512;

  /** Maximum entries for PEXT fast-path (SparsePartialKeys / SIMD equality limit). */
  private static final int PEXT_MAX_ENTRIES = 32;

  /** Conservative fixed on-heap footprint charged by the bounded HOT page cache. */
  private static final long ESTIMATED_FIXED_HEAP_BYTES = 4L * 1024L;

  /**
   * Conservative retained heap charge for one side-map key/reference pair. Covers an uncompressed-oop
   * {@link PageReference} plus this fastutil map's key/value-table capacity immediately after a
   * resize; cache accounting must not depend on CompressedOops being enabled.
   */
  private static final long ESTIMATED_SIDE_REFERENCE_HEAP_BYTES = 144L;

  /** Upper bound for a non-empty array header plus its final alignment padding. */
  private static final long ESTIMATED_ARRAY_OVERHEAD_BYTES = 24L;

  /** Maximum length for keys and values — must fit in an unsigned short (2 bytes). */
  private static final int MAX_KEY_VALUE_LENGTH = 0xFFFF;

  /** Empty prefix constant. */
  private static final byte[] EMPTY_PREFIX = new byte[0];
  private static final char[] NO_SLOT_OFFSETS = new char[0];

  /**
   * Narrow a slot start to the in-memory u16 directory. Slot memory never exceeds
   * {@link #DEFAULT_SIZE} bytes and every slot holds at least its two length headers, so every valid
   * start fits; refuse anything else loudly instead of truncating it.
   */
  static char slotStart(final int offset) {
    if ((offset & ~0xFFFF) != 0) {
      throw new IllegalStateException("HOT slot start " + offset + " does not fit the u16 directory");
    }
    return (char) offset;
  }

  /**
   * Unaligned short layout for zero-copy deserialization. When slotMemory is a slice, it may not be
   * 2-byte aligned.
   */
  private static final ValueLayout.OfShort JAVA_SHORT_UNALIGNED = LE.SHORT;

  private static final boolean READ_WORK_DIAG = Boolean.getBoolean("sirix.hot.mergeDiag");
  private static final LongAdder SUFFIX_PROBE_READS = new LongAdder();
  private static final LongAdder PACKED_COMPARISON_READS = new LongAdder();
  private static final LongAdder CHECKED_WORD_LOADS = new LongAdder();
  private static final LongAdder SIDE_REFERENCE_READS = new LongAdder();
  private static final LongAdder RAW_CANDIDATE_READS = new LongAdder();
  private static final LongAdder SEARCH_KEY_WORD_READS = new LongAdder();

  /** Full words read from the search key by raw binary search, including its reused leading word. */
  static long searchKeyWordReads() {
    return SEARCH_KEY_WORD_READS.sum();
  }

  /** Word and residual-byte loads used to verify routing candidates in raw leaves. */
  static long rawCandidateReads() {
    return RAW_CANDIDATE_READS.sum();
  }

  /**
   * Suffix lanes inspected by segment-backed binary search, including compact images: one lane per
   * word or residual-byte load, excluding fixed slot-length headers. An ordinary leaf's successful
   * PEXT candidate checks do not contribute, a packed leaf's count their suffix loads; a PEXT miss
   * can fall back to counted binary search.
   */
  public static long suffixProbeReads() {
    return SUFFIX_PROBE_READS.sum();
  }

  static void countSuffixProbe() {
    if (READ_WORK_DIAG) {
      SUFFIX_PROBE_READS.increment();
    }
  }

  /** Counts one word of a packed leaf's suffix, for the search or for a comparison outside one. */
  static void countSuffixRead(final boolean searching) {
    if (READ_WORK_DIAG) {
      (searching
          ? SUFFIX_PROBE_READS
          : PACKED_COMPARISON_READS).increment();
    }
  }

  static void countSuffixProbes(final int probes) {
    if (READ_WORK_DIAG) {
      SUFFIX_PROBE_READS.add(probes);
    }
  }

  /**
   * Suffix words of packed leaves compared outside a search: with the bounds of a scan, or with the
   * first and the last key of a leaf before a put.
   */
  public static long packedComparisonReads() {
    return PACKED_COMPARISON_READS.sum();
  }

  /**
   * Words of the sections of stored leaves that were read with a check of each byte's place instead
   * of one load: the last words of the memory a leaf lies in, and nothing else (FMT-236).
   */
  public static long checkedWordLoads() {
    return CHECKED_WORD_LOADS.sum();
  }

  static void countCheckedWordLoad() {
    if (READ_WORK_DIAG) {
      CHECKED_WORD_LOADS.increment();
    }
  }

  /** Overflow-reference map probes, including misses. */
  public static long sideReferenceReads() {
    return SIDE_REFERENCE_READS.sum();
  }

  /**
   * The on-heap counterpart of {@link SegmentAccess#getLongBE(MemorySegment, long)}: reads eight
   * bytes of a probe key as one big-endian {@code long}, so a key comparison can consume both sides a
   * word at a time.
   *
   * <p>
   * HFT: this compiles to a single unaligned load plus a byte swap. The hand-rolled alternative —
   * eight {@code &0xFF} loads shifted and or-ed together — is what the suffix comparator used to do,
   * and C2 does not reliably fold that idiom back into one load, so it cost eight bounds-checked
   * array reads per word on the hottest loop in a point lookup.
   */
  private static final VarHandle BYTE_ARRAY_LONG_BE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

  /**
   * {@link #valueRef} sentinel for a slot that does not address a readable value. Chosen as
   * {@code -1L} so that {@link #refLength}, which is just the handle's low word, already reports the
   * {@code -1} length a caller would otherwise have to special-case.
   */
  public static final long NO_VALUE_REF = -1L;

  /**
   * Thread-local scratch buffer for compact() to avoid 2*n byte[] allocations. Sized to DEFAULT_SIZE
   * (64KB) to handle worst-case full page.
   */
  private static final ThreadLocal<byte[]> COMPACT_SCRATCH = ThreadLocal.withInitial(() -> new byte[DEFAULT_SIZE]);

  /**
   * Disjoint from {@link #COMPACT_SCRATCH}: a growing packed merge may have to compact the page after
   * its result has been written here, so sharing the arrays would destroy the pending replacement.
   */
  private static final ThreadLocal<byte[]> PACKED_MERGE_SCRATCH =
      ThreadLocal.withInitial(() -> new byte[NodeReferencesSerializer.MAX_PACKED_PAYLOAD_LENGTH]);

  /**
   * Rare defensive fallback if an internal caller ever supplies {@link #COMPACT_SCRATCH} as input.
   */
  private static final ThreadLocal<byte[]> COMPACT_ALIAS_SCRATCH =
      ThreadLocal.withInitial(() -> new byte[DEFAULT_SIZE]);

  /**
   * Stages relocated slot offsets until a compacting replacement has copied every byte successfully.
   */
  @SuppressWarnings("java:S5164") // Fixed 512-entry owned array; reuse avoids per-compaction allocation.
  private static final ThreadLocal<char[]> COMPACT_OFFSETS_SCRATCH =
      ThreadLocal.withInitial(() -> new char[MAX_ENTRIES]);

  // ===== SIMD species for PEXT equality search =====
  private static final VectorSpecies<Byte> BYTE_SPECIES = ByteVector.SPECIES_256;
  private static final VectorSpecies<Short> SHORT_SPECIES = ShortVector.SPECIES_256;
  private static final VectorSpecies<Integer> INT_SPECIES = IntVector.SPECIES_256;
  // Wider-than-preferred vectors use allocating software fallbacks on narrow-vector runtimes.
  private static final boolean SIMD_256_SUPPORTED = NativeVectors.WIDTH_256;

  // ===== Page identity =====
  private final long recordPageKey;
  private final int revision;
  private final IndexType indexType;

  // ===== Off-heap storage =====
  // slotMemory stores entries as [u16 suffixLen][suffix bytes][u16 valueLen][value bytes]
  // where suffix = fullKey[commonPrefixLen..]. Full key = commonPrefix + suffix.
  private MemorySegment slotMemory;
  private Runnable releaser;
  /**
   * Per-entry offsets for ordinary slots: MAX_ENTRIES long for every writable leaf, empty for a
   * stored leaf, which reads its sections through {@link #packedBody}.
   */
  private final char[] slotOffsets;
  private int entryCount;
  private int usedSlotMemorySize;

  // ===== Prefix compression =====
  // All keys in this leaf share commonPrefix. Entries store only the suffix.
  // Prefix is established on first insert and may shrink (rare) when a key with
  // shorter LCP arrives before the trie has a discriminative bit at that position.
  private byte[] commonPrefix;
  private int commonPrefixLen;

  // ===== PEXT routing within leaf (decoded leaves with 16–32 entries) =====
  // Discriminative bits over suffixes using single-mask layout (BE word, matches HOTIndirectPage).
  // Dense partial key = Long.compress(loadSuffixWordBE(suffix, discBytePos), discBitMask).
  // SIMD equality search finds entries with matching partial key; verify with full suffix comparison.
  private int discBytePos; // Starting byte position in suffix for disc bits
  private long discBitMask; // 64-bit PEXT mask over suffix bytes (BE word layout)
  private byte discBitCount; // Long.bitCount(discBitMask), 1 to 32; 0 while there is no current PEXT index
  private byte[] densePKBytes; // Dense partial keys per entry (for ≤8 disc bits)
  private short[] densePKShorts; // Dense partial keys per entry (for 9-16 disc bits)
  private int[] densePKInts; // Dense partial keys per entry (for 17-32 disc bits)

  // ===== Guard-based lifetime management (LeanStore/Umbra pattern) =====
  // Note: For production, consider using @Contended annotation to avoid false sharing
  // Padding fields prevent false sharing on guardCount AtomicInteger
  @SuppressWarnings("unused")
  private long p1, p2, p3, p4, p5, p6, p7; // Cache line padding (56 bytes before)
  private final AtomicInteger guardCount = new AtomicInteger(0);
  @SuppressWarnings("unused")
  private long p8, p9, p10, p11, p12, p13, p14; // Cache line padding (56 bytes after)
  private final AtomicBoolean closed = new AtomicBoolean(false);
  private volatile boolean isOrphaned = false;

  // ===== Version for detecting page reuse =====
  private final AtomicInteger version = new AtomicInteger(0);
  private volatile boolean hot = false;

  // ===== Page references for overflow entries =====
  /**
   * Assigned at construction and replaced at most once, by {@link #readSideReferences(long[], int)}
   * on an unpublished decoded image, with a map already sized for its trailer. After publication the
   * reference never changes and every access runs under the side-reference lifecycle.
   */
  private SideReferenceMap pageReferences;

  private static final int SIDE_REFERENCES_ACTIVE = 0;
  private static final int SIDE_REFERENCES_RETIRED = 1;
  private static final int SIDE_REFERENCES_RELEASING = 2;
  private static final int SIDE_REFERENCES_RELEASED = 3;

  /**
   * Allocation-free ownership handle for a frame acquired by this page.
   *
   * <p>
   * The handle itself is constructed <em>before</em> the allocator is entered. Once a native frame
   * has been acquired, {@link #bind(MemorySegment)} and {@link #run()} perform no Java-heap
   * allocation. This matters both in the constructor and in the zero-copy-to-mutable transition: an
   * {@link OutOfMemoryError} while creating a capturing lambda must never strand a frame or leave
   * {@link #slotMemory} paired with the preceding frame's releaser.
   * </p>
   */
  private static final class AllocatorSegmentReleaser implements Runnable {
    private final MemorySegmentAllocator allocator;
    private @Nullable MemorySegment segment;
    private boolean released;

    private AllocatorSegmentReleaser(final MemorySegmentAllocator allocator) {
      this.allocator = Objects.requireNonNull(allocator);
    }

    private void bind(final MemorySegment segment) {
      assert this.segment == null && !released : "HOT leaf frame ownership is already bound";
      this.segment = segment;
    }

    @Override
    public synchronized void run() {
      if (released) {
        return;
      }
      released = true;
      final MemorySegment ownedSegment = segment;
      segment = null;
      if (ownedSegment != null) {
        allocator.release(ownedSegment);
      }
    }
  }

  /** Readers already inside the side map when eviction retires it. */
  private final AtomicInteger sideReferenceReaders = new AtomicInteger();

  /** ACTIVE -> RETIRED -> RELEASING -> RELEASED; retirement prevents any new map access. */
  private final AtomicInteger sideReferenceLifecycle = new AtomicInteger(SIDE_REFERENCES_ACTIVE);

  /**
   * Side references a leaf is made for. Few leaves have any, and every commit makes some leaves for
   * each page it changes; the table grows past it on demand.
   */
  private static final int SIDE_REFERENCE_CAPACITY = 2;

  /** Fastutil table scan with no values-view, iterator, list, or lambda allocation per epoch. */
  private static final class SideReferenceMap extends Long2ObjectOpenHashMap<PageReference> {
    SideReferenceMap(final int expected) {
      super(expected);
    }

    void fixupIds(final long databaseId, final long resourceId) {
      final Object[] values = value;
      for (int slot = 0; slot <= n; slot++) {
        final PageReference reference = (PageReference) values[slot];
        if (reference != null) {
          reference.setDatabaseId(databaseId).setResourceId(resourceId);
        }
      }
    }

    boolean allDurableAndUnclaimed() {
      // fastutil's generic backing table is allocated as Object[]. Keep that runtime type and
      // cast occupied elements individually; reading it as PageReference[] causes a CCE.
      final Object[] values = value;
      if (containsNullKey) {
        final PageReference zeroKeyReference = (PageReference) values[n];
        if (zeroKeyReference == null || !zeroKeyReference.refreshesToUnclaimedDurableReference()) {
          return false;
        }
      }
      for (int position = n; position-- != 0;) {
        if (key[position] != 0L) {
          final PageReference reference = (PageReference) values[position];
          if (reference == null || !reference.refreshesToUnclaimedDurableReference()) {
            return false;
          }
        }
      }
      return true;
    }

    /**
     * Whether every entry has the shallow, key-only shape admitted to the bounded HOT leaf cache. This
     * is deliberately a raw, non-mutating check: a completed transaction-log handle must have been
     * materialized and dropped before cache admission.
     */
    boolean allCanonicalCacheReferences() {
      // fastutil's generic backing table is allocated as Object[]. Keep that runtime type and
      // cast occupied elements individually; reading it as PageReference[] causes a CCE.
      final Object[] values = value;
      if (containsNullKey && !isCanonicalCacheReference((PageReference) values[n])) {
        return false;
      }
      for (int position = n; position-- != 0;) {
        if (key[position] != 0L && !isCanonicalCacheReference((PageReference) values[position])) {
          return false;
        }
      }
      return true;
    }

    private static boolean isCanonicalCacheReference(final @Nullable PageReference reference) {
      return reference != null && reference.isRawCanonicalHOTCacheReference();
    }

    /** Copy every occupied primitive key into caller-owned scratch without creating a key-set view. */
    int copyKeysInto(final long[] destination) {
      Objects.requireNonNull(destination);
      final int expected = size();
      if (destination.length < expected) {
        throw new IllegalArgumentException(
            "destination length " + destination.length + " is smaller than side-reference count " + expected);
      }

      int output = 0;
      if (containsNullKey) {
        destination[output++] = 0L;
      }
      for (int position = n; position-- != 0;) {
        final long candidate = key[position];
        if (candidate != 0L) {
          destination[output++] = candidate;
        }
      }
      return output;
    }

    /** Number of table slots excluding the null-key slot, i.e. fastutil's {@code n}. */
    int tableCapacity() {
      return n;
    }

    /** Sever retained page references and release the expanded hash-table arrays after teardown. */
    void releaseRetainedReferences() {
      clear();
      trim();
    }

    void commitReferences(final StorageEngineWriter pageWriteTrx) {
      if (isEmpty()) {
        return;
      }
      final long[] keys = keySet().toLongArray();
      Arrays.sort(keys);
      for (final long referenceKey : keys) {
        commitReference(pageWriteTrx, get(referenceKey));
      }
    }

    private static void commitReference(final StorageEngineWriter pageWriteTrx, final PageReference reference) {
      if (!(reference.getPage() == null && reference.getKey() == Constants.NULL_ID_LONG
          && reference.getLogKey() == Constants.NULL_ID_INT)) {
        pageWriteTrx.commit(reference);
      }
    }
  }

  // ===== Slot-granular CoW state (mirrors KeyValueLeafPage.preservationBitmap) =====
  // Each bit at position i in dirtyBitmap tracks whether entry index i has been mutated since
  // copy(). 8 longs cover MAX_ENTRIES = 512 indices. Insert/delete shift the bitmap with the
  // same arraycopy direction/length as slotOffsets so bits track entries by INDEX within the
  // leaf's lifetime; cross-revision merge happens by KEY in combineHOTLeafPages, not by index.
  private static final int DIRTY_BITMAP_WORDS = MAX_ENTRIES >>> 6;
  /** Empty for a stored leaf: it is never changed, so none of its entries can be marked. */
  private final long[] dirtyBitmap;

  /** Where a fragment merge expects the next key of the older fragment; checked before it is used. */
  private short nextFill;
  private static final long[] NO_DIRTY_WORDS = new long[0];
  private static final int NO_ROOM = -1;

  // Reference to the complete page from which non-dirty entries can be lazily materialized at
  // serialize-time when SLIDING_SNAPSHOT (or other strategies) require a full-fragment emit.
  // copy() sets this on the new instance and clears the bitmap; the writer never touches this
  // directly. Acts as the HOT analogue of KeyValueLeafPage.completePageRef.
  private @Nullable HOTLeafPage completePageRef;

  // Set after a leaf split: signals that this page contains ALL entries for its page key
  // (i.e., a complete snapshot, not a delta). The combining logic in mergeHOTFragmentsByKey
  // must NOT add entries from older fragments when this flag is set, otherwise entries that
  // were moved to the right-half page during the split get resurrected from the base revision.
  private boolean completeDump;

  /** Whether a segment reference was put or removed since this leaf was copied or built (TXN-313). */
  private boolean segmentReferencesChanged;

  /** The checksums of the older fragments of this page, newest first; shared and never changed. */
  private long @Nullable [] olderFragmentChecksums;

  // ===== Phase 7a — leaf-owned-bits metadata =====
  // Tracks which absolute MSB-first bit positions are captured by ANY ancestor mask on the
  // path that descends to this leaf. Keys in this leaf MUST have a constant value at each
  // owned bit (0 or 1 matching ancestorOwnedValues). This metadata enables β-constancy
  // enforcement at insert time: callers can check whether inserting a key would violate the
  // constancy invariant BEFORE actually merging.
  //
  // Empty arrays mean that no ancestor-owned constraint is recorded.
  // Sorted ascending (= MSB-first order). Propagated by leaf split/copy operations.
  //
  // ancestorOwnedValues[i] = 0 means bit ancestorOwnedBits[i] is constant 0 across all keys.
  // ancestorOwnedValues[i] = 1 means bit ancestorOwnedBits[i] is constant 1 across all keys.
  private int[] ancestorOwnedBits = EMPTY_BITS;
  private byte[] ancestorOwnedValues = EMPTY_VALUES;
  private static final int[] EMPTY_BITS = new int[0];
  private static final byte[] EMPTY_VALUES = new byte[0];

  // ===== Diagnostic tracking =====
  @SuppressWarnings("unused")
  private static final boolean DEBUG_MEMORY_LEAKS = DiagnosticSettings.MEMORY_LEAK_TRACKING;

  /**
   * Create a new HOTLeafPage with allocated off-heap memory.
   *
   * @param recordPageKey the page key
   * @param revision the revision number
   * @param indexType the index type (PATH, CAS, NAME)
   */
  public HOTLeafPage(long recordPageKey, int revision, IndexType indexType) {
    this(recordPageKey, revision, indexType, null, null);
  }

  /** Constructor-stage injection seam for native-frame ownership tests. */
  HOTLeafPage(long recordPageKey, int revision, IndexType indexType,
      @Nullable MemorySegmentAllocator allocatorForTesting, @Nullable Runnable afterFrameAcquireForTesting) {
    this.binarySearchOnly = false;
    this.packedBody = null;
    this.dirtyBitmap = new long[DIRTY_BITMAP_WORDS];
    this.recordPageKey = recordPageKey;
    this.revision = revision;
    this.indexType = Objects.requireNonNull(indexType);
    this.slotOffsets = new char[MAX_ENTRIES];
    this.entryCount = 0;
    this.usedSlotMemorySize = 0;
    this.commonPrefix = EMPTY_PREFIX;
    this.commonPrefixLen = 0;
    this.pageReferences = new SideReferenceMap(SIDE_REFERENCE_CAPACITY);

    // Every Java-heap object needed to own the frame is allocated before allocator.allocate().
    // From acquisition through publication, only primitive/field stores remain.
    final MemorySegmentAllocator allocator = allocatorForTesting != null
        ? allocatorForTesting
        : Allocators.getInstance();
    final AllocatorSegmentReleaser acquiredFrame = new AllocatorSegmentReleaser(allocator);
    this.releaser = acquiredFrame;
    try {
      final MemorySegment allocated = Objects.requireNonNull(allocator.allocate(DEFAULT_SIZE));
      acquiredFrame.bind(allocated);
      if (afterFrameAcquireForTesting != null) {
        afterFrameAcquireForTesting.run();
      }
      final long coordinates = slotCoordinatesOf(allocated, null);
      publishSlotMemory(allocated, coordinates);
    } catch (final RuntimeException | Error failure) {
      releaseAfterFailure(failure, acquiredFrame);
      throw failure;
    }
  }

  /**
   * Create a HOTLeafPage with provided memory segment (for deserialization).
   *
   * @param recordPageKey the page key
   * @param revision the revision number
   * @param indexType the index type
   * @param slotMemory the off-heap memory segment containing suffix-based entries
   * @param releaser the releaser for the memory segment
   * @param slotOffsets the slot offsets array
   * @param entryCount the number of entries
   * @param usedSlotMemorySize the used slot memory size
   * @param commonPrefix the common prefix shared by all keys
   * @param commonPrefixLen the length of the common prefix
   */
  public HOTLeafPage(long recordPageKey, int revision, IndexType indexType, MemorySegment slotMemory,
      @Nullable Runnable releaser, char[] slotOffsets, int entryCount, int usedSlotMemorySize, byte[] commonPrefix,
      int commonPrefixLen) {
    this(recordPageKey, revision, indexType, slotMemory, releaser, slotOffsets, entryCount, usedSlotMemorySize,
        commonPrefix, commonPrefixLen, false);
  }

  /** Decoder-only compact image. Copies made for reconstruction/writing use binary search. */
  public HOTLeafPage(long recordPageKey, int revision, IndexType indexType, MemorySegment slotMemory,
      @Nullable Runnable releaser, char[] slotOffsets, int entryCount, int usedSlotMemorySize, byte[] commonPrefix,
      int commonPrefixLen, boolean binarySearchOnly) {
    this(recordPageKey, revision, indexType, slotMemory, releaser, slotOffsets, entryCount, usedSlotMemorySize,
        commonPrefix, commonPrefixLen, binarySearchOnly, null);
  }

  public HOTLeafPage(long recordPageKey, int revision, IndexType indexType, MemorySegment slotMemory,
      @Nullable Runnable releaser, char[] slotOffsets, int entryCount, int usedSlotMemorySize, byte[] commonPrefix,
      int commonPrefixLen, boolean binarySearchOnly, @Nullable HOTLeafBody packedBody) {
    this(recordPageKey, revision, indexType, slotMemory, releaser, slotOffsets, entryCount, usedSlotMemorySize,
        commonPrefix, commonPrefixLen, binarySearchOnly, packedBody, !binarySearchOnly);
  }

  private HOTLeafPage(long recordPageKey, int revision, IndexType indexType, MemorySegment slotMemory,
      @Nullable Runnable releaser, char[] slotOffsets, int entryCount, int usedSlotMemorySize, byte[] commonPrefix,
      int commonPrefixLen, boolean binarySearchOnly, @Nullable HOTLeafBody packedBody, boolean buildRoutingIndex) {
    this.binarySearchOnly = binarySearchOnly;
    this.packedBody = packedBody;
    this.dirtyBitmap = packedBody == null
        ? new long[DIRTY_BITMAP_WORDS]
        : NO_DIRTY_WORDS;
    this.recordPageKey = recordPageKey;
    this.revision = revision;
    this.indexType = Objects.requireNonNull(indexType);
    this.releaser = releaser;
    this.slotOffsets = packedBody == null
        ? Objects.requireNonNull(slotOffsets)
        : NO_SLOT_OFFSETS;
    this.entryCount = entryCount;
    this.usedSlotMemorySize = usedSlotMemorySize;
    this.commonPrefix = commonPrefix != null
        ? commonPrefix
        : EMPTY_PREFIX;
    this.commonPrefixLen = commonPrefixLen;
    this.pageReferences = new SideReferenceMap(SIDE_REFERENCE_CAPACITY);
    final MemorySegment suppliedMemory = Objects.requireNonNull(slotMemory);
    // Compute the allocator binding before entering the seqlock publication window. A zero-copy
    // leaf then corrects the binding through setStampBaseSegment before it is published.
    final long coordinates = slotCoordinatesOf(suppliedMemory, null);
    publishSlotMemory(suppliedMemory, coordinates);
    // Binary search costs less on small leaves. A writable copy would discard its index
    // on the next key change, so only build it once, on decode. Bit columns are searched by
    // comparing codes, so an index over them would only repeat them.
    if (buildRoutingIndex && entryCount >= 16 && entryCount <= PEXT_MAX_ENTRIES
        && (packedBody == null || packedBody.hasSuffixBytes())) {
      buildPextIndex();
    }
  }

  /**
   * Construct an ordinary decoded leaf with an empty common prefix.
   */
  public HOTLeafPage(long recordPageKey, int revision, IndexType indexType, MemorySegment slotMemory,
      @Nullable Runnable releaser, char[] slotOffsets, int entryCount, int usedSlotMemorySize) {
    this(recordPageKey, revision, indexType, slotMemory, releaser, slotOffsets, entryCount, usedSlotMemorySize,
        EMPTY_PREFIX, 0);
  }

  // ===== Suffix access (zero-copy from slotMemory) =====

  /**
   * Get suffix slice from off-heap segment (zero-copy). Suffixes are stored as the entry key in
   * slotMemory: {@code [u16 suffixLen][suffix bytes][u16 valueLen][value bytes]}.
   *
   * @param index the entry index
   * @return the suffix as a MemorySegment slice
   */
  private MemorySegment getSuffixSlice(int index) {
    final int offset = slotOffsets[index];
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
    return slotMemory.asSlice(offset + 2, suffixLen);
  }

  /**
   * Get suffix as byte array (copies data).
   *
   * @param index the entry index
   * @return the suffix as byte array
   */
  private byte[] getSuffix(int index) {
    final MemorySegment slice = getSuffixSlice(index);
    final byte[] suffix = new byte[(int) slice.byteSize()];
    MemorySegment.copy(slice, ValueLayout.JAVA_BYTE, 0, suffix, 0, suffix.length);
    return suffix;
  }

  // ===== PEXT index building =====

  /**
   * Build the PEXT routing index over entry suffixes. Only built when
   * {@code 16 <= entryCount <= PEXT_MAX_ENTRIES}. Uses single-mask layout (BE word at
   * {@link #discBytePos} + 64-bit {@link #discBitMask}).
   *
   * <p>
   * For each adjacent pair of sorted suffixes, computes the first differing bit position. All these
   * bit positions are combined into a single PEXT mask. Then for each entry, the dense partial key is
   * extracted and stored in a type-appropriate array for SIMD equality search.
   * </p>
   */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private void buildPextIndex() {
    // Collect all discriminative bit positions among adjacent suffix pairs.
    // Bit positions are in MSB-first convention (byte 0, bit 0 = MSB of first suffix byte).
    int minBytePos = Integer.MAX_VALUE;
    int maxBytePos = 0;
    final int[] diffBits = new int[entryCount - 1];
    final char[] offsets = slotOffsets;
    boolean hasDiffBits = false;

    for (int i = 0; i < entryCount - 1; i++) {
      // Zero-alloc: pass both suffix regions (offset+length) within slotMemory directly to
      // DiscriminativeBitComputer instead of materializing two NativeMemorySegmentImpl views
      // via asSlice. The slot table already validated these offsets at deserialization.
      final int diffBit;
      if (packedBody == null) {
        final int off1 = offsets[i];
        final int len1 = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, off1));
        final int off2 = offsets[i + 1];
        final int len2 = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, off2));
        diffBit = DiscriminativeBitComputer.computeDifferingBit(slotMemory, off1 + 2L, len1, off2 + 2L, len2);
      } else {
        diffBit = packedBody.differingBit(i, i + 1);
      }
      diffBits[i] = diffBit;
      if (diffBit >= 0) {
        hasDiffBits = true;
        final int bytePos = diffBit / 8;
        minBytePos = Math.min(minBytePos, bytePos);
        maxBytePos = Math.max(maxBytePos, bytePos);
      }
    }

    if (!hasDiffBits) {
      discBitCount = 0;
      return;
    }

    // Check if disc bits span ≤ 8 bytes (fits in single long for PEXT)
    if (maxBytePos - minBytePos >= 8) {
      // Disc bits too spread out — fall back to binary search
      discBitCount = 0;
      return;
    }

    discBytePos = minBytePos;

    // Build BE word bit mask: for each disc bit position, compute its long bit position in the
    // 8-byte BE word starting at {@code discBytePos}. BE: byte at window-position {@code p}
    // occupies long bits {@code (7-p)*8 .. (7-p)*8+7}; within that slot, MSB-first bit-in-byte
    // {@code b} is at long bit {@code (7-p)*8 + (7-b) = 63 - (p*8 + b)}. Formula:
    // {@code longBit = 63 - inWindowAbsBit}.
    long mask = 0;
    for (int i = 0; i < entryCount - 1; i++) {
      if (diffBits[i] >= 0) {
        final int absBitPos = diffBits[i]; // byte*8 + bitInByte (MSB-first)
        final int bytePos = absBitPos / 8;
        final int bitInByte = absBitPos % 8; // 0=MSB, 7=LSB
        final int inWindowAbsBit = (bytePos - discBytePos) * 8 + bitInByte;
        mask |= 1L << (63 - inWindowAbsBit);
      }
    }

    discBitMask = mask;
    final int bits = Long.bitCount(mask);

    if (bits > 32) {
      // Too many disc bits for int partial key — fall back
      discBitCount = 0;
      return;
    }

    // Compute dense partial key for each entry
    if (bits <= 8) {
      densePKBytes = new byte[PEXT_MAX_ENTRIES]; // Pad to 32 for SIMD alignment
      densePKShorts = null;
      densePKInts = null;
      for (int i = 0; i < entryCount; i++) {
        densePKBytes[i] = (byte) computeSuffixPartialKey(i);
      }
    } else if (bits <= 16) {
      densePKBytes = null;
      densePKShorts = new short[PEXT_MAX_ENTRIES];
      densePKInts = null;
      for (int i = 0; i < entryCount; i++) {
        densePKShorts[i] = (short) computeSuffixPartialKey(i);
      }
    } else {
      densePKBytes = null;
      densePKShorts = null;
      densePKInts = new int[PEXT_MAX_ENTRIES];
      for (int i = 0; i < entryCount; i++) {
        densePKInts[i] = computeSuffixPartialKey(i);
      }
    }

    discBitCount = (byte) bits;
  }

  /**
   * Compute the PEXT partial key for the suffix at the given entry index.
   *
   * <p>
   * Zero-allocation: reads {@code slotMemory} directly via {@code (offset, length)} instead of
   * materializing a {@code MemorySegment.asSlice} view per call. Called once per entry during
   * {@link #buildPextIndex}, so removing the slice eliminates {@code entryCount} view allocations per
   * deserialized leaf page.
   * </p>
   */
  private int computeSuffixPartialKey(int index) {
    if (packedBody != null) {
      return HOTIndirectPage.extract(packedBody.keyTailWord(index, discBytePos), discBitMask);
    }
    final int offset = slotOffsets[index];
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
    return HOTIndirectPage.extract(loadWordBE(slotMemory, offset + 2L, suffixLen, discBytePos), discBitMask);
  }

  /**
   * Compute PEXT partial key from a byte array suffix (starting at given offset).
   */
  private static int computePartialKeyFromArray(byte[] key, int keyLen, int suffixOffset, int bytePos, long bitMask) {
    final long suffixWord = HOTIndirectPage.getKeyWordAt(key, suffixOffset + bytePos, keyLen);
    return HOTIndirectPage.extract(suffixWord, bitMask);
  }

  /**
   * Load up to eight bytes from the logical suffix without creating a segment slice.
   *
   * @param segment underlying memory
   * @param regionStart absolute byte offset of the logical key region within {@code segment}
   * @param regionLen length of the logical key region in bytes
   * @param pos byte offset within the region (0-based) to start reading from
   * @return the up-to-8-byte word in BE layout, zero-padded if the region is shorter than 8 bytes
   *         from {@code pos}
   */
  private static long loadWordBE(MemorySegment segment, long regionStart, int regionLen, int pos) {
    long result = 0;
    final int end = Math.min(pos + 8, regionLen);
    for (int i = pos; i < end; i++) {
      result |= ((long) (SegmentAccess.getByte(segment, regionStart + i) & 0xFF)) << ((7 - (i - pos)) * 8);
    }
    return result;
  }

  // ===== PEXT-routed search with binary search fallback =====

  /**
   * Find entry index for key using PEXT-accelerated search with prefix compression.
   *
   * <p>
   * <b>Algorithm:</b>
   * </p>
   * <ol>
   * <li>Check that key starts with commonPrefix (short-circuit if not)</li>
   * <li>With a valid decoded routing index: SIMD or scalar equality search → verify suffix</li>
   * <li>Otherwise: binary search comparing suffixes (shorter keys = faster comparison)</li>
   * </ol>
   *
   * @param key the search key (full key including prefix)
   * @return index if found, or -(insertionPoint + 1) if not found
   */
  public int findEntry(byte[] key) {
    return findEntry(key, key.length, !binarySearchOnly);
  }

  /**
   * {@link #findEntry(byte[])} over the first {@code keyLen} bytes of {@code key} — the insert path
   * serializes into an oversized reusable buffer, and this overload searches straight from it without
   * the exact-length copy the array-only signature forced per insert.
   */
  public int findEntry(byte[] key, int keyLen) {
    return findEntry(key, keyLen, !binarySearchOnly);
  }

  private int findEntry(final byte[] key, final int keyLen, final boolean useRoutingIndex) {
    Objects.requireNonNull(key);

    if (entryCount == 0) {
      return -1;
    }

    if (commonPrefixLen > 0) {
      final int cmp =
          Arrays.compareUnsigned(key, 0, Math.min(keyLen, commonPrefixLen), commonPrefix, 0, commonPrefixLen);
      if (cmp < 0) {
        return -1;
      }
      if (cmp > 0) {
        return -(entryCount + 1);
      }
    }

    if (useRoutingIndex && discBitCount != 0) {
      return pextSearch(key, keyLen);
    }

    return packedBody == null
        ? binarySearchSuffix(key, keyLen)
        : packedBody.find(key, commonPrefixLen, keyLen);
  }

  /**
   * {@link #findEntry(byte[])} for keys that are looked up in ascending order. Two places are
   * compared before the leaf is searched: the key is mostly at the first one, or belongs there.
   *
   * @param key the search key (full key including prefix)
   * @param from a place in this leaf; every entry in front of it has a smaller key, as behind the
   *        result for a smaller key
   * @return index if found, or -(insertionPoint + 1) if not found
   */
  public int findEntryFrom(final byte[] key, final int from) {
    final int stop = Math.min(from + 2, entryCount);
    for (int at = from; at < stop; at++) {
      final int order = compareNeighbour(at, key);
      if (order >= 0) {
        return order == 0
            ? at
            : -at - 1;
      }
    }
    return stop == entryCount
        ? -stop - 1
        : findEntry(key);
  }

  /**
   * Fill one missing opaque-slot entry during read reconstruction. The private result's routing index
   * would be invalidated by every inserted entry; binary search avoids repeatedly building it, and
   * the known insertion point avoids a second search. Prefix adjustment, packed bytes, insertion
   * order and dirty-bit shifts are exactly the ordinary insertion path's operations. An existing
   * entry, including a zero-length tombstone, always wins over the older fragment.
   */
  public boolean fillProjectionEntry(final HOTLeafPage older, final int row) {
    Objects.requireNonNull(older);
    if (!indexType.hasOpaqueValues() || older.indexType != indexType) {
      throw new IllegalArgumentException("projection fragments required");
    }
    return fillMissingEntry(older, row, readableKey(older, row));
  }

  /**
   * Fill a missing CAS or VALIDTIME fragment slot byte-for-byte, including posting delta tombstones
   * and referenced-chunk markers. A newer slot always wins. Reconstruction must not merge postings
   * for the same physical key or repeat its search when inserting an absent key.
   */
  public boolean fillPostingEntry(final HOTLeafPage older, final int row) {
    Objects.requireNonNull(older);
    if ((indexType != IndexType.CAS && indexType != IndexType.VALIDTIME) || older.indexType != indexType) {
      throw new IllegalArgumentException("matching CAS or VALIDTIME fragments required");
    }
    return fillMissingEntry(older, row, readableKey(older, row));
  }

  private static byte[] readableKey(final HOTLeafPage older, final int row) {
    final byte[] key = older.getKey(row);
    if (key == null) {
      throw new IllegalStateException("Cannot read HOT fragment key " + row);
    }
    return key;
  }

  /**
   * Fill the entry of an older fragment of the same index into this private result of a
   * reconstruction, byte for byte, unless this leaf has its key.
   *
   * @param key the key of the entry, which is not kept
   * @return whether the leaf has the key now; {@code false} if the entry does not fit
   */
  public boolean fillMissingEntry(final HOTLeafPage older, final int row, final byte[] key) {
    if (older.indexType != indexType) {
      throw new IllegalArgumentException("a fragment of " + older.indexType + " in a leaf of " + indexType);
    }
    final int position = findBehindLastFill(key);
    final int place = position < 0
        ? -position - 1
        : position;
    nextFill = (short) (place + 1);
    if (position >= 0) {
      return true;
    }
    final long value = older.valueRef(row);
    final int valueLength = refLength(value);
    if (valueLength < 0) {
      throw new IllegalStateException("HOT leaf " + older.recordPageKey + " has an unreadable value at slot " + row);
    }
    if (!handlePrefixForInsert(key, key.length, valueLength)) {
      return false;
    }
    // The caller guards the older image. Emit each value directly into the private result.
    return insertAtSuffixSegmentRange(place, key, commonPrefixLen, key.length - commonPrefixLen, older, value);
  }

  /**
   * {@link #findEntry} for the keys of an older fragment, which come in ascending order: most of them
   * belong right behind the one before. Both neighbours of that place are compared, so a key that
   * comes in any other order is searched as usual.
   */
  private int findBehindLastFill(final byte[] key) {
    final int at = nextFill;
    if (at > 0 && at <= entryCount && compareNeighbour(at - 1, key) < 0) {
      final int next = at == entryCount
          ? 1
          : compareNeighbour(at, key);
      if (next >= 0) {
        return next == 0
            ? at
            : -at - 1;
      }
    }
    return findEntry(key, key.length, false);
  }

  private int compareNeighbour(final int index, final byte[] key) {
    countSuffixProbe();
    return compareKeyWithBound(index, key);
  }

  /**
   * PEXT-accelerated search: compute partial key from suffix, SIMD equality search, verify candidates
   * with full suffix comparison.
   */
  private int pextSearch(byte[] key, int keyLen) {
    final int searchPK = computePartialKeyFromArray(key, keyLen, commonPrefixLen, discBytePos, discBitMask);

    // SIMD equality search on dense partial keys
    int candidates;
    if (discBitCount <= 8) {
      candidates = simdEqualitySearchBytes((byte) searchPK);
    } else if (discBitCount <= 16) {
      candidates = simdEqualitySearchShorts((short) searchPK);
    } else {
      candidates = simdEqualitySearchInts(searchPK);
    }

    // Verify candidates with full suffix comparison
    while (candidates != 0) {
      final int idx = Integer.numberOfTrailingZeros(candidates);
      if (suffixMatchesKey(idx, key, keyLen)) {
        return idx;
      }
      candidates &= candidates - 1; // clear lowest bit
    }

    // Not found — compute insertion point via binary search
    return packedBody == null
        ? binarySearchSuffix(key, keyLen)
        : packedBody.find(key, commonPrefixLen, keyLen);
  }

  /**
   * Equality search on 8-bit dense partial keys.
   */
  private int simdEqualitySearchBytes(byte searchPK) {
    if (SIMD_256_SUPPORTED) {
      final ByteVector searchVec = ByteVector.broadcast(BYTE_SPECIES, searchPK);
      final ByteVector entriesVec = ByteVector.fromArray(BYTE_SPECIES, densePKBytes, 0);
      final VectorMask<Byte> matches = searchVec.compare(VectorOperators.EQ, entriesVec);
      final long mask = entryCount == 32
          ? 0xFFFFFFFFL
          : ((1L << entryCount) - 1);
      return (int) (matches.toLong() & mask);
    }
    // Scalar fallback
    int result = 0;
    for (int i = 0; i < entryCount; i++) {
      if (densePKBytes[i] == searchPK) {
        result |= (1 << i);
      }
    }
    return result;
  }

  /**
   * SIMD equality search on 16-bit dense partial keys.
   */
  private int simdEqualitySearchShorts(short searchPK) {
    if (SIMD_256_SUPPORTED) {
      final ShortVector searchVec = ShortVector.broadcast(SHORT_SPECIES, searchPK);
      final ShortVector entriesVec = ShortVector.fromArray(SHORT_SPECIES, densePKShorts, 0);
      final VectorMask<Short> matches = searchVec.compare(VectorOperators.EQ, entriesVec);
      final long mask = entryCount == 16
          ? 0xFFFFL
          : ((1L << Math.min(entryCount, 16)) - 1);
      int result = (int) (matches.toLong() & mask);
      if (entryCount > 16) {
        final ShortVector entriesVec2 = ShortVector.fromArray(SHORT_SPECIES, densePKShorts, 16);
        final VectorMask<Short> matches2 = searchVec.compare(VectorOperators.EQ, entriesVec2);
        final long mask2 = ((1L << (entryCount - 16)) - 1);
        result |= ((int) (matches2.toLong() & mask2)) << 16;
      }
      return result;
    }
    int result = 0;
    for (int i = 0; i < entryCount; i++) {
      if (densePKShorts[i] == searchPK)
        result |= (1 << i);
    }
    return result;
  }

  /**
   * SIMD equality search on 32-bit dense partial keys.
   */
  private int simdEqualitySearchInts(int searchPK) {
    if (SIMD_256_SUPPORTED) {
      final IntVector searchVec = IntVector.broadcast(INT_SPECIES, searchPK);
      int result = 0;
      for (int chunk = 0; chunk < 4 && chunk * 8 < entryCount; chunk++) {
        final IntVector entriesVec = IntVector.fromArray(INT_SPECIES, densePKInts, chunk * 8);
        final VectorMask<Integer> matches = searchVec.compare(VectorOperators.EQ, entriesVec);
        result |= ((int) matches.toLong()) << (chunk * 8);
      }
      final long mask = entryCount == 32
          ? 0xFFFFFFFFL
          : ((1L << entryCount) - 1);
      return (int) (result & mask);
    }
    int result = 0;
    for (int i = 0; i < entryCount; i++) {
      if (densePKInts[i] == searchPK)
        result |= (1 << i);
    }
    return result;
  }

  /**
   * Check if the suffix at the given entry index matches the search key's suffix portion.
   * Zero-allocation: compares MemorySegment suffix directly with key bytes starting at
   * commonPrefixLen.
   */
  private boolean suffixMatchesKey(int index, byte[] key, int keyLen) {
    if (packedBody != null) {
      return packedCompareSuffixWithKey(index, key, keyLen) == 0;
    }
    final int offset = slotOffsets[index];
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
    final int keySuffixLen = keyLen - commonPrefixLen;

    if (suffixLen != keySuffixLen) {
      return false;
    }

    final long suffixStart = offset + 2L;
    int i = 0;
    // Only whole words within the suffix. A partial-key collision can differ in any tail byte.
    final int wholeBytes = suffixLen & -Long.BYTES;
    for (; i < wholeBytes; i += Long.BYTES) {
      if (READ_WORK_DIAG) {
        RAW_CANDIDATE_READS.increment();
      }
      if (SegmentAccess.getLongBE(slotMemory,
          suffixStart + i) != (long) BYTE_ARRAY_LONG_BE.get(key, commonPrefixLen + i)) {
        return false;
      }
    }
    for (; i < suffixLen; i++) {
      if (READ_WORK_DIAG) {
        RAW_CANDIDATE_READS.increment();
      }
      if (SegmentAccess.getByte(slotMemory, suffixStart + i) != key[commonPrefixLen + i]) {
        return false;
      }
    }
    return true;
  }

  /**
   * {@link #compareSuffixWithKey} for a packed body: key tail against the key's bytes after the
   * prefix.
   */
  private int packedCompareSuffixWithKey(final int index, final byte[] key, final int keyLen) {
    final int tailLength = packedBody.keyTailLength(index);
    final int probeLength = keyLen - commonPrefixLen;
    final int comparison =
        packedBody.compareKeyTail(index, key, commonPrefixLen, Math.min(tailLength, probeLength), true);
    return comparison == 0
        ? tailLength - probeLength
        : comparison;
  }

  /**
   * Binary search on suffixes. Compares the search key's suffix portion with stored suffixes. Uses
   * branchless comparison for better branch prediction.
   *
   * @param key the full search key
   * @return index if found, or -(insertionPoint + 1) if not found
   */
  private int binarySearchSuffix(byte[] key, int keyLen) {
    if (keyLen == Long.BYTES && commonPrefixLen < Long.BYTES) {
      return binarySearchLongSuffix(key);
    }
    if (keyLen < Long.BYTES && keyLen >= commonPrefixLen) {
      return binarySearchShortSuffix(key, keyLen - commonPrefixLen);
    }
    // Reuse the leading word across probes. A shorter suffix must never see the stale array tail.
    final int start = commonPrefixLen;
    final int length = keyLen - start;
    final long probe;
    if (length >= Long.BYTES) {
      if (READ_WORK_DIAG) {
        SEARCH_KEY_WORD_READS.increment();
      }
      probe = (long) BYTE_ARRAY_LONG_BE.get(key, start);
    } else {
      probe = 0;
    }
    int low = 0;
    int high = entryCount;

    while (low < high) {
      final int mid = (low + high) >>> 1;
      final int offset = slotOffsets[mid];
      final int storedLength = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
      final int cmp;
      if (length >= Long.BYTES && storedLength >= Long.BYTES) {
        if (READ_WORK_DIAG) {
          SUFFIX_PROBE_READS.increment();
        }
        final long stored = SegmentAccess.getLongBE(slotMemory, (long) offset + Short.BYTES);
        cmp = stored != probe
            ? Long.compareUnsigned(stored, probe)
            : compareSuffixRange(offset, storedLength, key, length, Long.BYTES);
      } else {
        cmp = compareSuffixRange(offset, storedLength, key, length, 0);
      }
      low = cmp < 0
          ? mid + 1
          : low;
      high = cmp > 0
          ? mid
          : high;
      if (cmp == 0) {
        return mid;
      }
    }
    return -(low + 1);
  }

  /**
   * A probe suffix shorter than a word compares with one scoped load per search step: the stored
   * suffix's first eight bytes and the probe, both left-aligned and cut to their common length, order
   * like their byte-wise unsigned comparison, and equal common bytes leave the shorter suffix first.
   * Bytes past either suffix are masked off, so reading the value header behind a short stored suffix
   * changes nothing. A word that would cross the end of the slot segment uses the ordinary
   * comparator. This replaces a per-byte comparison loop on the warm lookup path of short keys.
   */
  private int binarySearchShortSuffix(final byte[] key, final int probeLength) {
    final MemorySegment slots = slotMemory;
    final long probe = HOTIndirectPage.getKeyWordAt(key, commonPrefixLen, commonPrefixLen + probeLength);
    final long lastWordStart = slots.byteSize() - Long.BYTES;
    final char[] offsets = slotOffsets;
    int low = 0;
    int high = entryCount;
    while (low < high) {
      final int middle = (low + high) >>> 1;
      final int offset = offsets[middle];
      final int storedLength = Short.toUnsignedInt(SegmentAccess.getShortLE(slots, offset));
      final long start = (long) offset + Short.BYTES;
      final int comparison;
      if (start <= lastWordStart) {
        if (READ_WORK_DIAG) {
          SUFFIX_PROBE_READS.increment();
        }
        // The top min(stored, probe) bytes; zero bytes when either suffix is empty.
        final long mask = ~(-1L >>> (Math.min(storedLength, probeLength) << 3));
        final long stored = SegmentAccess.getLongBE(slots, start) & mask;
        final long probed = probe & mask;
        comparison = stored != probed
            ? Long.compareUnsigned(stored, probed)
            : Integer.compare(storedLength, probeLength);
      } else {
        comparison = compareSuffixWithKey(middle, key, commonPrefixLen + probeLength);
      }
      if (comparison < 0) {
        low = middle + 1;
      } else if (comparison > 0) {
        high = middle;
      } else {
        return middle;
      }
    }
    return -(low + 1);
  }

  /**
   * Eight-byte ordered slot keys need only one scoped suffix load per search step. The probe word is
   * prepared once; shifting discards bytes after the suffix, including the value header. A shorter
   * segment tail or a differently sized stored key uses the ordinary comparator, so the word read
   * never crosses the segment boundary or changes variable-length key ordering.
   */
  private int binarySearchLongSuffix(final byte[] key) {
    final MemorySegment slots = slotMemory;
    final int suffixLength = Long.BYTES - commonPrefixLen;
    final int shift = commonPrefixLen << 3;
    final long probe = (long) BYTE_ARRAY_LONG_BE.get(key, 0) & (-1L >>> shift);
    final long lastWordStart = slots.byteSize() - Long.BYTES;
    final char[] offsets = slotOffsets;
    int low = 0;
    int high = entryCount;
    while (low < high) {
      final int middle = (low + high) >>> 1;
      final int offset = offsets[middle];
      final int storedLength = Short.toUnsignedInt(SegmentAccess.getShortLE(slots, offset));
      final long start = (long) offset + Short.BYTES;
      final int comparison;
      if (storedLength == suffixLength && start <= lastWordStart) {
        if (READ_WORK_DIAG) {
          SUFFIX_PROBE_READS.increment();
        }
        final long stored = SegmentAccess.getLongBE(slots, start) >>> shift;
        comparison = Long.compareUnsigned(stored, probe);
      } else {
        comparison = compareSuffixWithKey(middle, key, Long.BYTES);
      }
      if (comparison < 0) {
        low = middle + 1;
      } else if (comparison > 0) {
        high = middle;
      } else {
        return middle;
      }
    }
    return -(low + 1);
  }

  /**
   * Compare the suffix at entry index with the suffix portion of the search key. Zero-allocation:
   * reads directly from slotMemory and key array.
   *
   * @param index the entry index
   * @param key the full search key
   * @return negative if stored suffix &lt; key suffix, positive if &gt;, zero if equal
   */
  private int compareSuffixWithKey(int index, byte[] key, int keyLen) {
    final int offset = slotOffsets[index];
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
    return compareSuffixRange(offset, suffixLen, key, keyLen - commonPrefixLen, 0);
  }

  private int compareSuffixRange(final int offset, final int suffixLen, final byte[] key, final int keySuffixLen,
      int i) {
    final long suffixStart = offset + 2L;
    final int keySuffixStart = commonPrefixLen;
    final int minLen = Math.min(suffixLen, keySuffixLen);

    // Fast path: compare 8 bytes at a time. Both sides are single word loads — see
    // BYTE_ARRAY_LONG_BE for why the probe side is not assembled from eight shifted byte reads.
    for (; i + 8 <= minLen; i += 8) {
      if (READ_WORK_DIAG) {
        SUFFIX_PROBE_READS.increment();
        SEARCH_KEY_WORD_READS.increment();
      }
      final long aWord = SegmentAccess.getLongBE(slotMemory, suffixStart + i);
      final long bWord = (long) BYTE_ARRAY_LONG_BE.get(key, keySuffixStart + i);
      if (aWord != bWord) {
        return Long.compareUnsigned(aWord, bWord);
      }
    }

    // Compare remaining bytes
    for (; i < minLen; i++) {
      if (READ_WORK_DIAG) {
        SUFFIX_PROBE_READS.increment();
      }
      final int aByte = Byte.toUnsignedInt(SegmentAccess.getByte(slotMemory, suffixStart + i));
      final int bByte = key[keySuffixStart + i] & 0xFF;
      if (aByte != bByte) {
        return Integer.compare(aByte, bByte);
      }
    }

    return Integer.compare(suffixLen, keySuffixLen);
  }

  // ===== Key/Value access (prefix + suffix reconstruction) =====

  /**
   * Get key slice as MemorySegment. Reconstructs the full key by concatenating commonPrefix + suffix.
   * Allocates a byte array (not zero-copy) because prefix and suffix are not contiguous in memory.
   *
   * <p>
   * For zero-copy suffix access (internal use), use {@link #getSuffixSlice(int)}.
   * </p>
   *
   * @param index the entry index
   * @return the full key as a MemorySegment (backed by on-heap byte[])
   */
  public MemorySegment getKeySlice(int index) {
    Objects.checkIndex(index, entryCount);
    return MemorySegment.ofArray(getKey(index));
  }

  /**
   * Resolve entry {@code index}'s stored value ONCE into a packed {@code (startOffset, length)}
   * handle, or {@link #NO_VALUE_REF} when the slot table does not address a readable value. Unlike
   * {@link #getValueSlice}, this allocates no slice, and it leaves a posting of a stored leaf in its
   * ordinal column: the accessors below answer for the bytes of its ordinary form (FMT-235).
   *
   * <p>
   * <b>Why a packed long and not a slice.</b> A scan that reads a value's size plus a header byte or
   * two — a discriminator, a blob marker — gets no use out of a {@link MemorySegment} view but pays
   * for one per slot. The projection directory walk visits roughly ten slots per row group and keeps
   * the full bytes of one, so slices there were almost entirely garbage.
   *
   * <p>
   * <b>Why the handle is resolved once.</b> Locating a value means reading the slot's suffix length
   * and then its value length — two segment accesses, each with a session-liveness and a bounds check
   * — before a single byte of payload is touched. Index-keyed accessors would repeat that walk on
   * every call; the descriptor path alone reads a marker, a version byte, a length, a hash and the
   * payload, so resolving once and passing the handle turns five re-derivations into one.
   *
   * @param index the entry index
   * @return {@code (startOffset << 32) | length}, always non-negative for a readable value
   */
  public long valueRef(int index) {
    Objects.checkIndex(index, entryCount);
    if (packedBody != null) {
      return packedBody.valueRef(index);
    }
    final int offset = slotOffsets[index];
    final long segSize = slotMemory.byteSize();
    if (offset < 0 || offset + 2 > segSize) {
      return NO_VALUE_REF;
    }
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
    final int lengthOffset = offset + 2 + suffixLen;
    if (lengthOffset + 2 > segSize) {
      return NO_VALUE_REF;
    }
    final int valueLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, lengthOffset));
    final int valueStart = lengthOffset + 2;
    if (valueStart + valueLen > segSize) {
      return NO_VALUE_REF;
    }
    return ((long) valueStart << 32) | valueLen;
  }

  /**
   * Byte length of the value {@code ref} resolves, or {@code -1} for {@link #NO_VALUE_REF} — which is
   * why the sentinel is {@code -1L}: its low word is already the {@code -1} length.
   */
  public static int refLength(long ref) {
    return (int) ref;
  }

  /** One byte of the value {@code ref} resolves, at {@code offsetInValue}. */
  public byte refByteAt(long ref, int offsetInValue) {
    Objects.checkIndex(offsetInValue, refLength(ref));
    if (HOTLeafBody.isPostingRef(ref)) {
      return packedBody.postingByte(ref, offsetInValue);
    }
    return SegmentAccess.getByte(slotMemory, (ref >>> 32) + offsetInValue);
  }

  /**
   * A LITTLE-ENDIAN, unaligned {@code int} of the value {@code ref} resolves — the layout the
   * projection-index blob marker stores its magic and length field in.
   *
   * <p>
   * Spelled out in the layout rather than left to {@link ValueLayout#JAVA_INT_UNALIGNED}, which is
   * NATIVE order and therefore only coincides with the stored format on a little-endian host. On one
   * the JIT emits the identical single load.
   */
  public int refIntLEAt(long ref, int offsetInValue) {
    checkRefRange(ref, offsetInValue, Integer.BYTES);
    if (HOTLeafBody.isPostingRef(ref)) {
      int word = 0;
      for (int i = Integer.BYTES - 1; i >= 0; i--) {
        word = word << Byte.SIZE | packedBody.postingByte(ref, offsetInValue + i) & 0xff;
      }
      return word;
    }
    return SegmentAccess.getIntLE(slotMemory, (ref >>> 32) + offsetInValue);
  }

  /**
   * A LITTLE-ENDIAN, unaligned {@code long} of the value {@code ref} resolves — the layout the
   * projection-index blob marker stores its content hash in. Same reasoning as {@link #refIntLEAt}.
   */
  public long refLongLEAt(long ref, int offsetInValue) {
    checkRefRange(ref, offsetInValue, Long.BYTES);
    if (HOTLeafBody.isPostingRef(ref)) {
      return Long.reverseBytes(packedBody.postingLongBE(ref, offsetInValue));
    }
    return SegmentAccess.getLongLE(slotMemory, (ref >>> 32) + offsetInValue);
  }

  /**
   * A BIG-ENDIAN, unaligned {@code long} of the value {@code ref} resolves — the layout the packed
   * posting-list format stores node keys in.
   *
   * <p>
   * Not {@code Long.reverseBytes(refLongAt(...))}: {@link ValueLayout#JAVA_LONG_UNALIGNED} is NATIVE
   * order, so that composition silently means "swap on every host" and decodes garbage wherever the
   * host is already big-endian. Naming the endianness in the layout costs nothing — on a
   * little-endian host the JIT emits the same single load plus {@code bswap}.
   */
  public long refLongBEAt(long ref, int offsetInValue) {
    checkRefRange(ref, offsetInValue, Long.BYTES);
    if (HOTLeafBody.isPostingRef(ref)) {
      return packedBody.postingLongBE(ref, offsetInValue);
    }
    return SegmentAccess.getLongBE(slotMemory, (ref >>> 32) + offsetInValue);
  }

  /** Bulk-copy {@code len} bytes of the value {@code ref} resolves into {@code dst}. */
  public void copyRefInto(long ref, int offsetInValue, byte[] dst, int dstOff, int len) {
    checkRefRange(ref, offsetInValue, len);
    if (HOTLeafBody.isPostingRef(ref)) {
      packedBody.copyPosting(ref, offsetInValue, dst, dstOff, len);
      return;
    }
    MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, (ref >>> 32) + offsetInValue, dst, dstOff, len);
  }

  /** Copy the whole value {@code ref} resolves into the slots of a leaf. */
  private void copyRefInto(final long ref, final MemorySegment destination, final long at) {
    if (HOTLeafBody.isPostingRef(ref)) {
      packedBody.copyPosting(ref, destination, at);
    } else {
      MemorySegment.copy(slotMemory, ref >>> Integer.SIZE, destination, at, refLength(ref));
    }
  }

  /**
   * Ordinals of the value {@code ref} resolves when it is a plain posting read from the ordinal
   * column (FMT-235), whose bytes nobody has to look at; -1 for any other value and for a tombstone.
   */
  public static int postingOrdinalCount(final long ref) {
    return ref >= 0 && HOTLeafBody.isPostingRef(ref) && refLength(ref) > 1
        ? HOTLeafBody.ordinalCount(ref)
        : -1;
  }

  /**
   * Write {@code high | ordinal} for the ordinals of a plain posting to {@code target} from
   * {@code at} on. They must ascend strictly.
   *
   * @return {@link #postingOrdinalCount(long)}, or the position of the first ordinal that does not
   *         exceed the one before it
   */
  public int readPostingOrdinals(final long ref, final long high, final long[] target, final int at) {
    final int ordinals = postingOrdinalCount(ref);
    Objects.checkFromIndexSize(at, ordinals, target.length);
    return packedBody.readOrdinals(ref, high, target, at, ordinals);
  }

  /** First ordinal of a value for which {@link #postingOrdinalCount} is positive. */
  public int firstPostingOrdinal(final long ref) {
    if (postingOrdinalCount(ref) < 1) {
      throw new IllegalArgumentException("not a posting with ordinals");
    }
    return packedBody.ordinal(ref, 0);
  }

  private static void checkRefRange(long ref, int offsetInValue, int width) {
    final int valueLen = refLength(ref);
    if (offsetInValue < 0 || width < 0 || offsetInValue > valueLen - width) {
      throw new IndexOutOfBoundsException(
          "range [" + offsetInValue + ", " + (offsetInValue + width) + ") outside value of length " + valueLen);
    }
  }

  /**
   * Return the ordinary value representation. A posting of a stored leaf has no bytes to slice and is
   * copied; posting readers use {@link #valueRef(int)}.
   */
  public MemorySegment getValueSlice(int index) {
    Objects.checkIndex(index, entryCount);
    if (packedBody != null) {
      final long value = packedBody.valueRef(index);
      if (HOTLeafBody.isPostingRef(value)) {
        return MemorySegment.ofArray(packedBody.copyValue(value));
      }
      return slotMemory.asSlice(value >>> Integer.SIZE, refLength(value));
    }
    final int offset = slotOffsets[index];
    final long segSize = slotMemory.byteSize();
    if (offset < 0 || offset + 2 > segSize) {
      return MemorySegment.NULL.reinterpret(0);
    }
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
    final int valueOffset = offset + 2 + suffixLen;
    if (valueOffset + 2 > segSize) {
      return MemorySegment.NULL.reinterpret(0);
    }
    final int valueLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, valueOffset));
    if (valueOffset + 2 + valueLen > segSize) {
      return MemorySegment.NULL.reinterpret(0);
    }
    return slotMemory.asSlice(valueOffset + 2, valueLen);
  }

  /**
   * Get full key as byte array. Reconstructs commonPrefix + suffix.
   *
   * @param index the entry index
   * @return the full key as byte array
   */
  public byte[] getKey(int index) {
    return getKey(index, EMPTY_PREFIX);
  }

  /** {@link #getKey(int)}, in the array {@code reused} if that has the length of the key. */
  public byte[] getKey(final int index, final byte[] reused) {
    Objects.checkIndex(index, entryCount);
    if (packedBody != null) {
      final int tailLength = packedBody.keyTailLength(index);
      final byte[] key = arrayOf(commonPrefixLen + tailLength, reused);
      System.arraycopy(commonPrefix, 0, key, 0, commonPrefixLen);
      packedBody.copyKeyTail(index, tailLength, key, commonPrefixLen);
      return key;
    }
    final int offset = slotOffsets[index];
    if (offset < 0 || offset + 2 > slotMemory.byteSize()) {
      return null;
    }
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
    if (offset + 2 + suffixLen > slotMemory.byteSize()) {
      return null;
    }
    final byte[] fullKey = arrayOf(commonPrefixLen + suffixLen, reused);
    if (commonPrefixLen > 0) {
      System.arraycopy(commonPrefix, 0, fullKey, 0, commonPrefixLen);
    }
    if (suffixLen > 0) {
      MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, offset + 2, fullKey, commonPrefixLen, suffixLen);
    }
    return fullKey;
  }

  private static byte[] arrayOf(final int length, final byte[] reused) {
    return reused.length == length
        ? reused
        : new byte[length];
  }

  /**
   * Copy the first {@code target.length} bytes of a key, which must have as many, without a new
   * array.
   */
  public void copyKeyPrefix(final int index, final byte[] target) {
    Objects.checkIndex(index, entryCount);
    if (keyLength(index) < target.length) {
      throw new IllegalArgumentException("key of entry " + index + " is shorter than " + target.length + " bytes");
    }
    final int shared = Math.min(commonPrefixLen, target.length);
    System.arraycopy(commonPrefix, 0, target, 0, shared);
    if (packedBody != null) {
      packedBody.copyKeyTail(index, target.length - shared, target, shared);
    } else {
      MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, slotOffsets[index] + 2L, target, shared,
          target.length - shared);
    }
  }

  /**
   * Copy the full key of the entry to the front of {@code target}, for a caller which compares many
   * keys and keeps a buffer for them.
   *
   * @param index the entry index (checked)
   * @param target at least {@link #getKeyLength(int)} bytes
   */
  public void copyKey(final int index, final byte[] target) {
    final int keyLength = getKeyLength(index);
    Objects.checkFromIndexSize(0, keyLength, target.length);
    System.arraycopy(commonPrefix, 0, target, 0, commonPrefixLen);
    if (packedBody != null) {
      packedBody.copyKeyTail(index, keyLength - commonPrefixLen, target, commonPrefixLen);
      return;
    }
    MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, slotOffsets[index] + 2L, target, commonPrefixLen,
        keyLength - commonPrefixLen);
  }

  /**
   * Zero-alloc lexicographic comparison of the key at {@code index} against {@code bound} (treated as
   * an unsigned byte sequence). Returns the usual tri-value: {@code <0} if key&lt;bound, {@code 0} if
   * equal, {@code >0} if key&gt;bound. Avoids the {@code byte[]} allocation that {@link #getKey} and
   * the subsequent {@code MemorySegment.ofArray} wrap incur.
   *
   * <p>
   * Reads the {@code commonPrefix} on-heap bytes first, then the per-entry suffix bytes from off-heap
   * {@code slotMemory}. Lengths use the same {@code suffixLen}-prefix encoding as {@link #getKey}.
   *
   * <p>
   * HFT: used by {@link io.sirix.index.hot.reader.HOTRangeCursor} during its per-entry range check to
   * stay allocation-free. The caller holds the leaf guard; the off-heap slot memory is guaranteed
   * live.
   *
   * @param index the entry index (checked)
   * @param bound the upper-bound key (not null)
   * @return a negative, zero, or positive int as specified above
   */
  public int compareKeyWithBound(final int index, final byte[] bound) {
    return compareKeyWithBound(index, bound, bound.length);
  }

  /**
   * {@link #compareKeyWithBound(int, byte[])} against {@code bound[0..boundLen)}. This is the
   * mutation-side counterpart of {@link #findEntry(byte[], int)}: callers can retain an oversized
   * serialization buffer without letting stale tail bytes participate in ordering.
   */
  public int compareKeyWithBound(final int index, final byte[] bound, final int boundLen) {
    Objects.checkIndex(index, entryCount);
    Objects.requireNonNull(bound, "bound");
    Objects.checkFromIndexSize(0, boundLen, bound.length);
    final int cmp = compareKeyBytes(index, bound, Math.min(comparableLength(index), boundLen));
    // Length tie-breaker: longer wins (unsigned lex).
    return cmp != 0
        ? cmp
        : keyLength(index) - boundLen;
  }

  /**
   * Unsigned-lex compare of the first {@code cmpLen} bytes of the key at {@code index} against
   * {@code probe[0..cmpLen)}, spanning the on-heap {@code commonPrefix} and the off-heap suffix.
   * Returns {@code 0} when those bytes are equal — the caller applies its own length tie-break.
   *
   * <p>
   * The single home for this leaf's key-byte addressing (the {@code u16} suffix-length header, the
   * {@code offset + 2} suffix start): {@link #compareKeyWithBound}, {@link #compareKeyPrefix} and
   * {@link #compareKeyPrefixPart} differ only in how far they compare and how they break a tie, so
   * having them share this loop keeps the slot layout described once. All three sit on read hot
   * paths, so it stays well inside {@code FreqInlineSize} and inlines into each of them.
   *
   * <p>
   * HFT: both halves consume the key wholesale rather than a byte at a time. The prefix half is a
   * {@link Arrays#mismatch(byte[], int, int, byte[], int, int)} intrinsic; the suffix half reads
   * eight bytes per iteration from each side, which also divides the per-access {@code MemorySegment}
   * overhead — bounds check, session liveness check, endian conversion — by eight. Only the sign of
   * the result is defined, as it always was: every caller feeds it into a {@code < 0} / {@code > 0}
   * test.
   */
  private int compareKeyBytes(final int index, final byte[] probe, final int cmpLen) {
    final int commonMin = Math.min(commonPrefixLen, cmpLen);
    final int prefixMismatch = Arrays.mismatch(commonPrefix, 0, commonMin, probe, 0, commonMin);
    if (prefixMismatch >= 0) {
      return (commonPrefix[prefixMismatch] & 0xFF) - (probe[prefixMismatch] & 0xFF);
    }
    if (commonMin == cmpLen) {
      return 0;
    }
    if (packedBody != null) {
      return packedBody.compareKeyTail(index, probe, commonPrefixLen, cmpLen - commonPrefixLen, false);
    }
    final long suffixStart = slotOffsets[index] + 2L - commonPrefixLen;
    int p = commonMin;
    for (final int wordEnd = cmpLen - 8; p <= wordEnd; p += 8) {
      final long a = SegmentAccess.getLongBE(slotMemory, suffixStart + p);
      final long b = (long) BYTE_ARRAY_LONG_BE.get(probe, p);
      if (a != b) {
        return Long.compareUnsigned(a, b);
      }
    }
    while (p < cmpLen) {
      final int a = SegmentAccess.getByte(slotMemory, suffixStart + p) & 0xFF;
      final int b = probe[p] & 0xFF;
      if (a != b) {
        return a - b;
      }
      p++;
    }
    return 0;
  }


  /**
   * Total key length (commonPrefix + suffix) of the entry at {@code index}, without materializing the
   * key. The read-path composite-key filters are pure length checks once a prefix compare has
   * matched, so this replaces a {@link #getKey} copy per visited slot.
   *
   * @param index the entry index (checked)
   * @return the full key length in bytes
   */
  public int getKeyLength(final int index) {
    Objects.checkIndex(index, entryCount);
    return keyLength(index);
  }

  private int keyLength(final int index) {
    return commonPrefixLen + (packedBody == null
        ? Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, slotOffsets[index]))
        : packedBody.keyTailLength(index));
  }

  /** Bytes a comparison may read before it needs the key's length, see {@link HOTLeafBody}. */
  private int comparableLength(final int index) {
    return packedBody == null
        ? keyLength(index)
        : commonPrefixLen + packedBody.comparableTailLength(index);
  }

  private int packedKeyByte(final int index, final int pos) {
    return pos < commonPrefixLen
        ? Byte.toUnsignedInt(commonPrefix[pos])
        : packedBody.keyTailByte(index, pos - commonPrefixLen);
  }

  /**
   * Zero-alloc unsigned-lex compare of the FIRST {@code prefixLen} bytes of the key at {@code index}
   * against {@code prefix[0..prefixLen)}. Returns {@code 0} iff the key starts with {@code prefix}
   * (or equals it); a key shorter than {@code prefixLen} compares by its available bytes and, on a
   * tie, is less (returns negative). The chunked-posting-list read path uses this as its slot filter
   * — a composite key belongs to a logical key iff this returns {@code 0} AND {@link #getKeyLength}
   * equals {@code prefixLen + CHUNK_IDX_BYTES} — replacing a full {@link #getKey} materialization per
   * visited slot.
   *
   * @param index the entry index (checked)
   * @param prefix the probe prefix bytes
   * @param prefixLen number of prefix bytes to compare
   * @return negative / zero / positive per unsigned-lex order of {@code key[0..prefixLen)} vs
   *         {@code prefix[0..prefixLen)}
   */
  public int compareKeyPrefix(final int index, final byte[] prefix, final int prefixLen) {
    Objects.checkIndex(index, entryCount);
    final int cmp = compareKeyBytes(index, prefix, Math.min(comparableLength(index), prefixLen));
    if (cmp != 0) {
      return cmp;
    }
    // Equal through the compared span: a key shorter than the probe is less, otherwise it starts
    // with the probe and counts as a match.
    final boolean shorter = packedBody == null
        ? keyLength(index) < prefixLen
        : !packedBody.isKeyTailAtLeast(index, prefixLen - commonPrefixLen);
    return shorter
        ? -1
        : 0;
  }

  /**
   * Zero-alloc unsigned-lex compare of the key at {@code index} MINUS its {@code trailerBytes}-byte
   * tail against {@code other[0..otherLen)}, with the usual shorter-is-less length tie-break. The
   * chunk-aggregating iterators compare a composite key's LOGICAL prefix (composite minus the 4-byte
   * chunkIdx trailer) against a probe prefix this way without materializing the key.
   *
   * @param index the entry index (checked)
   * @param trailerBytes bytes to exclude from the key's tail (clamped to the key length)
   * @param other the probe bytes
   * @param otherLen number of probe bytes to compare
   * @return negative / zero / positive per unsigned-lex order of the trimmed key vs the probe
   */
  public int compareKeyPrefixPart(final int index, final int trailerBytes, final byte[] other, final int otherLen) {
    Objects.checkIndex(index, entryCount);
    final int keyLen = keyLength(index);
    final int partLen = Math.max(0, keyLen - Math.max(0, trailerBytes));
    final int cmp = compareKeyBytes(index, other, Math.min(partLen, otherLen));
    return cmp != 0
        ? cmp
        : partLen - otherLen;
  }

  /**
   * Read a 4-byte big-endian int from the key at {@code index}, starting at key byte {@code pos} —
   * spanning the on-heap commonPrefix and off-heap suffix regions as needed, without materializing
   * the key. The chunked read path uses it to extract a composite key's chunkIdx trailer:
   * {@code readKeyIntBE(idx, getKeyLength(idx) - CHUNK_IDX_BYTES)}.
   *
   * @param index the entry index (checked)
   * @param pos byte offset within the key of the int's first (most significant) byte
   * @return the big-endian int at {@code key[pos..pos+4)}
   */
  public int readKeyIntBE(final int index, final int pos) {
    return readKeyIntBE(index, pos, getKeyLength(index));
  }

  /**
   * {@link #readKeyIntBE(int, int)} for a walk that has read the length of the key already, which a
   * leaf may have to take out of a column.
   *
   * @param keyLength what {@link #getKeyLength} returned for {@code index}
   */
  public int readKeyIntBE(final int index, final int pos, final int keyLength) {
    Objects.checkIndex(index, entryCount);
    Objects.checkFromIndexSize(pos, Integer.BYTES, keyLength);
    if (packedBody != null) {
      if (pos >= commonPrefixLen) {
        return packedBody.keyTailInt(index, pos - commonPrefixLen);
      }
      return (packedKeyByte(index, pos) << 24) | (packedKeyByte(index, pos + 1) << 16)
          | (packedKeyByte(index, pos + 2) << 8) | packedKeyByte(index, pos + 3);
    }
    final long suffixStart = slotOffsets[index] + 2L;
    if (pos >= commonPrefixLen) {
      return SegmentAccess.getIntBE(slotMemory, suffixStart + pos - commonPrefixLen);
    }
    int v = 0;
    for (int i = pos; i < pos + Integer.BYTES; i++) {
      final int b = i < commonPrefixLen
          ? commonPrefix[i] & 0xFF
          : SegmentAccess.getByte(slotMemory, suffixStart + (i - commonPrefixLen)) & 0xFF;
      v = (v << 8) | b;
    }
    return v;
  }

  /**
   * Zero-alloc most-significant distinguishing bit (MSDB) between the key at {@code index} and
   * {@code other}: the absolute, MSB-first bit position where they first differ, treating bytes
   * beyond either key's length as {@code 0x00}. Identical semantics to
   * {@code HOTBulkBuilder.msdb(byte[], byte[])} but reads this leaf's key in place (on-heap
   * commonPrefix + off-heap suffix) instead of materializing it via {@link #getKey} — used by the
   * incremental-insert descent to score the two insertion-point neighbors without allocating both.
   *
   * @param index the entry index (checked)
   * @param other the other key (not null, and must differ from the key at {@code index})
   * @return the absolute bit index of the first differing bit
   * @throws IllegalStateException if the two keys are equal (no distinguishing bit)
   */
  public int msdbWith(final int index, final byte[] other) {
    return msdbWith(index, other, other.length);
  }

  /**
   * {@link #msdbWith(int, byte[])} against {@code other[0..otherLen)}, treating bytes beyond that
   * logical length as zero even when the backing serialization buffer is larger.
   */
  public int msdbWith(final int index, final byte[] other, final int otherLen) {
    Objects.checkIndex(index, entryCount);
    Objects.requireNonNull(other, "other");
    Objects.checkFromIndexSize(0, otherLen, other.length);
    if (packedBody != null) {
      return packedMsdbWith(index, other, otherLen);
    }
    final int offset = slotOffsets[index];
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
    final int keyLen = commonPrefixLen + suffixLen;
    final long suffixStart = offset + 2L;
    final int max = Math.max(keyLen, otherLen);
    for (int i = 0; i < max; i++) {
      final int leafByte = i < commonPrefixLen
          ? (commonPrefix[i] & 0xFF)
          : (i < keyLen
              ? (SegmentAccess.getByte(slotMemory, suffixStart + (i - commonPrefixLen)) & 0xFF)
              : 0);
      final int otherByte = i < otherLen
          ? (other[i] & 0xFF)
          : 0;
      final int x = leafByte ^ otherByte;
      if (x != 0) {
        return i * 8 + (Integer.numberOfLeadingZeros(x) - 24);
      }
    }
    throw new IllegalStateException("msdb of equal keys at index " + index);
  }

  private int packedMsdbWith(final int index, final byte[] other, final int otherLen) {
    for (int i = 0; i < commonPrefixLen; i++) {
      final int difference = Byte.toUnsignedInt(commonPrefix[i]) ^ (i < otherLen
          ? Byte.toUnsignedInt(other[i])
          : 0);
      if (difference != 0) {
        return i * Byte.SIZE + Integer.numberOfLeadingZeros(difference) - (Integer.SIZE - Byte.SIZE);
      }
    }
    final int end = Math.max(packedBody.keyTailLength(index), otherLen - commonPrefixLen);
    for (int pos = 0; pos < end; pos += Long.BYTES) {
      final long difference = packedBody.keyTailWord(index, pos)
          ^ HOTLeafBody.probeWord(other, commonPrefixLen + pos, otherLen - commonPrefixLen - pos);
      if (difference != 0) {
        return (commonPrefixLen + pos) * Byte.SIZE + Long.numberOfLeadingZeros(difference);
      }
    }
    throw new IllegalStateException("msdb of equal keys at index " + index);
  }

  /**
   * Zero-alloc little-endian eight-byte decode of the key at {@code index}. Reconstructs the 8-byte
   * composite key from {@code commonPrefix} + {@code slotMemory} suffix bytes in big-endian form,
   * then returns it as a single {@code long}. The projection HOT index uses 8-byte composite keys
   * encoded via {@link io.sirix.index.hot.PathKeySerializer} (sign-flip big-endian), so this method
   * lets callers decode the logical composite without allocating a {@code MemorySegment} wrapper.
   *
   * <p>
   * Caller MUST ensure the key is exactly 8 bytes long (i.e.
   * {@code commonPrefixLen + suffixLen == 8}) before calling — the helper is designed for the
   * projection index's invariant key length and does not defend against shorter/longer keys.
   *
   * @param index the entry index (checked)
   * @return the 8-byte key as an unsigned big-endian long
   */
  public long decodeKey8BE(final int index) {
    Objects.checkIndex(index, entryCount);
    if (packedBody != null) {
      if (keyLength(index) != Long.BYTES) {
        throw new IllegalStateException("decodeKey8BE requires eight-byte keys");
      }
      long prefix = 0;
      for (int i = 0; i < commonPrefixLen; i++) {
        prefix = (prefix << Byte.SIZE) | Byte.toUnsignedLong(commonPrefix[i]);
      }
      return commonPrefixLen == Long.BYTES
          ? prefix
          : (prefix << ((Long.BYTES - commonPrefixLen) * Byte.SIZE))
              | (packedBody.keyTailWord(index, 0) >>> (commonPrefixLen * Byte.SIZE));
    }
    final int offset = slotOffsets[index];
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
    final int keyLen = commonPrefixLen + suffixLen;
    if (keyLen != 8) {
      throw new IllegalStateException("decodeKey8BE requires 8-byte keys, got " + keyLen + " (commonPrefixLen="
          + commonPrefixLen + ", suffixLen=" + suffixLen + ") at index=" + index);
    }
    // Assemble high-bytes from commonPrefix, low-bytes from slotMemory suffix.
    //
    // The suffix is read with the WIDEST loads that fit, big-endian explicitly, instead of one
    // JAVA_BYTE get per byte: every MemorySegment access carries a session-liveness and a bounds
    // check, so a byte-at-a-time assembly pays those up to eight times for eight bytes. The
    // 8/4/2/1 ladder below reads exactly {@code suffixLen} bytes — it never over-reads — in at
    // most three accesses. The prefix, by contrast, is a plain heap array with no such per-access
    // cost, so folding it in a loop is already optimal.
    final int suffixStart = offset + 2;
    long suffix = 0L;
    if (suffixLen == 8) {
      suffix = SegmentAccess.getLongBE(slotMemory, suffixStart);
    } else {
      int read = 0;
      if (suffixLen - read >= 4) {
        suffix = Integer.toUnsignedLong(SegmentAccess.getIntBE(slotMemory, suffixStart + read));
        read += 4;
      }
      if (suffixLen - read >= 2) {
        suffix = (suffix << 16) | Short.toUnsignedInt(SegmentAccess.getShortBE(slotMemory, suffixStart + read));
        read += 2;
      }
      if (suffixLen - read >= 1) {
        suffix = (suffix << 8) | (SegmentAccess.getByte(slotMemory, suffixStart + read) & 0xFFL);
      }
    }
    if (commonPrefixLen == 0) {
      return suffix;
    }
    long v = 0L;
    for (int i = 0; i < commonPrefixLen; i++) {
      v = (v << 8) | (commonPrefix[i] & 0xFFL);
    }
    return (v << (suffixLen << 3)) | suffix;
  }

  /**
   * Get value as byte array (copies data).
   *
   * <p>
   * Zero-intermediate-alloc: reads the value's {@code (offset, length)} directly from
   * {@code slotMemory} and copies into a freshly-allocated {@code byte[]} without going through the
   * {@link #getValueSlice} {@code asSlice} wrapper — the latter would heap-allocate a transient
   * {@code NativeMemorySegmentImpl} view that the copy immediately discards.
   * </p>
   *
   * @param index the entry index
   * @return the value as byte array, or {@code null} when the slot table doesn't address a readable
   *         value (matches the {@link #getValueSlice} {@code NULL} sentinel contract)
   */
  public byte[] getValue(int index) {
    Objects.checkIndex(index, entryCount);
    if (packedBody != null) {
      final long ref = packedBody.valueRef(index);
      return refLength(ref) == 0
          ? null
          : copyStoredValue(index, ref);
    }
    final int offset = slotOffsets[index];
    final long segSize = slotMemory.byteSize();
    if (offset < 0 || offset + 2 > segSize) {
      return null;
    }
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
    final int valueLenOffset = offset + 2 + suffixLen;
    if (valueLenOffset + 2 > segSize) {
      return null;
    }
    final int valueLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, valueLenOffset));
    final int valueOffset = valueLenOffset + 2;
    if (valueOffset + valueLen > segSize) {
      return null;
    }
    if (valueLen == 0) {
      return null;
    }
    final byte[] value = new byte[valueLen];
    MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, valueOffset, value, 0, valueLen);
    return value;
  }

  /**
   * Return an exact defensive copy of the ordinary value at {@code index}, expanding encoded
   * postings.
   *
   * <p>
   * Unlike {@link #getValue(int)}, this preserves a valid zero-length value as {@code new byte[0]}
   * instead of conflating it with an absent/unreadable value. Callers that rebuild or migrate leaf
   * entries must use this method when zero-length opaque-slot tombstones are part of the value
   * domain.
   *
   * @param index entry index in this leaf
   * @return a newly allocated byte array containing the complete ordinary value
   * @throws IndexOutOfBoundsException if {@code index} is not an existing entry
   * @throws IllegalStateException if the stored value reference is unreadable
   */
  public byte[] copyStoredValue(final int index) {
    Objects.checkIndex(index, entryCount);
    return copyStoredValue(index, valueRef(index));
  }

  @SuppressWarnings("javabugs:S6416") // An unreadable ref must throw, as copyStoredValue documents.
  private byte[] copyStoredValue(final int index, final long ref) {
    final int length = refLength(ref);
    if (length < 0) {
      throw new IllegalStateException("HOT leaf " + recordPageKey + " has an unreadable value at slot " + index);
    }
    final byte[] value = new byte[length];
    if (length > 0) {
      copyRefInto(ref, 0, value, 0, length);
    }
    return value;
  }

  public boolean hasPackedBody() {
    return packedBody != null;
  }

  // ===== Insert/Update operations =====

  /**
   * Insert an entry. Handles prefix establishment and shrinkage.
   *
   * @param key the full key
   * @param value the value
   * @return {@code true} if inserted; {@code false} if the key already exists (the stored value is
   *         kept) or the entry does not fit — including when shortening the common prefix for
   *         {@code key} would grow the resident entries past the page's capacity. A refused entry
   *         leaves the stored keys and values unchanged; callers inserting distinct keys treat
   *         {@code false} as "leaf full" and split.
   */
  public boolean put(byte[] key, byte[] value) {
    Objects.requireNonNull(key);
    Objects.requireNonNull(value);

    // Handle prefix for the incoming key
    if (!handlePrefixForInsert(key, key.length, value.length)) {
      return false;
    }

    int index = findEntry(key);
    if (index >= 0) {
      // Update existing entry - for now, just mark as updated
      // A more sophisticated implementation would handle in-place updates
      return false;
    }

    // Insert new entry (suffix will be extracted from key)
    int insertPos = -(index + 1);
    return insertAtWithKey(insertPos, key, value);
  }

  /**
   * Zero-allocation variant of {@link #put(byte[], byte[])}: writes the value range
   * {@code [valueOff, valueOff+valueLen)} from {@code valueBuf} directly into the slot heap without
   * requiring the caller to slice its payload into a standalone {@code byte[]} first.
   *
   * <p>
   * HFT write path: the projection builder stores 20 KB leaves as 5×4 KB chunks — the per-leaf
   * arraycopy on this path alone was ~100 MB/s churn at 100M scale. Letting {@link HOTLeafPage}
   * consume the range directly eliminates the intermediate allocation, dropping the per-chunk cost to
   * a single {@code MemorySegment.copy} against the pre-allocated heap.
   *
   * @param key the full key (routing bytes — the trie caller already navigated here, so this is used
   *        only for suffix extraction and binary-search ordering).
   * @param valueBuf buffer holding the value range
   * @param valueOff offset in {@code valueBuf} where the value starts
   * @param valueLen length of the value range
   * @return {@code true} on successful insert; {@code false} if the key already exists (caller should
   *         fall through to {@link #updateValue}) or the page is full (caller should split).
   */
  public boolean putRange(byte[] key, byte[] valueBuf, int valueOff, int valueLen) {
    Objects.requireNonNull(key);
    Objects.requireNonNull(valueBuf);
    if (valueOff < 0 || valueLen < 0 || valueOff + valueLen > valueBuf.length) {
      throw new IndexOutOfBoundsException(
          "valueOff=" + valueOff + " valueLen=" + valueLen + " valueBuf.length=" + valueBuf.length);
    }

    if (!handlePrefixForInsert(key, key.length, valueLen)) {
      return false; // shortening the prefix does not fit — page full, caller splits
    }

    int index = findEntry(key);
    if (index >= 0) {
      return false; // existing — caller handles via updateValue
    }

    int insertPos = -(index + 1);
    final int suffixLen = key.length - commonPrefixLen;
    return insertAtSuffixRange(insertPos, key, commonPrefixLen, suffixLen, valueBuf, valueOff, valueLen);
  }

  /**
   * Insert entry at {@code pos} using a value slice from {@code valueBuf}. Identical to
   * {@link #insertAtSuffix} apart from consuming a range rather than a stand-alone array.
   */
  private boolean insertAtSuffixRange(int pos, byte[] keyBuf, int suffixOffset, int suffixLen, byte[] valueBuf,
      int valueOff, int valueLen) {
    requireStorableLengths(suffixLen, valueLen);
    if (entryCount >= MAX_ENTRIES) {
      return false;
    }

    ensureMutableSlotMemory();

    final int entrySize = 2 + suffixLen + 2 + valueLen;

    if (usedSlotMemorySize + entrySize > slotMemory.byteSize()) {
      compact();
      if (usedSlotMemorySize + entrySize > slotMemory.byteSize()) {
        return false;
      }
    }

    if (pos < entryCount) {
      System.arraycopy(slotOffsets, pos, slotOffsets, pos + 1, entryCount - pos);
      shiftDirtyBitmapForInsert(pos);
    }

    int offset = usedSlotMemorySize;
    slotOffsets[pos] = slotStart(offset);

    slotMemory.set(JAVA_SHORT_UNALIGNED, offset, (short) suffixLen);
    offset += 2;
    if (suffixLen > 0) {
      MemorySegment.copy(keyBuf, suffixOffset, slotMemory, ValueLayout.JAVA_BYTE, offset, suffixLen);
    }
    offset += suffixLen;
    slotMemory.set(JAVA_SHORT_UNALIGNED, offset, (short) valueLen);
    offset += 2;
    if (valueLen > 0) {
      MemorySegment.copy(valueBuf, valueOff, slotMemory, ValueLayout.JAVA_BYTE, offset, valueLen);
    }

    usedSlotMemorySize += entrySize;
    entryCount++;
    markEntryDirty(pos);
    discBitCount = 0;

    return true;
  }

  /**
   * MemorySegment-native variant of {@link #putRange(byte[], byte[], int, int)}: consumes the value
   * directly from an off-heap {@code MemorySegment} — no intermediate byte[]. Matches the pattern
   * {@link io.sirix.page.KeyValueLeafPage} uses for writing slot payloads straight from off-heap
   * buffers.
   *
   * <p>
   * HFT use case: the projection builder serialises into a reusable off-heap scratch segment, then
   * slices 4 KB ranges from that segment directly into the HOT leaf's {@code slotMemory} via
   * {@link MemorySegment#copy(MemorySegment, long, MemorySegment, long, long)}. Zero heap allocation
   * per chunk, zero GC pressure at commit time.
   */
  public boolean putRange(byte[] key, MemorySegment valueSrc, long valueOff, int valueLen) {
    Objects.requireNonNull(key);
    Objects.requireNonNull(valueSrc);
    if (valueOff < 0 || valueLen < 0 || valueOff + valueLen > valueSrc.byteSize()) {
      throw new IndexOutOfBoundsException(
          "valueOff=" + valueOff + " valueLen=" + valueLen + " segBytes=" + valueSrc.byteSize());
    }

    if (!handlePrefixForInsert(key, key.length, valueLen)) {
      return false; // shortening the prefix does not fit — page full, caller splits
    }

    int index = findEntry(key);
    if (index >= 0) {
      return false;
    }

    int insertPos = -(index + 1);
    final int suffixLen = key.length - commonPrefixLen;
    return insertAtSuffixSegmentRange(insertPos, key, commonPrefixLen, suffixLen, valueSrc, valueOff, valueLen);
  }

  private boolean insertAtSuffixSegmentRange(final int pos, final byte[] keyBuf, final int suffixOffset,
      final int suffixLen, final MemorySegment valueSrc, final long valueOff, final int valueLen) {
    final int valueStart = insertSlot(pos, keyBuf, suffixOffset, suffixLen, valueLen);
    if (valueStart == NO_ROOM) {
      return false;
    }
    if (valueLen > 0) {
      MemorySegment.copy(valueSrc, valueOff, slotMemory, valueStart, valueLen);
    }
    return true;
  }

  /** Insert an entry whose value is the one {@code ref} resolves in {@code source}. */
  private boolean insertAtSuffixSegmentRange(final int pos, final byte[] keyBuf, final int suffixOffset,
      final int suffixLen, final HOTLeafPage source, final long ref) {
    final int valueStart = insertSlot(pos, keyBuf, suffixOffset, suffixLen, refLength(ref));
    if (valueStart == NO_ROOM) {
      return false;
    }
    source.copyRefInto(ref, slotMemory, valueStart);
    return true;
  }

  /**
   * Make room for an entry, write its key and value length, and return where its value goes, or
   * {@link #NO_ROOM}.
   */
  private int insertSlot(final int pos, final byte[] keyBuf, final int suffixOffset, final int suffixLen,
      final int valueLen) {
    requireStorableLengths(suffixLen, valueLen);
    if (entryCount >= MAX_ENTRIES) {
      return NO_ROOM;
    }

    ensureMutableSlotMemory();

    final int entrySize = 2 + suffixLen + 2 + valueLen;

    if (usedSlotMemorySize + entrySize > slotMemory.byteSize()) {
      compact();
      if (usedSlotMemorySize + entrySize > slotMemory.byteSize()) {
        return NO_ROOM;
      }
    }

    if (pos < entryCount) {
      System.arraycopy(slotOffsets, pos, slotOffsets, pos + 1, entryCount - pos);
      shiftDirtyBitmapForInsert(pos);
    }

    int offset = usedSlotMemorySize;
    slotOffsets[pos] = slotStart(offset);

    slotMemory.set(JAVA_SHORT_UNALIGNED, offset, (short) suffixLen);
    offset += 2;
    if (suffixLen > 0) {
      MemorySegment.copy(keyBuf, suffixOffset, slotMemory, ValueLayout.JAVA_BYTE, offset, suffixLen);
    }
    offset += suffixLen;
    slotMemory.set(JAVA_SHORT_UNALIGNED, offset, (short) valueLen);
    offset += 2;

    usedSlotMemorySize += entrySize;
    entryCount++;
    markEntryDirty(pos);
    discBitCount = 0;

    return offset;
  }

  /**
   * MemorySegment-native variant of {@link #updateValueRange(int, byte[], int, int)}: in-place update
   * from an off-heap segment range. Returns {@code true} when the new value is no larger than the
   * existing slot. Growth falls back to the caller's copying path.
   */
  public boolean updateValueRange(int index, MemorySegment valueSrc, long valueOff, int valueLen) {
    if (index < 0 || index >= entryCount) {
      throw new IndexOutOfBoundsException("index=" + index + " entryCount=" + entryCount);
    }
    if (valueOff < 0 || valueLen < 0 || valueOff > valueSrc.byteSize() - valueLen) {
      throw new IndexOutOfBoundsException(
          "valueOff=" + valueOff + " valueLen=" + valueLen + " segBytes=" + valueSrc.byteSize());
    }
    ensureMutableSlotMemory();
    final int entryOffset = slotOffsets[index];
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, entryOffset));
    final int valueLenOffset = entryOffset + 2 + suffixLen;
    final int oldValueLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, valueLenOffset));
    if (valueLen <= oldValueLen) {
      if (valueLen > 0) {
        MemorySegment.copy(valueSrc, valueOff, slotMemory, valueLenOffset + 2, valueLen);
      }
      finishValueRangeUpdate(index, valueLenOffset, oldValueLen, valueLen);
      return true;
    }
    return false;
  }

  /**
   * Allocation-free variant of {@link #updateValue(int, byte[])}: writes
   * {@code [valueOff, valueOff+valueLen)} from {@code valueBuf} as the new value for the entry at
   * {@code index}. Equal-size and shrinking values are copied in place. Growth uses a tail extension,
   * append, or a single compact-and-replace pass without materializing an exact-sized carrier array.
   * The source range is never retained.
   *
   * <p>
   * All source and slot ranges are validated before logical metadata is published. The compacting arm
   * stages bytes and offsets in thread-local storage disjoint from the packed-merge source scratch,
   * so compaction cannot overwrite a pending replacement. If the compacted result does not fit, this
   * method returns {@code false} with the old logical value intact.
   * </p>
   */
  public boolean updateValueRange(int index, byte[] valueBuf, int valueOff, int valueLen) {
    if (index < 0 || index >= entryCount) {
      throw new IndexOutOfBoundsException("index=" + index + " entryCount=" + entryCount);
    }
    Objects.requireNonNull(valueBuf, "valueBuf");
    if (valueOff < 0 || valueLen < 0 || valueOff > valueBuf.length - valueLen) {
      throw new IndexOutOfBoundsException(
          "valueOff=" + valueOff + " valueLen=" + valueLen + " valueBuf.length=" + valueBuf.length);
    }
    if (valueLen > MAX_KEY_VALUE_LENGTH) {
      throw new IllegalArgumentException("Value length " + valueLen + " exceeds maximum " + MAX_KEY_VALUE_LENGTH);
    }
    ensureMutableSlotMemory();
    int entryOffset = slotOffsets[index];
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, entryOffset));
    final int valueLenOffset = entryOffset + 2 + suffixLen;
    final int oldValueLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, valueLenOffset));

    if (valueLen <= oldValueLen) {
      // In-place update — equal-size projection rewrites and shrinking packed posting lists both
      // reuse the current slot. Zero growth, zero compaction, and no retained value slice.
      if (valueLen > 0) {
        MemorySegment.copy(valueBuf, valueOff, slotMemory, ValueLayout.JAVA_BYTE, valueLenOffset + 2, valueLen);
      }
      finishValueRangeUpdate(index, valueLenOffset, oldValueLen, valueLen);
      return true;
    }

    final int growth = valueLen - oldValueLen;
    final int oldEntryEnd = valueLenOffset + 2 + oldValueLen;
    if (oldEntryEnd == usedSlotMemorySize && growth <= slotMemory.byteSize() - usedSlotMemorySize) {
      // Tail entry: extend it directly. Copy-before-length publication leaves the old value readable
      // if a copy failure occurs.
      MemorySegment.copy(valueBuf, valueOff, slotMemory, ValueLayout.JAVA_BYTE, valueLenOffset + 2, valueLen);
      finishValueRangeUpdate(index, valueLenOffset, oldValueLen, valueLen);
      return true;
    }

    final int newEntrySize = 2 + suffixLen + 2 + valueLen;
    if (newEntrySize <= slotMemory.byteSize() - usedSlotMemorySize) {
      // Fast non-tail growth: append a fully formed replacement and publish its offset only after
      // both suffix and value copies have completed.
      final int newEntryOffset = usedSlotMemorySize;
      slotMemory.set(JAVA_SHORT_UNALIGNED, newEntryOffset, (short) suffixLen);
      if (suffixLen > 0) {
        MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, entryOffset + 2, slotMemory, ValueLayout.JAVA_BYTE,
            newEntryOffset + 2, suffixLen);
      }
      final int newValueLenOffset = newEntryOffset + 2 + suffixLen;
      slotMemory.set(JAVA_SHORT_UNALIGNED, newValueLenOffset, (short) valueLen);
      MemorySegment.copy(valueBuf, valueOff, slotMemory, ValueLayout.JAVA_BYTE, newValueLenOffset + 2, valueLen);
      slotOffsets[index] = slotStart(newEntryOffset);
      usedSlotMemorySize += newEntrySize;
      markEntryDirty(index);
      return true;
    }

    return compactAndReplaceValueRange(index, valueBuf, valueOff, valueLen);
  }

  /** Compact all live entries while substituting one growing value, then publish in one step. */
  private boolean compactAndReplaceValueRange(final int replacementIndex, final byte[] valueBuf, final int valueOff,
      final int valueLen) {
    final long capacity = slotMemory.byteSize();
    int compactedSize = 0;

    // Validate every resident slot and compute the final live size before touching either page
    // metadata or the caller's source range.
    for (int i = 0; i < entryCount; i++) {
      final int oldOffset = slotOffsets[i];
      final long valueRef = valueRef(i);
      final int oldValueLen = refLength(valueRef);
      if (oldValueLen < 0) {
        throw new IllegalStateException("HOT leaf " + recordPageKey + " has an unreadable value at slot " + i);
      }
      final int oldSuffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, oldOffset));
      final int oldEntrySize = Math.addExact(Math.addExact(2 + oldSuffixLen, 2), oldValueLen);
      if (oldOffset > usedSlotMemorySize - oldEntrySize) {
        throw new IllegalStateException(
            "HOT leaf " + recordPageKey + " slot " + i + " extends beyond used slot memory");
      }
      final int resultEntrySize = i == replacementIndex
          ? Math.addExact(Math.addExact(2 + oldSuffixLen, 2), valueLen)
          : oldEntrySize;
      compactedSize = Math.addExact(compactedSize, resultEntrySize);
    }
    if (compactedSize > capacity) {
      return false;
    }

    byte[] compacted = COMPACT_SCRATCH.get();
    final boolean sourceAliasesPrimaryScratch = compacted == valueBuf;
    if (sourceAliasesPrimaryScratch) {
      // The ordinary packed merge uses a separate ThreadLocal, but keep the public range API safe
      // for an internal caller that deliberately hands the compaction buffer back as its source.
      compacted = COMPACT_ALIAS_SCRATCH.get();
    }
    if (compacted.length < compactedSize) {
      compacted = new byte[compactedSize];
      if (sourceAliasesPrimaryScratch) {
        COMPACT_ALIAS_SCRATCH.set(compacted);
      } else {
        COMPACT_SCRATCH.set(compacted);
      }
    }
    final char[] relocatedOffsets = COMPACT_OFFSETS_SCRATCH.get();

    int newOffset = 0;
    for (int i = 0; i < entryCount; i++) {
      relocatedOffsets[i] = slotStart(newOffset);
      final int oldOffset = slotOffsets[i];
      final int oldSuffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, oldOffset));
      final int oldValueLenOffset = oldOffset + 2 + oldSuffixLen;
      final int oldValueLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, oldValueLenOffset));

      if (i == replacementIndex) {
        compacted[newOffset] = (byte) (oldSuffixLen & 0xFF);
        compacted[newOffset + 1] = (byte) ((oldSuffixLen >>> 8) & 0xFF);
        if (oldSuffixLen > 0) {
          MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, oldOffset + 2, compacted, newOffset + 2, oldSuffixLen);
        }
        final int newValueLenOffset = newOffset + 2 + oldSuffixLen;
        compacted[newValueLenOffset] = (byte) (valueLen & 0xFF);
        compacted[newValueLenOffset + 1] = (byte) ((valueLen >>> 8) & 0xFF);
        System.arraycopy(valueBuf, valueOff, compacted, newValueLenOffset + 2, valueLen);
        newOffset += 2 + oldSuffixLen + 2 + valueLen;
      } else {
        final int entrySize = 2 + oldSuffixLen + 2 + oldValueLen;
        MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, oldOffset, compacted, newOffset, entrySize);
        newOffset += entrySize;
      }
    }
    if (newOffset != compactedSize) {
      throw new IllegalStateException(
          "HOT compacting replacement size drift: expected " + compactedSize + " but wrote " + newOffset);
    }

    // No potentially failing range computation remains: publish the staged bytes, then offsets and
    // size. The old logical metadata remains untouched until the complete replacement is available.
    MemorySegment.copy(compacted, 0, slotMemory, ValueLayout.JAVA_BYTE, 0, compactedSize);
    System.arraycopy(relocatedOffsets, 0, slotOffsets, 0, entryCount);
    usedSlotMemorySize = compactedSize;
    markEntryDirty(replacementIndex);
    return true;
  }

  /** Publish a completed in-place range copy into the slot's logical metadata. */
  private void finishValueRangeUpdate(final int index, final int valueLenOffset, final int oldValueLen,
      final int valueLen) {
    // Copying precedes the length store, so an exception cannot publish a shorter, incomplete value.
    slotMemory.set(JAVA_SHORT_UNALIGNED, valueLenOffset, (short) valueLen);
    final int oldValueEnd = valueLenOffset + 2 + oldValueLen;
    if (oldValueEnd == usedSlotMemorySize) {
      // Adjust a resized tail immediately. A non-tail shrink remains a harmless hole that the
      // compacting replacement/insert paths recover when space is next needed.
      usedSlotMemorySize -= oldValueLen - valueLen;
    }
    markEntryDirty(index);
    discBitCount = 0;
  }

  /**
   * Establish or shorten the common prefix so that it covers a key about to be stored.
   *
   * <p>
   * On first insert: commonPrefix = key (suffix = empty). On subsequent inserts: if LCP(key,
   * commonPrefix) &lt; commonPrefixLen, shrink prefix and extend all existing suffixes.
   * </p>
   *
   * <p>
   * Shortening the prefix grows <em>every</em> resident entry, so it is a space-consuming step that
   * can fail exactly like the insert it prepares. A resident key always carries the whole prefix; a
   * key that shortens it is therefore absent, and the entry the caller is about to add —
   * {@code [u16][suffix][u16][valueLen bytes]} — is known here. The prefix is shortened only when the
   * rebuilt residents <em>and</em> that pending entry fit, so an entry that is refused never leaves a
   * shortened prefix, or the cost of a rebuild, behind.
   * </p>
   *
   * @param key buffer holding the key
   * @param keyLen number of valid bytes in {@code key}
   * @param valueLen length of the value the caller stores if {@code key} is absent
   * @return {@code true} if the prefix covers {@code key}; {@code false} if shortening it cannot fit
   *         — the leaf is unchanged and the caller must report the entry as not fitting
   * @throws IllegalArgumentException if the prefix must shrink and the pending suffix or value
   *         exceeds {@link #MAX_KEY_VALUE_LENGTH}
   */
  private boolean handlePrefixForInsert(final byte[] key, final int keyLen, final int valueLen) {
    if (binarySearchOnly || packedBody != null) {
      ensureMutableSlotMemorySlow();
    }
    if (entryCount == 0) {
      // First entry: set prefix to entire key
      commonPrefix = Arrays.copyOfRange(key, 0, keyLen);
      commonPrefixLen = keyLen;
      return true;
    }

    // Compute LCP of key with current prefix
    final int lcp = longestCommonPrefix(commonPrefix, commonPrefixLen, key, keyLen);

    if (lcp >= commonPrefixLen) {
      return true;
    }
    // Prefix must shrink — extend all existing suffixes
    return rebuildForShorterPrefix(lcp, keyLen - lcp, valueLen);
  }

  /**
   * Compute the longest common prefix length between two byte sequences.
   */
  private static int longestCommonPrefix(byte[] a, int aLen, byte[] b, int bLen) {
    final int minLen = Math.min(aLen, bLen);
    for (int i = 0; i < minLen; i++) {
      if (a[i] != b[i]) {
        return i;
      }
    }
    return minLen;
  }

  /**
   * Rebuild the page with a shorter common prefix. All existing suffixes are extended by prepending
   * the bytes that were removed from the prefix.
   *
   * <p>
   * This is expensive (rewrites all entries) but rare — it only happens when a key arrives that
   * shares fewer bytes with the common prefix than all existing entries. After a trie split, this
   * becomes impossible because the discriminative bit will separate such keys.
   * </p>
   *
   * <p>
   * <b>Capacity.</b> Every resident grows by the reclaimed prefix bytes, so the rebuilt image is
   * {@code liveBytes + entryCount * (commonPrefixLen - newPrefixLen)} and can exceed the frame even
   * when the pending entry alone is tiny (a few dozen large values fill a leaf; a handful of bytes
   * per entry then tips it over). The image is sized <em>before</em> anything is written: if it does
   * not fit together with the pending entry, the rebuild is refused and the leaf is left exactly as
   * it was, so the caller takes its ordinary "leaf is full" path (split, skipped consolidation,
   * multi-page rebuild). Only live bytes count — the rebuild repacks the heap, reclaiming dead bytes
   * as {@link #compact()} would.
   * </p>
   *
   * <p>
   * <b>Atomicity.</b> Bytes are staged in the compaction scratch and offsets in
   * {@link #COMPACT_OFFSETS_SCRATCH}; slot memory, offsets, used size and prefix are published only
   * after every entry has been validated and copied. A refusal or a corrupt slot therefore never
   * leaves relocated offsets pointing at un-relocated bytes.
   * </p>
   *
   * @param newPrefixLen the new (shorter) prefix length
   * @param pendingSuffixLen suffix length, under the new prefix, of the entry that forces the rebuild
   * @param pendingValueLen value length of that entry
   * @return {@code true} if the page was rebuilt; {@code false} if the rebuilt residents plus the
   *         pending entry exceed the frame or the residents alone exceed the staging scratch, the
   *         entry limit is reached, or a rebuilt suffix would not be representable — the page is
   *         unchanged
   * @throws IllegalArgumentException if the pending suffix or value exceeds
   *         {@link #MAX_KEY_VALUE_LENGTH}
   * @throws IllegalStateException if a resident slot is corrupt
   */
  private boolean rebuildForShorterPrefix(final int newPrefixLen, final int pendingSuffixLen,
      final int pendingValueLen) {
    if (newPrefixLen >= commonPrefixLen) {
      return true; // No change needed
    }
    // The insert step rejects these after the rebuild; reject them before it, in the same order, so
    // an entry that cannot be stored never costs a rebuild nor leaves a shortened prefix behind.
    requireStorableLengths(pendingSuffixLen, pendingValueLen);
    if (entryCount >= MAX_ENTRIES) {
      return false;
    }

    ensureMutableSlotMemory();

    // The bytes being removed from the prefix that must be prepended to each suffix
    final int extensionLen = commonPrefixLen - newPrefixLen;

    // Pass 1: validate every resident slot and size the rebuilt image. Nothing is mutated here.
    int rebuiltSize = 0;
    for (int i = 0; i < entryCount; i++) {
      final int oldOffset = slotOffsets[i];
      if (oldOffset < 0 || oldOffset > usedSlotMemorySize - 4) {
        throw new IllegalStateException("HOT leaf " + recordPageKey + " has invalid slot offset " + oldOffset
            + " at entry " + i + " (used=" + usedSlotMemorySize + ')');
      }
      final int oldSuffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, oldOffset));
      final int valueOffset = oldOffset + 2 + oldSuffixLen;
      if (valueOffset > usedSlotMemorySize - 2) {
        throw new IllegalStateException("HOT leaf " + recordPageKey + " has truncated key suffix at entry " + i);
      }
      final int valueLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, valueOffset));
      if (valueLen > usedSlotMemorySize - valueOffset - 2) {
        throw new IllegalStateException("HOT leaf " + recordPageKey + " has truncated value at entry " + i);
      }
      final int newSuffixLen = extensionLen + oldSuffixLen;
      if (newSuffixLen > MAX_KEY_VALUE_LENGTH) {
        return false; // not representable in the u16 length field: this key cannot share the leaf
      }
      rebuiltSize = Math.addExact(rebuiltSize, 2 + newSuffixLen + 2 + valueLen);
    }
    // Two buffers bound the rebuild: the frame must hold the image plus the pending entry, and the
    // staging scratch must hold the image. Both are DEFAULT_SIZE, so the second bound only bites for
    // a frame a caller sized past it; such a frame is refused like any other overflow, never grown
    // into.
    final byte[] scratch = COMPACT_SCRATCH.get();
    final long pendingEntrySize = 2L + pendingSuffixLen + 2L + pendingValueLen;
    if (rebuiltSize + pendingEntrySize > slotMemory.byteSize() || rebuiltSize > scratch.length) {
      HOTIncrementalInsert.PREFIX_SHRINK_REFUSED_FOR_CAPACITY.incrementAndGet();
      return false;
    }

    // Pass 2: stage the rebuilt entries. Use scratch buffers to avoid per-entry allocation.
    final char[] relocatedOffsets = COMPACT_OFFSETS_SCRATCH.get();
    int newOffset = 0;

    for (int i = 0; i < entryCount; i++) {
      final int oldOffset = slotOffsets[i];
      final int oldSuffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, oldOffset));
      final int valueOffset = oldOffset + 2 + oldSuffixLen;
      final int valueLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, valueOffset));

      final int newSuffixLen = extensionLen + oldSuffixLen;
      final int newEntrySize = 2 + newSuffixLen + 2 + valueLen;

      // Write new entry: [u16 newSuffixLen][extension][oldSuffix][u16 valueLen][value]
      scratch[newOffset] = (byte) (newSuffixLen & 0xFF);
      scratch[newOffset + 1] = (byte) ((newSuffixLen >>> 8) & 0xFF);
      System.arraycopy(commonPrefix, newPrefixLen, scratch, newOffset + 2, extensionLen);
      MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, oldOffset + 2, scratch, newOffset + 2 + extensionLen,
          oldSuffixLen);
      // Copy value length and value bytes
      MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, valueOffset, scratch, newOffset + 2 + newSuffixLen,
          2 + valueLen);

      relocatedOffsets[i] = slotStart(newOffset);
      newOffset += newEntrySize;
    }
    if (newOffset != rebuiltSize) {
      throw new IllegalStateException(
          "HOT prefix rebuild size drift: expected " + rebuiltSize + " but staged " + newOffset);
    }

    // Publish: no failing computation remains. Bytes first, then the offsets and size that address
    // them, then the prefix they are relative to.
    MemorySegment.copy(scratch, 0, slotMemory, ValueLayout.JAVA_BYTE, 0, rebuiltSize);
    System.arraycopy(relocatedOffsets, 0, slotOffsets, 0, entryCount);
    usedSlotMemorySize = rebuiltSize;

    // Update prefix
    commonPrefix = Arrays.copyOf(commonPrefix, newPrefixLen);
    commonPrefixLen = newPrefixLen;

    // Invalidate PEXT index (disc bits over suffixes changed)
    discBitCount = 0;
    return true;
  }

  /**
   * Reject a suffix or value whose length does not fit the entry's u16 length fields.
   *
   * @throws IllegalArgumentException if either length exceeds {@link #MAX_KEY_VALUE_LENGTH}
   */
  private static void requireStorableLengths(final int suffixLen, final int valueLen) {
    if (suffixLen > MAX_KEY_VALUE_LENGTH) {
      throw new IllegalArgumentException("Suffix length " + suffixLen + " exceeds maximum " + MAX_KEY_VALUE_LENGTH);
    }
    if (valueLen > MAX_KEY_VALUE_LENGTH) {
      throw new IllegalArgumentException("Value length " + valueLen + " exceeds maximum " + MAX_KEY_VALUE_LENGTH);
    }
  }

  /**
   * Insert entry at specified position. Extracts suffix from full key.
   *
   * @param pos insertion position
   * @param key the full key
   * @param value the value
   * @return true if successful
   */
  private boolean insertAtWithKey(int pos, byte[] key, byte[] value) {
    return insertAtWithKey(pos, key, key.length, value);
  }

  private boolean insertAtWithKey(int pos, byte[] key, int keyLen, byte[] value) {
    // Extract suffix
    final int suffixLen = keyLen - commonPrefixLen;
    return insertAtSuffix(pos, key, commonPrefixLen, suffixLen, value);
  }

  /**
   * Insert entry at specified position using a suffix slice from a key array.
   *
   * @param pos insertion position
   * @param keyBuf buffer containing the key (suffix starts at suffixOffset)
   * @param suffixOffset offset into keyBuf where suffix starts
   * @param suffixLen length of the suffix
   * @param value the value
   * @return true if successful
   * @throws IllegalArgumentException if suffix or value length exceeds 65535 bytes
   */
  private boolean insertAtSuffix(int pos, byte[] keyBuf, int suffixOffset, int suffixLen, byte[] value) {
    requireStorableLengths(suffixLen, value.length);
    if (entryCount >= MAX_ENTRIES) {
      return false; // Page full, needs split
    }

    ensureMutableSlotMemory();

    // Calculate entry size: [u16 suffixLen][suffix][u16 valueLen][value]
    final int entrySize = 2 + suffixLen + 2 + value.length;

    if (usedSlotMemorySize + entrySize > slotMemory.byteSize()) {
      compact();
      if (usedSlotMemorySize + entrySize > slotMemory.byteSize()) {
        return false;
      }
    }

    // Shift offsets to make room
    if (pos < entryCount) {
      System.arraycopy(slotOffsets, pos, slotOffsets, pos + 1, entryCount - pos);
      shiftDirtyBitmapForInsert(pos);
    }

    // Write entry to slotMemory
    int offset = usedSlotMemorySize;
    slotOffsets[pos] = slotStart(offset);

    slotMemory.set(JAVA_SHORT_UNALIGNED, offset, (short) suffixLen);
    offset += 2;
    if (suffixLen > 0) {
      MemorySegment.copy(keyBuf, suffixOffset, slotMemory, ValueLayout.JAVA_BYTE, offset, suffixLen);
    }
    offset += suffixLen;
    slotMemory.set(JAVA_SHORT_UNALIGNED, offset, (short) value.length);
    offset += 2;
    if (value.length > 0) {
      MemorySegment.copy(value, 0, slotMemory, ValueLayout.JAVA_BYTE, offset, value.length);
    }

    usedSlotMemorySize += entrySize;
    entryCount++;
    markEntryDirty(pos);

    // Invalidate PEXT index
    discBitCount = 0;

    return true;
  }

  /**
   * Check if the page needs to be split. This returns true if either: - Entry count has reached the
   * maximum, or - Slot memory is nearly full (less than MIN_ENTRY_SPACE remaining)
   *
   * @return true if page is full and needs splitting
   */
  public boolean needsSplit() {
    // Minimum space needed for a typical entry (key + value)
    // This should be conservative enough to trigger splits before insertAt fails
    final int MIN_ENTRY_SPACE = 128; // 2 + 32 (key) + 2 + 92 (value) typical

    if (entryCount >= MAX_ENTRIES) {
      return true;
    }

    // Also need to split if slot memory is nearly full
    long remainingSpace = slotMemory.byteSize() - usedSlotMemorySize;
    return remainingSpace < MIN_ENTRY_SPACE;
  }

  /**
   * Check if this page can be split (has at least 2 entries).
   *
   * <p>
   * A page with only 1 entry cannot be split using the normal splitting algorithm. This typically
   * happens when many identical keys are merged into a single entry with a very large value.
   * </p>
   *
   * @return true if the page can be split (has >= 2 entries)
   */
  public boolean canSplit() {
    return entryCount >= 2;
  }

  /**
   * Check if an entry with the given key and value would fit in this page.
   *
   * @param key the full key bytes
   * @param value the value bytes
   * @return true if the entry would fit
   */
  public boolean canFit(byte[] key, byte[] value) {
    if (entryCount >= MAX_ENTRIES) {
      return false;
    }

    // Suffix = key after common prefix
    final int lcp = longestCommonPrefix(commonPrefix, commonPrefixLen, key, key.length);
    final int suffixLen = key.length - lcp;
    // Calculate entry size: [u16 suffixLen][suffix][u16 valueLen][value]
    final int entrySize = 2 + suffixLen + 2 + value.length;
    // Check against physical capacity — insertAt will auto-compact if needed,
    // so use DEFAULT_SIZE as the upper bound rather than current usedSlotMemorySize
    return entrySize <= slotMemory.byteSize();
  }

  /**
   * Get the remaining space in this page's slot memory.
   *
   * @return remaining space in bytes
   */
  public long getRemainingSpace() {
    return slotMemory.byteSize() - usedSlotMemorySize;
  }

  /**
   * Ensure the slot memory is full-size ({@link #DEFAULT_SIZE}) for mutation. Zero-copy deserialized
   * pages have a slotMemory sized to exactly {@code usedSlotMemorySize}, which prevents any new
   * inserts. This method lazily re-allocates to DEFAULT_SIZE, copying existing data, so the page
   * becomes mutable.
   */
  private void ensureMutableSlotMemory() {
    if (!binarySearchOnly && packedBody == null && slotMemory.byteSize() >= DEFAULT_SIZE) {
      return;
    }
    ensureMutableSlotMemorySlow();
  }

  /** Cold first-mutation path; the monitor never touches an already-mutable leaf's hot write path. */
  private void ensureMutableSlotMemorySlow() {
    if (!acquireGuard()) {
      throw new IllegalStateException("Cannot make a closed HOT leaf mutable");
    }
    try {
      synchronized (this) {
        assert !binarySearchOnly : "Compact HOT fragments are immutable; mutate a copy";
        if (binarySearchOnly || packedBody != null) {
          throw new IllegalStateException("Encoded or compact HOT images are immutable; mutate a copy");
        }
        // The single writer reaches this point only for a short image; encoded images were refused.
        final MemorySegmentAllocator allocator = Allocators.getInstance();
        // Construct the ownership handle before acquiring its native frame. The ordinary production
        // path therefore cannot fail with a Java-heap allocation between publication and releaser swap.
        final AllocatorSegmentReleaser newFrame = new AllocatorSegmentReleaser(allocator);
        boolean published = false;
        try {
          final MemorySegment previousMemory = slotMemory;
          final MemorySegment newMemory = Objects.requireNonNull(allocator.allocate(DEFAULT_SIZE));
          newFrame.bind(newMemory);
          MemorySegment.copy(previousMemory, 0, newMemory, 0, usedSlotMemorySize);
          final long coordinates = slotCoordinatesOf(newMemory, null);
          if (closed.get()) {
            throw new IllegalStateException("Cannot make a closed HOT leaf mutable");
          }

          final Runnable oldReleaser = releaser;
          // Both calls below are non-allocating and non-throwing. releaseMemory() takes the same monitor,
          // so teardown can observe only the old pair or the new pair, never a new segment with the old
          // frame owner.
          publishSlotMemory(newMemory, coordinates);
          releaser = newFrame;
          published = true;

          // The old slot becomes recyclable only after every old stamp was invalidated by publication.
          // If an external releaser reports a failure, the page remains valid and owns the new frame.
          if (oldReleaser != null) {
            oldReleaser.run();
          }
        } catch (final RuntimeException | Error failure) {
          if (!published) {
            releaseAfterFailure(failure, newFrame);
          }
          throw failure;
        }
      }
    } finally {
      releaseGuard();
    }
  }

  /**
   * Compact the page by removing fragmentation.
   *
   * <p>
   * When values are updated in place with smaller values, or entries are deleted, the page can become
   * fragmented. This method rebuilds the page with all entries packed contiguously, freeing up space.
   * </p>
   *
   * <p>
   * Uses a thread-local scratch buffer to avoid the 2×n byte[] allocations of the naive approach
   * (which would allocate 1024+ arrays for a full 512-entry page).
   * </p>
   *
   * @return the amount of space reclaimed
   */
  public int compact() {
    if (binarySearchOnly || packedBody != null) {
      ensureMutableSlotMemorySlow();
    }
    if (entryCount == 0) {
      final int reclaimed = usedSlotMemorySize;
      usedSlotMemorySize = 0;
      return reclaimed;
    }

    // Use a thread-local scratch buffer to hold a compacted snapshot of the data.
    // This is O(usedSlotMemorySize) memory touch but only one allocation (the ThreadLocal byte[]).
    byte[] scratch = COMPACT_SCRATCH.get();
    if (scratch.length < usedSlotMemorySize) {
      scratch = new byte[usedSlotMemorySize];
      COMPACT_SCRATCH.set(scratch);
    }

    // Copy all entries into scratch in sorted (slot) order, staging new offsets separately. Never
    // publish slotOffsets while validation/copying can still fail: a partially rewritten offset table
    // would point at the old native bytes with a mixture of old and new coordinates.
    final char[] relocatedOffsets = COMPACT_OFFSETS_SCRATCH.get();
    int newOffset = 0;
    for (int i = 0; i < entryCount; i++) {
      final int oldOffset = slotOffsets[i];
      if (oldOffset < 0 || oldOffset > usedSlotMemorySize - 4) {
        throw new IllegalStateException("HOT leaf " + recordPageKey + " has invalid slot offset " + oldOffset
            + " at entry " + i + " (used=" + usedSlotMemorySize + ')');
      }
      final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, oldOffset));
      final int valueLengthOffset = Math.addExact(oldOffset, Math.addExact(2, suffixLen));
      if (valueLengthOffset < 0 || valueLengthOffset > usedSlotMemorySize - 2) {
        throw new IllegalStateException("HOT leaf " + recordPageKey + " has truncated key suffix at entry " + i);
      }
      final int valueLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, valueLengthOffset));
      final int entrySize = Math.addExact(Math.addExact(2 + suffixLen, 2), valueLen);
      if (entrySize > usedSlotMemorySize - oldOffset) {
        throw new IllegalStateException("HOT leaf " + recordPageKey + " has truncated value at entry " + i);
      }
      final int nextOffset = Math.addExact(newOffset, entrySize);
      if (nextOffset > scratch.length) {
        throw new IllegalStateException("HOT leaf " + recordPageKey + " compaction exceeds scratch capacity: "
            + nextOffset + " > " + scratch.length);
      }

      // Bulk-copy the raw entry bytes [u16 suffixLen][suffix][u16 valueLen][value]
      MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, oldOffset, scratch, newOffset, entrySize);
      relocatedOffsets[i] = slotStart(newOffset);
      newOffset = nextOffset;
    }

    // Bulk-copy compacted data back to slotMemory
    final int oldUsed = usedSlotMemorySize;
    if (newOffset > oldUsed) {
      throw new IllegalStateException("compact() grew data: " + newOffset + " > " + oldUsed);
    }
    MemorySegment.copy(scratch, 0, slotMemory, ValueLayout.JAVA_BYTE, 0, newOffset);
    System.arraycopy(relocatedOffsets, 0, slotOffsets, 0, entryCount);
    usedSlotMemorySize = newOffset;

    return oldUsed - usedSlotMemorySize;
  }

  /**
   * Get entry count.
   *
   * @return number of entries
   */
  public int getEntryCount() {
    return entryCount;
  }

  /**
   * Phase 6a — Check whether bit at MSB-first absolute position {@code absBit} is constant across all
   * keys in this leaf. Returns:
   * <ul>
   * <li>0 — all keys have bit {@code absBit} = 0</li>
   * <li>1 — all keys have bit {@code absBit} = 1</li>
   * <li>-1 — leaf is β-mixed at this bit (= some keys have 0, some have 1) OR leaf is empty</li>
   * </ul>
   *
   * <p>
   * O(N) scan over leaf entries. Keys past their length contribute 0 to the bit lookup (= bit
   * position beyond key length is treated as 0).
   *
   * <p>
   * Used by writer-side validation to determine whether extending an ancestor's mask with bit
   * {@code absBit} would preserve β-constancy at this leaf without splitting.
   */
  public int isBitConstantAtAbsBit(int absBit) {
    if (absBit < 0 || entryCount == 0)
      return -1;
    boolean seen0 = false;
    boolean seen1 = false;
    for (int i = 0; i < entryCount; i++) {
      final byte[] key = getKey(i);
      if (key == null)
        continue;
      final int bytePos = absBit / 8;
      final int bitInByte = absBit % 8;
      final boolean bitSet = (bytePos < key.length) && ((key[bytePos] & (1 << (7 - bitInByte))) != 0);
      if (bitSet)
        seen1 = true;
      else
        seen0 = true;
      if (seen0 && seen1)
        return -1;
    }
    if (seen1 && !seen0)
      return 1;
    if (seen0 && !seen1)
      return 0;
    return -1;
  }

  // ===== Phase 7a — owned-bits metadata API =====

  /**
   * Set the leaf's ancestor-owned bits (= absolute MSB-first bit positions captured by any ancestor
   * mask on the path to this leaf). Each owned bit must be β-constant across all keys in the leaf;
   * {@code ownedValues[i]} provides the constant value 0/1 for owned bit {@code ownedBits[i]}.
   *
   * <p>
   * Arrays must be the same length; {@code ownedBits} must be sorted ascending. Caller is responsible
   * for verifying that the constraint actually holds; this method just records the metadata. Empty
   * arrays mean that no ancestor-owned constraint is recorded.
   */
  public void setAncestorOwnedBits(int[] ownedBits, byte[] ownedValues) {
    if (ownedBits == null || ownedBits.length == 0) {
      this.ancestorOwnedBits = EMPTY_BITS;
      this.ancestorOwnedValues = EMPTY_VALUES;
      return;
    }
    if (ownedValues == null || ownedValues.length != ownedBits.length) {
      throw new IllegalArgumentException("ownedValues length must match ownedBits length");
    }
    // Verify sorted ascending (= MSB-first absolute bit positions).
    for (int i = 1; i < ownedBits.length; i++) {
      if (ownedBits[i] <= ownedBits[i - 1]) {
        throw new IllegalArgumentException(
            "ownedBits must be sorted strictly ascending; got " + ownedBits[i - 1] + " followed by " + ownedBits[i]);
      }
    }
    this.ancestorOwnedBits = ownedBits.clone();
    this.ancestorOwnedValues = ownedValues.clone();
  }

  /** Returns a defensive copy of the leaf's ancestor-owned bit positions. */
  public int[] getAncestorOwnedBits() {
    return ancestorOwnedBits.length == 0
        ? EMPTY_BITS
        : ancestorOwnedBits.clone();
  }

  /** Returns a defensive copy of the leaf's ancestor-owned bit values. */
  public byte[] getAncestorOwnedValues() {
    return ancestorOwnedValues.length == 0
        ? EMPTY_VALUES
        : ancestorOwnedValues.clone();
  }

  /**
   * Check whether inserting {@code key} would violate the leaf's owned-bits constancy. Returns:
   * <ul>
   * <li>-1 — key matches all owned bits (= safe to merge);
   * <li>≥0 — the FIRST offending absolute bit position where key's value disagrees with the owned
   * constant.
   * </ul>
   *
   * <p>
   * HFT-grade: O(ownedBits.length), no allocation. Callers can use it before a merge to reject a
   * β-constancy break without mutating the leaf.
   */
  public int checkOwnedBitsAgainstKey(byte[] key) {
    return checkOwnedBitsAgainstKey(key, key == null
        ? 0
        : key.length);
  }

  /** Check ancestor-owned bits against {@code key[0..keyLen)} without trimming its backing array. */
  public int checkOwnedBitsAgainstKey(final byte[] key, final int keyLen) {
    if (key == null || ancestorOwnedBits.length == 0)
      return -1;
    Objects.checkFromIndexSize(0, keyLen, key.length);
    for (int i = 0; i < ancestorOwnedBits.length; i++) {
      final int absBit = ancestorOwnedBits[i];
      final int bytePos = absBit / 8;
      final int bitInByte = absBit % 8;
      final boolean keyBit = (bytePos < keyLen) && ((key[bytePos] & (1 << (7 - bitInByte))) != 0);
      final boolean ownedBit = ancestorOwnedValues[i] != 0;
      if (keyBit != ownedBit)
        return absBit;
    }
    return -1;
  }

  // ===== Delete operations =====

  /**
   * Posting-index tombstone value: single byte 0xFE indicating a logically deleted entry.
   *
   * <p>
   * Tombstones are required for correctness with INCREMENTAL and DIFFERENTIAL versioning: if an entry
   * were physically removed, older fragments would still contain the key and
   * {@code combineHOTLeafPages} would resurrect it. By keeping the key with a tombstone value, the
   * newer fragment "shadows" the older entry and versioning reconstruction correctly skips it.
   * </p>
   */
  private static final byte[] TOMBSTONE_VALUE = {(byte) 0xFE};

  /**
   * Opaque-slot values use a physical zero-length tombstone; the tombstone is the physically present
   * zero-length value.
   */
  private static final byte[] OPAQUE_TOMBSTONE_VALUE = new byte[0];

  /**
   * Classify one physically stored value according to this leaf's index type.
   *
   * <p>
   * Uses the packed value reference directly, so the check allocates nothing and never conflates a
   * valid zero-length opaque-slot tombstone with an unreadable slot. An unreadable value is
   * structural corruption and fails before a delete or compaction mutates the page.
   * </p>
   */
  private boolean isStoredTombstone(final int index) {
    Objects.checkIndex(index, entryCount);
    final long valueRef = valueRef(index);
    final int valueLength = refLength(valueRef);
    if (valueLength < 0) {
      throw new IllegalStateException("HOT leaf " + recordPageKey + " has an unreadable value at slot " + index);
    }
    return indexType.hasOpaqueValues()
        ? valueLength == 0
        : NodeReferencesSerializer.isTombstone(this, valueRef);
  }

  /**
   * Delete an entry by key (tombstone-based).
   *
   * <p>
   * Replaces the value with the index type's tombstone (zero length for opaque slots, {@code 0xFE}
   * for posting indexes) rather than physically removing the entry. This is essential for versioning
   * correctness: INCREMENTAL and DIFFERENTIAL modes reconstruct pages by merging fragments from
   * newest to oldest. If an entry were physically removed, the older fragment's copy would be
   * resurrected during reconstruction.
   * </p>
   *
   * @param key the key to delete
   * @return true if entry was found and tombstoned, false if not found or already tombstoned
   */
  public boolean delete(byte[] key) {
    Objects.requireNonNull(key);
    final int index = findEntry(key);
    if (index < 0) {
      return false;
    }
    return deleteAt(index);
  }

  /**
   * Delete entry at the given index (tombstone-based).
   *
   * <p>
   * Replaces the value with a tombstone marker rather than physically removing the entry. See
   * {@link #delete(byte[])} for the rationale.
   * </p>
   *
   * @param index the entry index to delete
   * @return true if the entry was tombstoned, false if index is invalid or already a tombstone
   */
  public boolean deleteAt(int index) {
    if (index < 0 || index >= entryCount) {
      return false;
    }

    if (isStoredTombstone(index)) {
      return false;
    }

    // Write tombstone value instead of physically removing the entry.
    // The key remains in the page so versioning reconstruction sees it and
    // does not resurrect the entry from older fragments.
    return updateValue(index, indexType.hasOpaqueValues()
        ? OPAQUE_TOMBSTONE_VALUE
        : TOMBSTONE_VALUE);
  }

  // ===== Merge, Update, and Copy operations for HOT index =====

  /**
   * Update the value at a given index.
   *
   * <p>
   * This is used for merging NodeReferences - the new value replaces the old.
   * </p>
   *
   * @param index the entry index
   * @param newValue the new value
   * @return true if updated, false if there wasn't enough space
   */
  public boolean updateValue(int index, byte[] newValue) {
    if (binarySearchOnly || packedBody != null) {
      ensureMutableSlotMemorySlow();
    }
    Objects.checkIndex(index, entryCount);
    Objects.requireNonNull(newValue);
    if (newValue.length > MAX_KEY_VALUE_LENGTH) {
      throw new IllegalArgumentException(
          "Value length " + newValue.length + " exceeds maximum " + MAX_KEY_VALUE_LENGTH);
    }

    // Get old entry info (suffix-based: [u16 suffixLen][suffix][u16 valueLen][value])
    final int offset = slotOffsets[index];
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
    final int valueOffset = offset + 2 + suffixLen;
    final int oldValueLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, valueOffset));

    // If new value same size or smaller, update in-place
    if (newValue.length <= oldValueLen) {
      slotMemory.set(JAVA_SHORT_UNALIGNED, valueOffset, (short) newValue.length);
      MemorySegment.copy(newValue, 0, slotMemory, ValueLayout.JAVA_BYTE, valueOffset + 2, newValue.length);
      markEntryDirty(index);
      return true;
    }

    // New value is larger - need to append and update offset
    ensureMutableSlotMemory();
    final int newEntrySize = 2 + suffixLen + 2 + newValue.length;
    if (usedSlotMemorySize + newEntrySize > slotMemory.byteSize()) {
      // The old value goes with the repack: the two need not fit the page together.
      return compactAndReplaceValueRange(index, newValue, 0, newValue.length);
    }

    // Copy suffix and new value to end of used space
    final int newOffset = usedSlotMemorySize;

    slotMemory.set(JAVA_SHORT_UNALIGNED, newOffset, (short) suffixLen);
    if (suffixLen > 0) {
      MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, offset + 2, slotMemory, ValueLayout.JAVA_BYTE,
          newOffset + 2, suffixLen);
    }
    slotMemory.set(JAVA_SHORT_UNALIGNED, newOffset + 2 + suffixLen, (short) newValue.length);
    MemorySegment.copy(newValue, 0, slotMemory, ValueLayout.JAVA_BYTE, newOffset + 2 + suffixLen + 2, newValue.length);

    slotOffsets[index] = slotStart(newOffset);
    usedSlotMemorySize += newEntrySize;
    markEntryDirty(index);

    return true;
  }

  /**
   * Merge a value with existing entry using NodeReferences OR semantics.
   *
   * <p>
   * If key exists, merges the NodeReferences (OR operation on bitmaps). If key doesn't exist, inserts
   * new entry.
   * </p>
   *
   * @param key the key bytes
   * @param keyLen the key length
   * @param value the value bytes (serialized NodeReferences)
   * @param valueLen the value length
   * @return {@code true} if merged/inserted successfully; {@code false} if the result does not fit —
   *         including when shortening the common prefix for a new {@code key} would grow the resident
   *         entries past the page's capacity. The stored keys and values are then unchanged and the
   *         caller must split.
   */
  public boolean mergeWithNodeRefs(byte[] key, int keyLen, byte[] value, int valueLen) {
    Objects.requireNonNull(key);
    Objects.requireNonNull(value);

    // Handle prefix for the incoming key (may shrink prefix). The whole merge chain is
    // length-parameterized, so the oversized serialization buffer is searched and spliced from
    // directly — no exact-length key copy per insert.
    if (!handlePrefixForInsert(key, keyLen, valueLen)) {
      return false;
    }
    return mergeWithNodeRefsImpl(findEntry(key, keyLen), key, keyLen, value, valueLen);
  }

  /**
   * {@link #mergeWithNodeRefs(byte[], int, byte[], int)} for a caller which has searched the leaf, or
   * the leaf this one is a copy of, already.
   *
   * @param position the answer of {@link #findEntry(byte[], int)} for {@code key} in this leaf
   */
  public boolean mergeWithNodeRefsAt(final int position, final byte[] key, final int keyLen, final byte[] value,
      final int valueLen) {
    Objects.requireNonNull(key);
    Objects.requireNonNull(value);
    Objects.checkFromIndexSize(0, keyLen, key.length);
    if (!handlePrefixForInsert(key, keyLen, valueLen)) {
      return false;
    }
    assert isPositionOf(position, key, keyLen) : "the leaf does not have the key at " + position;
    return mergeWithNodeRefsImpl(position, key, keyLen, value, valueLen);
  }

  /**
   * Phase 7b — Strict variant of {@link #mergeWithNodeRefs} that checks ancestor-owned bits before
   * merging. If the key would violate a β-constancy constraint (= owned bit value disagrees with
   * key's value), returns the offending absolute bit position as a NEGATIVE int (= -(absBit + 1)).
   * The leaf is left unchanged. Caller must handle by splitting the leaf on the offending β.
   *
   * <p>
   * Returns:
   * <ul>
   * <li>1 — merge succeeded.
   * <li>0 — merge failed (= overflow, etc.).
   * <li>≤ -1 — β-constancy break at absBit = (-return - 1).
   * </ul>
   *
   * <p>
   * HFT-grade: zero allocation in the no-break path beyond what regular merge does.
   */
  public int mergeWithNodeRefsStrict(byte[] key, int keyLen, byte[] value, int valueLen) {
    Objects.requireNonNull(key);
    Objects.requireNonNull(value);
    Objects.checkFromIndexSize(0, keyLen, key.length);
    // β-constancy check FIRST (before any mutation).
    final int offendingBit = checkOwnedBitsAgainstKey(key, keyLen);
    if (offendingBit >= 0) {
      return -(offendingBit + 1);
    }
    if (!handlePrefixForInsert(key, keyLen, valueLen)) {
      return 0; // shortening the prefix does not fit — overflow, leaf unchanged
    }
    return mergeWithNodeRefsImpl(findEntry(key, keyLen), key, keyLen, value, valueLen)
        ? 1
        : 0;
  }

  /**
   * Insert {@code value} under {@code key}, or REPLACE the existing value if the key is already
   * present. Used by the split machinery for index types whose values are opaque byte payloads rather
   * than mergeable NodeReferences bitmaps; {@link IndexType#hasOpaqueValues()} owns that policy.
   *
   * <p>
   * Same space behavior as {@link #put}/{@link #updateValue}: prefix establishment and shrinkage are
   * handled, compaction runs automatically when fragmented space suffices.
   *
   * @param key the full key
   * @param value the value payload (replaces any prior value byte-for-byte)
   * @return {@code true} if the entry was inserted or replaced; {@code false} if the page cannot fit
   *         the entry even after compaction (caller must split further)
   */
  public boolean putOrReplace(byte[] key, byte[] value) {
    return putOrReplace(key, key.length, value);
  }

  /**
   * {@link #putOrReplace(byte[], byte[])} using only {@code key[0..keyLen)}. Projection writers use
   * this overload to keep their reusable key buffer on the steady-state path.
   */
  public boolean putOrReplace(final byte[] key, final int keyLen, final byte[] value) {
    Objects.requireNonNull(key);
    Objects.requireNonNull(value);
    Objects.checkFromIndexSize(0, keyLen, key.length);

    if (!handlePrefixForInsert(key, keyLen, value.length)) {
      return false; // shortening the prefix does not fit — caller must split further
    }

    return putOrReplaceImpl(findEntry(key, keyLen), key, keyLen, value);
  }

  /**
   * {@link #putOrReplace(byte[], int, byte[])} for a caller which has searched the leaf, or the leaf
   * this one is a copy of, already.
   *
   * @param position the answer of {@link #findEntry(byte[], int)} for {@code key} in this leaf
   */
  public boolean putOrReplaceAt(final int position, final byte[] key, final int keyLen, final byte[] value) {
    Objects.requireNonNull(key);
    Objects.requireNonNull(value);
    Objects.checkFromIndexSize(0, keyLen, key.length);
    if (!handlePrefixForInsert(key, keyLen, value.length)) {
      return false;
    }
    assert isPositionOf(position, key, keyLen) : "the leaf does not have the key at " + position;
    return putOrReplaceImpl(position, key, keyLen, value);
  }

  /**
   * Whether {@code position} is the answer of {@link #findEntry(byte[], int)} for {@code key}, told
   * by its neighbours alone.
   */
  private boolean isPositionOf(final int position, final byte[] key, final int keyLen) {
    if (position >= 0) {
      return position < entryCount && compareKeyWithBound(position, key, keyLen) == 0;
    }
    final int insertionPoint = -(position + 1);
    return insertionPoint <= entryCount
        && (insertionPoint == 0 || compareKeyWithBound(insertionPoint - 1, key, keyLen) < 0)
        && (insertionPoint == entryCount || compareKeyWithBound(insertionPoint, key, keyLen) > 0);
  }

  private boolean putOrReplaceImpl(final int index, final byte[] key, final int keyLen, final byte[] value) {
    return index >= 0
        ? updateValue(index, value)
        : insertAtWithKey(-(index + 1), key, keyLen, value);
  }

  /** {@link #postingUnion}: the value holds every posting already. */
  public static final byte[] POSTING_UNION_UNCHANGED = new byte[0];

  /**
   * What {@link #mergeWithNodeRefs} would make of the postings at {@code index}, without touching the
   * leaf. A writer asks a stored leaf this before it copies it, so that a union which adds nothing
   * copies nothing.
   *
   * @param index the slot whose value is united with {@code value}
   * @param value buffer holding the serialized postings to add
   * @param valueLen their length in {@code value}
   * @return {@link #POSTING_UNION_UNCHANGED}, to be compared by identity; {@code null} when one
   *         posting is new and the merge adds it without decoding the value; or else the complete new
   *         value
   */
  public byte @Nullable [] postingUnion(final int index, final byte[] value, final int valueLen) {
    Objects.requireNonNull(value);
    Objects.checkIndex(index, entryCount);
    Objects.checkFromIndexSize(0, valueLen, value.length);
    // Only the question; the merged value is written once, on the copy that takes it.
    return switch (NodeReferencesSerializer.packedSingleBitMergePlan(this, valueRef(index), value, 0, valueLen)) {
      case NodeReferencesSerializer.PACKED_MERGE_UNCHANGED -> POSTING_UNION_UNCHANGED;
      case NodeReferencesSerializer.PACKED_MERGE_NOT_APPLICABLE -> decodedPostingUnion(index, value, valueLen);
      default -> null;
    };
  }

  private byte[] decodedPostingUnion(final int index, final byte[] value, final int valueLen) {
    final byte[] existingValue = copyStoredValue(index);
    if (NodeReferencesSerializer.isTombstone(existingValue, 0, existingValue.length)) {
      NodeReferencesSerializer.requireValidChunkPayload(value, 0, valueLen);
      if (NodeReferencesSerializer.isTombstone(value, 0, valueLen)) {
        return POSTING_UNION_UNCHANGED;
      }
      return valueLen == value.length
          ? value
          : Arrays.copyOf(value, valueLen);
    }
    final NodeReferences existingRefs = NodeReferencesSerializer.deserializeChunk(existingValue);
    final NodeReferences newRefs = NodeReferencesSerializer.deserializeChunk(value, 0, valueLen);
    if (!newRefs.hasNodeKeys()) {
      return new byte[] {(byte) 0xFE}; // TOMBSTONE_FORMAT
    }
    final long existingCount = existingRefs.getNodeKeys().getLongCardinality();
    NodeReferencesSerializer.merge(existingRefs, newRefs);
    return existingRefs.getNodeKeys().getLongCardinality() == existingCount
        ? POSTING_UNION_UNCHANGED
        : NodeReferencesSerializer.serialize(existingRefs);
  }

  /**
   * Whether the opaque value at {@code index} is byte for byte {@code value}. Allocation-free.
   * Postings are compared as sets, by {@link #postingUnion}.
   *
   * <p>
   * Reads the slot in place, eight bytes per iteration and then the tail, exactly as
   * {@link #compareKeyWithBound(int, byte[])} reads a key: a {@code MemorySegment} view over
   * {@code value} would be the one allocation this comparison makes, on a path a put into a stored
   * leaf takes per call.
   *
   * @param index an existing entry
   * @param value the value to compare with
   */
  public boolean valueEquals(final int index, final byte[] value) {
    Objects.requireNonNull(value);
    Objects.checkIndex(index, entryCount);
    final long ref = valueRef(index);
    final int length = value.length;
    if (refLength(ref) != length) {
      return false;
    }
    int offset = 0;
    for (final int wordEnd = length - Long.BYTES; offset <= wordEnd; offset += Long.BYTES) {
      if (refLongBEAt(ref, offset) != (long) BYTE_ARRAY_LONG_BE.get(value, offset)) {
        return false;
      }
    }
    while (offset < length) {
      if (refByteAt(ref, offset) != value[offset]) {
        return false;
      }
      offset++;
    }
    return true;
  }

  private boolean mergeWithNodeRefsImpl(final int index, byte[] keySlice, int keyLen, byte[] value, int valueLen) {
    if (index >= 0) {
      // Key exists - merge NodeReferences.
      // HFT fast path: a single-bit packed merge into a packed bucket (the dominant churn case)
      // runs straight off slot memory — no existing-value copy, no bitmap round-trip. Byte-
      // identical to the slow path below.
      final long existingRef = valueRef(index);
      if (existingRef != NO_VALUE_REF) {
        if (NodeReferencesSerializer.isReferenced(this, existingRef)) {
          throw new IllegalStateException("Referenced posting chunks must be merged through their side pages");
        }
        if (NodeReferencesSerializer.isTombstone(this, existingRef)) {
          NodeReferencesSerializer.requireValidChunkPayload(value, 0, valueLen);
          final byte[] valueSlice = valueLen == value.length
              ? value
              : Arrays.copyOf(value, valueLen);
          return updateValue(index, valueSlice);
        }
        final byte[] packedMergeScratch = PACKED_MERGE_SCRATCH.get();
        final int fastMergedLength = NodeReferencesSerializer.mergePackedSingleBitFromSlot(this, existingRef, value, 0,
            valueLen, packedMergeScratch, 0);
        if (fastMergedLength == NodeReferencesSerializer.PACKED_MERGE_UNCHANGED) {
          return true; // new key already present — merged set unchanged, slot rewrite unnecessary
        }
        if (fastMergedLength > 0) {
          return updateValueRange(index, packedMergeScratch, 0, fastMergedLength);
        }
      }

      final byte[] union = decodedPostingUnion(index, value, valueLen);
      return union == POSTING_UNION_UNCHANGED || updateValue(index, union);
    } else {
      // Key doesn't exist - insert new entry
      final byte[] valueSlice = valueLen == value.length
          ? value
          : Arrays.copyOf(value, valueLen);
      final int insertPos = -(index + 1);

      return insertAtWithKey(insertPos, keySlice, keyLen, valueSlice);
    }
  }

  /**
   * Create a deep copy of this page for COW (Copy-on-Write).
   *
   * <p>
   * The copy has its own off-heap memory segment and independent state.
   * </p>
   *
   * @return a new HOTLeafPage with copied data
   */
  public HOTLeafPage copy() {
    return copyInternal(recordPageKey, revision, true);
  }

  /**
   * Copy an image into ordinary writable slots and preserve its completeness boundary. The copy owns
   * its values and keeps no deferred CoW dependency on the source.
   */
  public HOTLeafPage copyForRead() {
    final HOTLeafPage copy = copyInternal(recordPageKey, revision, false);
    copy.completeDump = completeDump;
    copy.olderFragmentChecksums = olderFragmentChecksums;
    return copy;
  }

  /**
   * Create the copy-on-write image that will be persisted by {@code targetRevision}.
   *
   * <p>
   * The source page keeps its historical revision. The returned page retains the same logical page
   * key and the ordinary {@link #copy()} fragment dependency, but its wire header identifies the
   * revision that writes this new physical image.
   * </p>
   *
   * @param targetRevision revision that will persist the copied image
   * @return an independent CoW page stamped with {@code targetRevision}
   */
  public HOTLeafPage copyForRevision(final int targetRevision) {
    if (targetRevision < 0) {
      throw new IllegalArgumentException("A HOT leaf revision must be non-negative: " + targetRevision);
    }
    if (targetRevision < revision) {
      throw new IllegalArgumentException(
          "A HOT leaf CoW revision cannot precede its source: target=" + targetRevision + ", source=" + revision);
    }
    return copyInternal(recordPageKey, targetRevision, true);
  }

  /**
   * Raw-copy this leaf into a logically new, full page. Unlike {@link #copy()}, the result has a
   * fresh page key and no fragment-chain dependency on this page; it is suitable when a structural
   * rewrite must preserve the entries under a distinct transaction-log identity.
   *
   * @param newPageKey fresh page key for the copy
   * @param newRevision revision stamped on the copy
   * @return an independent full-page copy with byte-identical entries and side references
   */
  public HOTLeafPage copyAsFreshPage(final long newPageKey, final int newRevision) {
    if (newPageKey < 0) {
      throw new IllegalArgumentException("A fresh HOT leaf page key must be non-negative: " + newPageKey);
    }
    if (newRevision < 0) {
      throw new IllegalArgumentException("A HOT leaf revision must be non-negative: " + newRevision);
    }
    return copyInternal(newPageKey, newRevision, false);
  }

  @Override
  public long @Nullable [] getOlderFragmentChecksums() {
    return olderFragmentChecksums;
  }

  /**
   * Take the list the page is stored with (FMT-249); {@code null} for a page without older fragments.
   */
  public void setOlderFragmentChecksums(final long @Nullable [] checksums) {
    olderFragmentChecksums = checksums;
  }

  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private HOTLeafPage copyInternal(final long targetPageKey, final int targetRevision, final boolean cowCopy) {
    final MemorySegmentAllocator allocator = Allocators.getInstance();
    final MemorySegment newSlotMemory = Objects.requireNonNull(allocator.allocate(DEFAULT_SIZE));
    HOTLeafPage copy = null;
    try {
      final Runnable newReleaser = () -> allocator.release(newSlotMemory);

      // Bulk copy off-heap data — mutations happen in-place at sub-byte granularity, so the
      // shadow leaf needs an independent slot heap. The dirty bitmap (cleared below) tracks
      // which entry indices the writer subsequently mutates; serialize-time logic (Phase 4)
      // can emit only those entries plus rely on completePageRef for the rest.
      final char[] newSlotOffsets = Arrays.copyOf(slotOffsets, MAX_ENTRIES);
      final int used;
      if (packedBody == null) {
        MemorySegment.copy(slotMemory, 0, newSlotMemory, 0, usedSlotMemorySize);
        used = usedSlotMemorySize;
      } else {
        // Stored sections are expanded: a leaf that can change keeps ordinary slots.
        used = writeOrdinarySlots(newSlotMemory, newSlotOffsets);
      }

      // Deep copy prefix
      final byte[] newPrefix = commonPrefixLen > 0
          ? Arrays.copyOf(commonPrefix, commonPrefixLen)
          : EMPTY_PREFIX;

      // Create new page with copied data. Until this returns, this method still owns the raw frame
      // and must release it directly if construction fails.
      copy = new HOTLeafPage(targetPageKey, targetRevision, indexType, newSlotMemory, newReleaser, newSlotOffsets,
          entryCount, used, newPrefix, commonPrefixLen, false, null, false);

      // Deep copy resolved projection segment refs so a commit through one page copy never mutates a
      // historical page's view. The one exception is a fresh immutable ref currently owned by the
      // bounded background append batch: all in-transaction CoW copies MUST share that exact identity
      // until foreground cleanup publishes its key and clears its payload. A committed historical
      // page can never contain this marker, and map replacement/removal does not mutate the shared ref.
      beginSideReferenceRead();
      try {
        if (pageReferences.size() > SIDE_REFERENCE_CAPACITY) {
          copy.pageReferences = new SideReferenceMap(pageReferences.size());
        }
        for (var entry : pageReferences.long2ObjectEntrySet()) {
          final PageReference reference = entry.getValue();
          if (reference.hasPendingPageWrite()) {
            if (reference.getKey() != Constants.NULL_ID_LONG || reference.getLogKey() != Constants.NULL_ID_INT
                || !(reference.getPage() instanceof OverflowPage)) {
              throw new IllegalStateException("Pending HOT side-page reference has inconsistent state");
            }
            copy.setPageReference(entry.getLongKey(), reference);
          } else {
            copy.setPageReference(entry.getLongKey(), new PageReference(reference));
          }
        }
      } finally {
        endSideReferenceRead();
      }
      copy.segmentReferencesChanged = false;

      // Slot-granular CoW: the copy starts with a clean dirty bitmap (constructor already zeroed
      // it, but be explicit). A CoW copy remembers `this` as its source for lazy fragment fill;
      // a fresh logical page is a self-contained full dump and must never chase this page key.
      copy.clearDirtyBitmap();
      copy.ancestorOwnedBits = ancestorOwnedBits.length == 0
          ? EMPTY_BITS
          : ancestorOwnedBits.clone();
      copy.ancestorOwnedValues = ancestorOwnedValues.length == 0
          ? EMPTY_VALUES
          : ancestorOwnedValues.clone();
      if (cowCopy) {
        copy.completePageRef = this;
        copy.olderFragmentChecksums = olderFragmentChecksums;
      } else {
        copy.completePageRef = null;
        copy.completeDump = true;
      }
      return copy;
    } catch (final RuntimeException | Error copyFailure) {
      try {
        if (copy == null) {
          allocator.release(newSlotMemory);
        } else {
          copy.close();
        }
      } catch (final RuntimeException | Error closeFailure) {
        addSuppressedSafely(copyFailure, closeFailure);
      }
      throw copyFailure;
    }
  }

  private int writeOrdinarySlots(final MemorySegment destination, final char[] offsets) {
    final byte[] slots = HOTLeafBodyWriter.slotScratch();
    final int used = packedBody.writeOrdinarySlots(HOTLeafBodyWriter.sectionScratch(),
        HOTLeafBodyWriter.ordinalScratch(), slots, offsets);
    if (used < 0) {
      throw new IllegalStateException(
          "HOT leaf " + recordPageKey + " does not fit " + DEFAULT_SIZE + " bytes of ordinary slots");
    }
    MemorySegment.copy(slots, 0, destination, ValueLayout.JAVA_BYTE, 0, used);
    return used;
  }

  /**
   * Split this page, moving the right half of entries to another page.
   *
   * <p>
   * After split:
   * </p>
   * <ul>
   * <li>This page keeps entries [0, splitPoint)</li>
   * <li>Target page gets entries [splitPoint, entryCount)</li>
   * </ul>
   *
   * <p>
   * <b>Edge Case Handling:</b> When the page has only 1 entry (common with many identical keys that
   * get merged), this method returns {@code null} instead of throwing an exception. The caller should
   * handle this by using overflow pages or other strategies.
   * </p>
   *
   * @param target the page to receive the right half of entries
   * @return the first key in the target page (split key for parent navigation), or {@code null} if
   *         the page cannot be split (e.g., only 1 entry)
   */
  public @Nullable byte[] splitTo(HOTLeafPage target) {
    if (binarySearchOnly || packedBody != null) {
      ensureMutableSlotMemorySlow();
    }
    Objects.requireNonNull(target);
    if (target.binarySearchOnly || target.packedBody != null) {
      target.ensureMutableSlotMemorySlow();
    }

    if (entryCount < 2) {
      return null;
    }

    // Split at midpoint
    int splitPoint = entryCount / 2;

    // Copy right half to target using full keys (target will establish its own prefix)
    for (int i = splitPoint; i < entryCount; i++) {
      final byte[] key = getKey(i);
      final byte[] value = copyStoredValue(i);

      if (!target.put(key, value)) {
        // Abort the split whether this was the first entry or a mid-loop failure. The old
        // tolerate-mid-loop behavior truncated the source afterwards, silently dropping the
        // failed entry from BOTH halves — an undetected keyspace hole. The source is untouched
        // until truncation below, so resetting the target and returning null is a clean abort
        // (mirrors the splitToWithInsert failure path).
        target.entryCount = 0;
        target.usedSlotMemorySize = 0;
        target.commonPrefix = EMPTY_PREFIX;
        target.commonPrefixLen = 0;
        target.clearDirtyBitmap();
        return null;
      }
    }

    if (target.entryCount == 0) {
      return null;
    }

    // Get the split key (first full key in target)
    final byte[] splitKey = target.getKey(0);

    // Truncate this page to keep only left half
    entryCount = splitPoint;
    recalculateUsedMemory();

    // Truncate dirtyBitmap symmetrically — bits at indices >= splitPoint are no longer
    // reachable by any iterator. Clearing them keeps hasDirty()/iterateDirtyEntries() honest.
    truncateDirtyBitmap(splitPoint);

    // Recompute prefix for the remaining left half (may have a longer prefix now)
    recomputePrefix();

    // Invalidate PEXT
    discBitCount = 0;

    moveOverflowPageRefsAfterSplit(target);

    return splitKey;
  }

  /**
   * Route overflow-page-reference side-map entries to {@code target} after a split moved slots there.
   * Projection owners are located by their stored slot key; posting owners are located by
   * {@link #findReferencedPostingOwner}, since a posting side-map key carries a hash. A reference
   * must live on the page that holds its owning slot, or readers navigating to the post-split leaf
   * would find the slot but not its overflow page. Routing by owner-slot residency (not by key-range
   * comparison) stays correct for the disc-bit split variants, whose partition is not contiguous in
   * key order. Called by every split variant after entry transfer.
   */
  private void moveOverflowPageRefsAfterSplit(final HOTLeafPage target) {
    beginSideReferenceRead();
    try {
      if (pageReferences.isEmpty()) {
        return;
      }
      final byte[] ownerKey = new byte[8];
      final var iterator = pageReferences.long2ObjectEntrySet().fastIterator();
      while (iterator.hasNext()) {
        final var entry = iterator.next();
        final long ownerSlot = overflowPageRefOwnerSlot(entry.getLongKey());
        PathKeySerializer.INSTANCE.serialize(ownerSlot, ownerKey, 0);
        if (target.findEntry(ownerKey) >= 0 || target.findReferencedPostingOwner(entry.getLongKey()) >= 0) {
          target.setPageReference(entry.getLongKey(), entry.getValue());
          iterator.remove();
        }
      }
    } finally {
      endSideReferenceRead();
    }
  }

  /**
   * Split this page AND insert the new key+value atomically using MSDB-aware splitting.
   *
   * <p>
   * Computes the most significant discriminative bit (MSDB) including the new key's disc bits with
   * its neighbors, splits all entries by that disc bit, and inserts the new key into the correct
   * half. This eliminates re-navigation after a split because the BiNode's disc bit (computed from
   * boundary keys after this method) is guaranteed to correctly route all keys.
   * </p>
   *
   * <p>
   * Matches the C++ reference implementation's atomic split+insert approach (Binna's thesis), adapted
   * for multi-entry leaf pages.
   * </p>
   *
   * @param target the empty target page to receive the right half
   * @param key the new key to insert
   * @param keyLen the key length
   * @param value the new value to insert
   * @param valueLen the value length
   * @return {@code true} if the split+insert succeeded, {@code false} if it failed
   */
  public boolean splitToWithInsert(HOTLeafPage target, byte[] key, int keyLen, byte[] value, int valueLen) {
    return splitToWithInsert(target, key, keyLen, value, valueLen, null);
  }

  /**
   * Same as {@link #splitToWithInsert(HOTLeafPage, byte[], int, byte[], int)} but writes which half
   * the new key landed in to {@code newSideOut[0]} on success: {@code 0} (LEFT, β=0 — key stayed in
   * {@code this}) or {@code 1} (RIGHT, β=1 — key went to {@code target}). Untouched on failure.
   *
   * <p>
   * Phase 4b-vb consumers (the C++-faithful integration path) need this so they can compute
   * {@code valueToInsert} / {@code valueToReplace} per {@code integrateBiNodeIntoTree}'s semantics —
   * pass the half WITHOUT the new key as {@code valueToReplace} (replaces splitChild's slot in-place)
   * and the half WITH the new key as {@code valueToInsert} (the single new entry added at the parent
   * level).
   *
   * @param newSideOut optional length-1 array that receives 0 or 1 on success; {@code null} if caller
   *        does not need this info
   */
  public boolean splitToWithInsert(HOTLeafPage target, byte[] key, int keyLen, byte[] value, int valueLen,
      int @Nullable [] newSideOut) {
    return splitToWithInsert(target, key, keyLen, value, valueLen, newSideOut, false) == SPLIT_WITH_INSERT;
  }

  /** {@link #splitToWithInsert} outcome: nothing changed — the page could not be split. */
  public static final int SPLIT_ABORTED = 0;

  /** {@link #splitToWithInsert} outcome: the page was split and the pending key landed in a half. */
  public static final int SPLIT_WITH_INSERT = 1;

  /**
   * {@link #splitToWithInsert} outcome: the page was split, but the pending value did not fit in the
   * half its key routes to, so it is NOT stored. Only returned when the caller passes
   * {@code keepSplitWhenValueDoesNotFit}; the caller must re-navigate and retry the write.
   */
  public static final int SPLIT_WITHOUT_INSERT = 2;

  /**
   * Split-and-insert with an explicit choice of what to do when the pending value does not fit in the
   * half its key routes to.
   *
   * <p>
   * An MSDB split is not guaranteed to relieve pressure: the most significant discriminative bit can
   * be owned by a single outlier key (in the projection index, a fence chunk keyed far above every
   * row-group slot), in which case the split moves that ONE entry out and the other half stays as
   * full as it was. Rolling back then reports failure for a page that is perfectly splittable — just
   * not in one step. With {@code keepSplitWhenValueDoesNotFit} the split STANDS and
   * {@link #SPLIT_WITHOUT_INSERT} is returned: the caller re-navigates and splits again, and the next
   * split partitions on the remaining keys' own MSDB, which is no longer the outlier's bit. Each
   * round strictly shrinks the leaf, so the cascade terminates.
   *
   * <p>
   * Splitting on the MSDB rather than at the midpoint is what makes this safe to repeat: the parent
   * BiNode routes on one bit, so only an MSDB partition keeps every key on the side the BiNode will
   * send it to.
   *
   * @param keepSplitWhenValueDoesNotFit {@code false} rolls the split back and returns
   *        {@link #SPLIT_ABORTED} (the historical all-or-nothing contract)
   * @return one of {@link #SPLIT_ABORTED}, {@link #SPLIT_WITH_INSERT}, {@link #SPLIT_WITHOUT_INSERT}
   */
  public int splitToWithInsert(HOTLeafPage target, byte[] key, int keyLen, byte[] value, int valueLen,
      int @Nullable [] newSideOut, boolean keepSplitWhenValueDoesNotFit) {
    if (binarySearchOnly || packedBody != null) {
      ensureMutableSlotMemorySlow();
    }
    Objects.requireNonNull(target);
    if (target.binarySearchOnly || target.packedBody != null) {
      target.ensureMutableSlotMemorySlow();
    }

    final int count = entryCount;
    if (count < 1) {
      return SPLIT_ABORTED;
    }

    // Slice key/value to actual length
    final byte[] keySlice = keyLen == key.length
        ? key
        : Arrays.copyOf(key, keyLen);
    final byte[] valueSlice = valueLen == value.length
        ? value
        : Arrays.copyOf(value, valueLen);

    // Use full keys for MSDB computation (disc bits are absolute positions)
    final int searchResult = findEntry(keySlice);
    final boolean isNew = searchResult < 0;
    final int insertPos = isNew
        ? -(searchResult + 1)
        : searchResult;

    // Compute MSDB including the new key's disc bits with its neighbors
    final int msdb = isNew
        ? findMsdbWithNewKey(keySlice, insertPos)
        : findMsdbBit();

    if (msdb < 0) {
      return SPLIT_ABORTED; // All keys identical — can't split
    }

    // Find split point: first existing key with bit msdb = 1
    int splitPoint = count;
    for (int i = 0; i < count; i++) {
      if (DiscriminativeBitComputer.isBitSet(getKeySlice(i), msdb)) {
        splitPoint = i;
        break;
      }
    }

    // Copy right-half entries to target using full keys (target establishes its own prefix)
    int transferred = 0;
    for (int i = splitPoint; i < count; i++) {
      final byte[] k = getKey(i);
      final byte[] v = copyStoredValue(i);
      // Use put() which handles prefix establishment
      if (!target.put(k, v)) {
        break;
      }
      transferred++;
    }

    final int expectedTransfers = count - splitPoint;
    if (transferred < expectedTransfers) {
      target.entryCount = 0;
      target.usedSlotMemorySize = 0;
      target.commonPrefix = EMPTY_PREFIX;
      target.commonPrefixLen = 0;
      return SPLIT_ABORTED;
    }

    // Save source state before truncation. The insert step below may legitimately
    // mutate slotMemory and slotOffsets in a split that is then rolled back:
    // insertAtSuffix/updateValue may compact() before reporting failure, and an insert
    // that succeeds (a prefix shrink via handlePrefixForInsert rebuilds every entry) is
    // still undone when the other half turns out empty. A valid rollback must therefore
    // snapshot the full mutable state — not just the scalar fields. Splits are
    // O(log N)-frequency events; the extra usedSlotMemorySize-byte copy is irrelevant
    // next to the right-half transfer above.
    final int savedEntryCount = entryCount;
    final int savedUsedMemory = usedSlotMemorySize;
    final byte[] savedPrefix = commonPrefix;
    final int savedPrefixLen = commonPrefixLen;
    final long[] savedDirtyBitmap = new long[DIRTY_BITMAP_WORDS];
    snapshotDirtyBitmap(savedDirtyBitmap);
    final char[] savedSlotOffsets = Arrays.copyOf(slotOffsets, savedEntryCount);
    final byte[] savedSlotMemory = new byte[savedUsedMemory];
    MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, 0, savedSlotMemory, 0, savedUsedMemory);

    // Truncate self to left half. Do NOT call recomputePrefix() yet — it may rewrite
    // slotMemory/slotOffsets if the prefix grows; the snapshot above covers rollback,
    // but the old (shorter) prefix is still a valid prefix of all remaining keys, so
    // the insert step will simply produce correct but slightly longer suffixes.
    entryCount = splitPoint;
    recalculateUsedMemory();
    truncateDirtyBitmap(splitPoint);

    // Insert/update the key in the correct half based on disc bit.
    //
    // Value semantics depend on the index type: CAS/PATH/NAME values are
    // NodeReferences bitmaps and an existing key must be MERGED (bitmap OR).
    // Opaque-slot values are arbitrary payloads — "insert" of an existing key
    // is a REPLACE; feeding chunk bytes through the NodeReferences merge would
    // deserialize random payload bytes as roaring bitmaps and corrupt the slot.
    final boolean newKeyToRight = DiscriminativeBitComputer.isBitSet(keySlice, msdb);
    final HOTLeafPage half = newKeyToRight
        ? target
        : this;
    final boolean insertOk;
    if (indexType.hasOpaqueValues()) {
      insertOk = half.putOrReplace(keySlice, valueSlice);
    } else {
      insertOk = half.mergeWithNodeRefs(keySlice, keySlice.length, valueSlice, valueSlice.length);
    }

    // An EMPTY half is never a valid split and always rolls back. A failed INSERT only rolls
    // back when the caller demanded all-or-nothing: the split itself is sound (both halves
    // non-empty, every key on the side the parent BiNode will route it to), and a failed
    // insert leaves its half semantically unchanged — it may have compacted, which needs no
    // undoing, and it never shortens the common prefix: handlePrefixForInsert shrinks the
    // prefix only when the entry then fits.
    final boolean degenerateHalves = entryCount == 0 || target.entryCount == 0;
    if (degenerateHalves || (!insertOk && !keepSplitWhenValueDoesNotFit)) {
      // Restore source page from the full snapshot — the insert step may have compacted the
      // left half before failing, or prefix-rebuilt it before the right half proved empty.
      entryCount = savedEntryCount;
      usedSlotMemorySize = savedUsedMemory;
      commonPrefix = savedPrefix;
      commonPrefixLen = savedPrefixLen;
      System.arraycopy(savedSlotOffsets, 0, slotOffsets, 0, savedEntryCount);
      MemorySegment.copy(savedSlotMemory, 0, slotMemory, ValueLayout.JAVA_BYTE, 0, savedUsedMemory);
      restoreDirtyBitmap(savedDirtyBitmap);
      discBitCount = 0;
      // Clear target
      target.entryCount = 0;
      target.usedSlotMemorySize = 0;
      target.commonPrefix = EMPTY_PREFIX;
      target.commonPrefixLen = 0;
      target.clearDirtyBitmap();
      return SPLIT_ABORTED;
    }

    markAllEntriesDirty();
    completeDump = true;

    recomputePrefix();
    discBitCount = 0;
    propagateOwnedBitsAfterSplit(target, msdb);
    moveOverflowPageRefsAfterSplit(target);
    if (insertOk && newSideOut != null && newSideOut.length > 0) {
      newSideOut[0] = newKeyToRight
          ? 1
          : 0;
    }
    return insertOk
        ? SPLIT_WITH_INSERT
        : SPLIT_WITHOUT_INSERT;
  }

  /**
   * Phase 7d — On successful splitToWithInsert, propagate parent's ancestor-owned bits to BOTH halves
   * and add the split bit (msdb) as a new owned bit with the appropriate constant value for each
   * half. `this` becomes the LEFT half (β=0); {@code target} is the RIGHT half (β=1).
   */
  private void propagateOwnedBitsAfterSplit(HOTLeafPage target, int msdb) {
    final int[] parentBits = this.ancestorOwnedBits;
    final byte[] parentValues = this.ancestorOwnedValues;
    final int parentLen = parentBits.length;
    // Find insertion point for msdb (sorted ascending).
    int insertPos = parentLen;
    for (int i = 0; i < parentLen; i++) {
      if (parentBits[i] > msdb) {
        insertPos = i;
        break;
      }
      if (parentBits[i] == msdb) {
        // Preserve the bit set, but publish the split's actual constant (0 left, 1 right) instead
        // of returning with stale source metadata and an unconstrained target.
        final byte[] newLeftValues = parentValues.clone();
        final byte[] newRightValues = parentValues.clone();
        newLeftValues[i] = 0;
        newRightValues[i] = 1;
        this.setAncestorOwnedBits(parentBits, newLeftValues);
        target.setAncestorOwnedBits(parentBits, newRightValues);
        return;
      }
    }
    final int newLen = parentLen + 1;
    final int[] newBits = new int[newLen];
    final byte[] newLeftValues = new byte[newLen];
    final byte[] newRightValues = new byte[newLen];
    if (insertPos > 0) {
      System.arraycopy(parentBits, 0, newBits, 0, insertPos);
      System.arraycopy(parentValues, 0, newLeftValues, 0, insertPos);
      System.arraycopy(parentValues, 0, newRightValues, 0, insertPos);
    }
    newBits[insertPos] = msdb;
    newLeftValues[insertPos] = 0;
    newRightValues[insertPos] = 1;
    if (insertPos < parentLen) {
      System.arraycopy(parentBits, insertPos, newBits, insertPos + 1, parentLen - insertPos);
      System.arraycopy(parentValues, insertPos, newLeftValues, insertPos + 1, parentLen - insertPos);
      System.arraycopy(parentValues, insertPos, newRightValues, insertPos + 1, parentLen - insertPos);
    }
    this.setAncestorOwnedBits(newBits, newLeftValues);
    target.setAncestorOwnedBits(newBits, newRightValues);
  }

  /**
   * Compute the MSDB bit position across all existing adjacent key pairs.
   *
   * @return the most significant disc bit, or -1 if no discriminative bit exists
   */
  private int findMsdbBit() {
    if (entryCount < 2) {
      return -1;
    }

    int bestBit = Integer.MAX_VALUE;
    for (int i = 0; i < entryCount - 1; i++) {
      final int bit = DiscriminativeBitComputer.computeDifferingBit(getKeySlice(i), getKeySlice(i + 1));
      if (bit >= 0 && bit < bestBit) {
        bestBit = bit;
      }
    }
    return bestBit == Integer.MAX_VALUE
        ? -1
        : bestBit;
  }

  /**
   * Phase 2 helper: compute the MSDB this leaf would have if {@code key} were inserted. Returns
   * {@code -1} if all keys (including {@code key}) would be identical.
   *
   * <p>
   * Used by writer-side split selection to detect when an insert would introduce a new MSDB that
   * coincides with an ancestor disc bit β — the safe-to- eager-split case (contiguous partition on
   * β).
   */
  public int computeMsdbWithKey(byte[] key) {
    if (entryCount == 0)
      return -1;
    final int searchResult = findEntry(key);
    final boolean isNew = searchResult < 0;
    final int insertPos = isNew
        ? -(searchResult + 1)
        : searchResult;
    return isNew
        ? findMsdbWithNewKey(key, insertPos)
        : findMsdbBit();
  }

  /**
   * Compute the MSDB including a new key that would be inserted at {@code insertPos}.
   *
   * <p>
   * Scans all adjacent pairs in the virtual sorted array (existing keys with the new key inserted),
   * returning the most significant disc bit. The original pair
   * {@code (keys[insertPos-1], keys[insertPos])} is replaced by {@code (keys[insertPos-1], newKey)}
   * and {@code (newKey, keys[insertPos])}.
   * </p>
   *
   * @param newKey the new key being inserted
   * @param insertPos the position where the new key would be inserted
   * @return the most significant disc bit, or -1 if none found
   */
  private int findMsdbWithNewKey(byte[] newKey, int insertPos) {
    final int count = entryCount;
    int bestBit = Integer.MAX_VALUE;

    // Check all original adjacent pairs, skipping the one broken by insertion
    for (int i = 0; i < count - 1; i++) {
      if (insertPos > 0 && insertPos < count && i == insertPos - 1) {
        continue; // This pair is replaced by K's two new pairs
      }
      final int bit = DiscriminativeBitComputer.computeDifferingBit(getKeySlice(i), getKeySlice(i + 1));
      if (bit >= 0 && bit < bestBit) {
        bestBit = bit;
      }
    }

    // Check new key's predecessor pair (mixed: MemorySegment vs byte[])
    if (insertPos > 0) {
      final int bit = DiscriminativeBitComputer.computeDifferingBit(getKeySlice(insertPos - 1), newKey);
      if (bit >= 0 && bit < bestBit) {
        bestBit = bit;
      }
    }

    // Check new key's successor pair (mixed: byte[] vs MemorySegment)
    if (insertPos < count) {
      final int bit = DiscriminativeBitComputer.computeDifferingBit(getKeySlice(insertPos), newKey);
      if (bit >= 0 && bit < bestBit) {
        bestBit = bit;
      }
    }

    return bestBit == Integer.MAX_VALUE
        ? -1
        : bestBit;
  }

  /**
   * Recalculate the used slot memory size based on actual entries. Called after split to allow new
   * inserts on the truncated page.
   *
   * <p>
   * Uses {@link Short#toUnsignedInt} to handle lengths up to 65535 correctly.
   * </p>
   */
  private void recalculateUsedMemory() {
    if (entryCount == 0) {
      usedSlotMemorySize = 0;
      return;
    }

    int maxEndOffset = 0;
    for (int i = 0; i < entryCount; i++) {
      final int offset = slotOffsets[i];
      final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
      final int valueLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset + 2 + suffixLen));
      final int endOffset = offset + 2 + suffixLen + 2 + valueLen;
      if (endOffset > maxEndOffset) {
        maxEndOffset = endOffset;
      }
    }
    usedSlotMemorySize = maxEndOffset;
  }

  /**
   * Recompute the common prefix after a split or truncation. After removing entries, the remaining
   * entries may share a longer common prefix. This method computes the new LCP of all remaining
   * entries' full keys and rebuilds entries with shorter suffixes if the prefix grew.
   *
   * <p>
   * The prefix can only GROW after truncation (not shrink), because removing entries can only
   * increase the LCP. Growing the prefix means shorter suffixes, which saves space.
   * </p>
   */
  private void recomputePrefix() {
    if (binarySearchOnly || packedBody != null) {
      ensureMutableSlotMemorySlow();
    }
    if (entryCount == 0) {
      commonPrefix = EMPTY_PREFIX;
      commonPrefixLen = 0;
      return;
    }

    if (entryCount == 1) {
      // Single entry: prefix = full key, suffix = empty
      final byte[] fullKey = getKey(0);
      final int oldPrefixLen = commonPrefixLen;
      commonPrefix = fullKey;
      commonPrefixLen = fullKey.length;

      if (commonPrefixLen != oldPrefixLen) {
        // Rewrite the single entry with empty suffix
        ensureMutableSlotMemory();
        // Read value BEFORE changing slotOffsets — copyStoredValue uses slotOffsets[0].
        final byte[] value = copyStoredValue(0);
        slotOffsets[0] = 0;
        slotMemory.set(JAVA_SHORT_UNALIGNED, 0, (short) 0); // suffixLen = 0
        slotMemory.set(JAVA_SHORT_UNALIGNED, 2, (short) value.length);
        if (value.length > 0) {
          MemorySegment.copy(value, 0, slotMemory, ValueLayout.JAVA_BYTE, 4, value.length);
        }
        usedSlotMemorySize = 4 + value.length;
      }
      discBitCount = 0;
      return;
    }

    // Compute LCP of first and last full keys (since entries are sorted, LCP of
    // first and last is the LCP of ALL entries)
    final byte[] firstKey = getKey(0);
    final byte[] lastKey = getKey(entryCount - 1);
    final int newPrefixLen = longestCommonPrefix(firstKey, firstKey.length, lastKey, lastKey.length);

    if (newPrefixLen > commonPrefixLen) {
      // Prefix grew — rebuild entries with shorter suffixes
      final byte[] newPrefix = Arrays.copyOf(firstKey, newPrefixLen);
      final int extensionLen = newPrefixLen - commonPrefixLen;

      ensureMutableSlotMemory();
      final byte[] scratch = COMPACT_SCRATCH.get();
      int newOffset = 0;

      for (int i = 0; i < entryCount; i++) {
        final int oldOffset = slotOffsets[i];
        final int oldSuffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, oldOffset));
        final int valueOffset = oldOffset + 2 + oldSuffixLen;
        final int valueLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, valueOffset));

        // New suffix = old suffix minus the extension bytes at the start
        final int newSuffixLen = oldSuffixLen - extensionLen;
        final int newEntrySize = 2 + newSuffixLen + 2 + valueLen;

        scratch[newOffset] = (byte) (newSuffixLen & 0xFF);
        scratch[newOffset + 1] = (byte) ((newSuffixLen >>> 8) & 0xFF);
        if (newSuffixLen > 0) {
          MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, oldOffset + 2 + extensionLen, scratch, newOffset + 2,
              newSuffixLen);
        }
        // Copy value length + value
        MemorySegment.copy(slotMemory, ValueLayout.JAVA_BYTE, valueOffset, scratch, newOffset + 2 + newSuffixLen,
            2 + valueLen);

        slotOffsets[i] = slotStart(newOffset);
        newOffset += newEntrySize;
      }

      MemorySegment.copy(scratch, 0, slotMemory, ValueLayout.JAVA_BYTE, 0, newOffset);
      usedSlotMemorySize = newOffset;
      commonPrefix = newPrefix;
      commonPrefixLen = newPrefixLen;
    }

    discBitCount = 0;

  }

  /**
   * Public wrapper around {@link #recomputePrefix()} for cross-package callers (versioning combine).
   * Intentionally narrow — exposes only what {@link io.sirix.settings.VersioningType} needs.
   */
  public void recomputePrefixForCombine() {
    recomputePrefix();
  }

  /**
   * Count the dirty entries (within {@code entryCount}) — exposed for the sparse-emit serializer.
   */
  public int getDirtyEntryCount() {
    int count = 0;
    for (int w = 0; w < dirtyBitmap.length; w++) {
      long word = dirtyBitmap[w];
      // Mask off bits beyond entryCount in the highest word that overlaps it.
      final int wordEntryStart = w << 6;
      if (wordEntryStart >= entryCount) {
        break;
      }
      final int wordEntryEnd = wordEntryStart + 64;
      if (wordEntryEnd > entryCount) {
        final int rem = entryCount - wordEntryStart;
        word &= rem == 0
            ? 0L
            : ((1L << rem) - 1L);
      }
      count += Long.bitCount(word);
    }
    return count;
  }

  /**
   * Get the first (minimum) key in this page.
   *
   * @return the first key, or empty array if page is empty (never null)
   */
  public byte[] getFirstKey() {
    if (entryCount == 0) {
      return new byte[0];
    }
    return getKey(0);
  }

  /**
   * Get the last (maximum) key in this page.
   *
   * @return the last key, or empty array if page is empty (never null)
   */
  public byte[] getLastKey() {
    if (entryCount == 0) {
      return new byte[0];
    }
    return getKey(entryCount - 1);
  }

  /**
   * Get all keys in this page as an array.
   *
   * <p>
   * Keys are returned in sorted order.
   * </p>
   *
   * @return array of all keys (never null, may be empty)
   */
  public byte[][] getAllKeys() {
    byte[][] keys = new byte[entryCount][];
    for (int i = 0; i < entryCount; i++) {
      keys[i] = getKey(i);
    }
    return keys;
  }

  /**
   * Mark every entry in {@code [0, entryCount)} as dirty. Used when a full-dump emit is needed (e.g.,
   * FULL strategy or window-edge revision under SLIDING_SNAPSHOT) — the serialize path uses
   * {@link #hasDirty()} / {@link #iterateDirtyEntries(IntConsumer)} to decide what to write, so
   * flipping every bit on guarantees a full-leaf fragment.
   */
  public void markAllEntriesDirty() {
    final int full = entryCount >>> 6;
    for (int w = 0; w < full; w++) {
      dirtyBitmap[w] = -1L;
    }
    final int rem = entryCount & 63;
    if (rem != 0 && full < DIRTY_BITMAP_WORDS) {
      dirtyBitmap[full] |= (1L << rem) - 1L;
    }
  }

  /**
   * Ensure this leaf carries every entry needed for full-fragment serialization under {@code type}.
   * Since {@link #copy()} bulk-copies the source slot heap, the modifying leaf already physically
   * contains every entry from its {@link #completePageRef} — this hook only needs to mark all entries
   * dirty so the sparse-emit path includes them. If {@code completePageRef} is {@code null} (fresh
   * leaf), the writer-level mutators have already marked each insert dirty, so this is a no-op for
   * the dirty bitmap; callers under FULL still get a full emit because every insert is naturally
   * dirty on a fresh leaf.
   *
   * <p>
   * Centralised here so the serializer doesn't reach into private fields.
   * </p>
   *
   * @param type the active versioning strategy
   */
  public void materializeFromCompletePageRef(final VersioningType type) {
    Objects.requireNonNull(type);
    if (type == VersioningType.FULL) {
      markAllEntriesDirty();
    }
  }

  /**
   * Merge another HOTLeafPage into this one.
   *
   * <p>
   * Used for versioning - combines entries from multiple page fragments. Newer entries take
   * precedence. NodeReferences are OR-merged.
   * </p>
   *
   * @param other the page to merge from
   * @return true if all entries merged successfully
   */
  public boolean mergeFrom(HOTLeafPage other) {
    Objects.requireNonNull(other);

    for (int i = 0; i < other.entryCount; i++) {
      byte[] key = other.getKey(i);
      byte[] value = other.getValue(i);

      if (!mergeWithNodeRefs(key, key.length, value, value.length)) {
        return false; // Page full
      }
    }
    return true;
  }

  // ===== Optimistic read stamps (Umbra-style, backed by FrameSlotAllocator slot versions) =====

  /**
   * Packed {@code (classIdx << 32) | slotIdx} of the allocator slot backing {@link #slotMemory}, or
   * {@link FrameSlotAllocator#NO_SLOT_COORDINATES} for a page whose memory is not a live frame slot
   * (heap-backed test pages, pool-allocator rollback).
   *
   * <p>
   * Written ONLY by {@link #publishSlotMemory}, in the same rebind window as the segment itself, and
   * never by a reader. It used to be bound lazily by the first {@link #readStamp()}, which is one map
   * probe cheaper for a page nobody ever stamps — but it also put a STORE on the reader side, and a
   * reader's store cannot be ordered against a concurrent publisher's: a reader that computed
   * coordinates from the old segment could land them after the publisher had already reset them,
   * leaving the OLD slot's coordinates describing the NEW segment, so every later reader would
   * validate its reads against a counter belonging to memory it is not reading. Identical reasoning
   * and identical shape to {@code KeyValueLeafPage}, deliberately.
   * </p>
   */
  private volatile long stampCoordinates = STAMP_COORDINATES_UNBOUND;

  /** Coordinates of a page with no segment published at all — nothing to read, nothing to tear. */
  private static final long STAMP_COORDINATES_UNBOUND = Long.MIN_VALUE;

  /**
   * Sequence number identifying the CURRENT binding: EVEN when {@link #stampCoordinates} and
   * {@link #slotMemory} agree on a live page, ODD while {@link #publishSlotMemory} is swapping them
   * or permanently after teardown has invalidated the binding.
   *
   * <p>
   * A slot version is meaningless on its own — it is a sequence private to one slot, and two slots
   * can carry equal values at the same moment — so a reader must prove it is validating against the
   * SAME binding it read under. {@link #readStampBinding()} hands it the generation, it carries both
   * alongside its reads, and {@link #validateStamp(long, long)} rejects anything taken under a
   * different binding. Without this, a stamp taken over slot A and validated after a rebind to slot B
   * compares two unrelated counters and can return {@code true} by coincidence.
   * </p>
   *
   * <p>
   * The ODD phase is what makes the swap itself provable rather than merely likely: it is published
   * BEFORE the segment store and fenced there, so a reader whose data load returned the new bytes
   * cannot then observe the old generation at validation time. See {@link #publishSlotMemory}.
   * </p>
   */
  private volatile long stampBindingGeneration;

  /**
   * Segment whose ADDRESS identifies the allocator slot backing this page, when that is not
   * {@link #slotMemory} itself.
   *
   * <p>
   * A zero-copy deserialized leaf takes {@code slotMemory} as a MID-BUFFER SLICE of the decompression
   * buffer ({@code PageKind}: {@code sourceSegment.asSlice(source.position(), …)}), and the allocator
   * keys its live-slot map by the ADDRESS IT HANDED OUT — the buffer's base. A slice's address is
   * {@code base + offset}, so binding from it misses, yields
   * {@link FrameSlotAllocator#NO_SLOT_COORDINATES}, and silently degrades {@link #validateStamp} to a
   * bare closed-flag test for the whole page lifetime. The deserializer therefore hands the base
   * segment over via {@link #setStampBaseSegment}. A packed body also needs the override because its
   * directory and any mode metadata precede the slots in the same allocation.
   * </p>
   */
  private volatile MemorySegment stampBaseSegment;

  /**
   * Tell this page which segment's address identifies its allocator slot. Called by the page
   * deserializer immediately after construction, before the page is published, whenever
   * {@link #slotMemory} starts at a nonzero offset within its allocation.
   *
   * @param base the segment as returned by the allocator; {@code null} clears the override
   */
  public void setStampBaseSegment(final @Nullable MemorySegment base) {
    final long coordinates = slotCoordinatesOf(slotMemory, base);
    // Changing the base changes which slot the coordinates resolve to, so it is a rebind like any
    // other: same odd/even window, same fence, same invalidation of outstanding stamps.
    final long generation = stampBindingGeneration;
    stampBindingGeneration = generation + 1;
    VarHandle.storeStoreFence();
    stampBaseSegment = base;
    stampCoordinates = coordinates;
    stampBindingGeneration = generation + 2;
  }

  /**
   * Stamp for a page whose memory cannot be torn by slot reuse (not frame-slot-backed). Even, so it
   * validates; distinct so the semantics are auditable.
   */
  private static final long STAMP_UNBACKED = 0L;

  /** Stamp that never validates: returned while the page is closed or its slot is mid-teardown. */
  public static final long STAMP_INVALID = 1L;

  /**
   * The binding this page's stamps are currently issued against — snapshot it BEFORE
   * {@link #readStamp()} and hand both back to {@link #validateStamp(long, long)}.
   *
   * <p>
   * A stamp alone cannot be validated, and that is the shape of the problem rather than an API wart.
   * A stamp is a per-SLOT sequence number, so it only means anything paired with the slot it came
   * from; two slots' counters are unrelated and can hold equal values at the same instant. Validating
   * a stamp against whatever slot the page happens to be bound to NOW therefore compares a version to
   * a counter that never produced it, and can return {@code true} by coincidence — a reader
   * certifying bytes from one allocation against another's sequence. Carrying the binding in the
   * reader's own frame costs one extra {@code long} on the stack and makes that impossible.
   * </p>
   *
   * @return the current binding generation; ODD means a rebind is in flight or teardown has begun, so
   *         no read taken now can be proved, which {@link #validateStamp(long, long)} rejects
   */
  public long readStampBinding() {
    return stampBindingGeneration;
  }

  /**
   * Snapshot this page's read stamp. Protocol (seqlock, reader side):
   *
   * <pre>{@code
   * long binding = leaf.readStampBinding();   // the slot generation the stamp will belong to
   * long stamp = leaf.readStamp();            // odd => closed/teardown in progress: re-resolve
   * ... any number of reads of leaf content ...
   * if (!leaf.validateStamp(binding, stamp)) retry;  // torn or rebound: re-resolve, redo
   * }</pre>
   *
   * A validated stamp proves every read since the snapshot saw stable bytes — one validation covers
   * an arbitrary batch of reads. Content per {@link PageReference} is immutable, so a retry may
   * re-resolve the same reference and keep every slot index it had already computed.
   *
   * <p>
   * Reading the binding FIRST is what makes the pair safe. A rebind landing between the two reads
   * bumps the generation, so the stamp is validated against a binding that no longer matches and the
   * reader retries — conservative in the only direction that is safe.
   * </p>
   */
  public long readStamp() {
    final long coordinates = stampCoordinates;
    if (coordinates == FrameSlotAllocator.NO_SLOT_COORDINATES || coordinates == STAMP_COORDINATES_UNBOUND) {
      // Not frame-slot-backed, or nothing published yet. A live page's memory cannot be torn by slot
      // reuse; a closed one must still never validate.
      return closed.get()
          ? STAMP_INVALID
          : STAMP_UNBACKED;
    }
    final long stamp = FrameSlotAllocator.getInstance().acquireVersion((int) (coordinates >>> 32), (int) coordinates);
    // ORDER IS LOAD-BEARING: the closed check must come AFTER the version acquire, never before.
    // Teardown publishes closed=true BEFORE releasing the slot (see close()/markOrphaned()), so
    // observing closed==false HERE proves the slot had not been released when the version was
    // acquired — any later release bumps it and validateStamp fails. With the check first there
    // is an ABA window: a slot torn down AND re-issued between the check and the acquire hands
    // back a fresh, stable, EVEN version over another page's bytes, and every read of this
    // page's stale segment then "validates". That surfaced as silent key loss under eviction
    // pressure in HOTLeafUseAfterCloseTest.
    if (closed.get()) {
      return STAMP_INVALID;
    }
    return stamp;
  }

  /**
   * Whether every read since {@code stamp} was taken saw stable bytes. An {@link #STAMP_UNBACKED}
   * stamp validates as long as the page is still open (the memory cannot be reclaimed otherwise); an
   * odd stamp never does; and neither kind validates across a rebind.
   *
   * @param bindingAtRead the value {@link #readStampBinding()} returned before the stamp was taken
   * @param stamp a value previously returned by {@link #readStamp()}
   * @return {@code true} iff reads under {@code stamp} are trustworthy
   */
  public boolean validateStamp(final long bindingAtRead, final long stamp) {
    // No load taken under the stamp may sink below the generation check, or the check would be
    // answering about a moment earlier than the reads it is certifying. A volatile load is an
    // ACQUIRE, which stops later accesses floating up but does nothing to stop earlier ones sinking
    // down — so the fence is not redundant with the volatile field below.
    VarHandle.acquireFence();
    // FIRST, and for both stamp kinds. The binding is what makes a stamp interpretable at all: if the
    // page has been re-bound since it was taken, the stamp belongs to a slot this page no longer
    // reads, and the version check below would compare it against an unrelated counter. This also
    // covers the segment swap itself, so the UNBACKED branch is not a special case — a page that
    // swapped from unbacked to frame-backed, or the reverse, changes generation like any other.
    // An ODD binding was snapshotted mid-swap or after teardown and can never be certified, whatever
    // it compares to.
    if (stampBindingGeneration != bindingAtRead || (bindingAtRead & 1L) != 0L) {
      return false;
    }
    if (stamp == STAMP_UNBACKED) {
      // Unbacked memory has no slot version to consult; detecting a close between snapshot and
      // validation is the strongest check available (and all that memory outside the frame slots
      // needs — its owner's release path is what recycles it).
      return !closed.get();
    }
    if ((stamp & 1L) != 0L) {
      return false;
    }
    final long coordinates = stampCoordinates;
    if (coordinates == STAMP_COORDINATES_UNBOUND || coordinates == FrameSlotAllocator.NO_SLOT_COORDINATES) {
      // A backed stamp was issued, so coordinates were bound when it was read; reaching here means
      // the binding was reset by a concurrent segment swap — the old stamp is no longer provable.
      return false;
    }
    return FrameSlotAllocator.getInstance().validateVersion((int) (coordinates >>> 32), (int) coordinates, stamp);
  }

  /**
   * Capacity of the backing slot, the hard upper bound on any length field read from slot memory. A
   * torn read can fabricate arbitrary lengths; clamping against this before allocating turns a
   * potential multi-gigabyte allocation into a small failed read that stamp validation resolves.
   */
  public long slotCapacity() {
    return packedBody == null
        ? slotMemory.byteSize()
        : DEFAULT_SIZE;
  }

  /**
   * The allocator slot {@code segment} lives in, for {@link #stampCoordinates}. Publisher-side only —
   * called inside a rebind window, never by a reader.
   *
   * @param segment the segment about to become {@link #slotMemory}, or {@code null}
   * @return packed slot coordinates, {@link FrameSlotAllocator#NO_SLOT_COORDINATES} when the memory
   *         is not a live frame slot, or {@link #STAMP_COORDINATES_UNBOUND} when there is no segment
   */
  private long slotCoordinatesOf(final @Nullable MemorySegment segment, final @Nullable MemorySegment baseSegment) {
    if (segment == null) {
      return STAMP_COORDINATES_UNBOUND;
    }
    final MemorySegmentAllocator allocator = Allocators.getInstance();
    if (!(allocator instanceof final FrameSlotAllocator frameSlotAllocator)) {
      return FrameSlotAllocator.NO_SLOT_COORDINATES;
    }
    // Resolve against the segment the ALLOCATOR handed out, which is the whole allocation — for a
    // zero-copy leaf that is stampBaseSegment, not the slice in slotMemory. See the field javadoc.
    return frameSlotAllocator.slotCoordinates(baseSegment != null
        ? baseSegment
        : segment);
  }

  /**
   * Swap {@link #slotMemory}, re-binding the optimistic-read slot binding around the swap.
   *
   * <p>
   * The ONLY place {@link #slotMemory} may be assigned after construction. A stale binding points at
   * the OLD slot, whose version moves independently of the bytes now being read, so a reader would
   * validate against a slot it is no longer reading — the false positive the protocol must never
   * produce.
   * </p>
   *
   * <p>
   * <b>This is a seqlock write.</b> The generation is driven ODD before anything else moves and EVEN
   * again once everything has, so the window in which segment and coordinates disagree is exactly the
   * window in which no stamp can validate. It cannot be relaxed into a single trailing increment: a
   * volatile store has RELEASE semantics, which stops earlier accesses sinking below it but does
   * nothing to stop the PLAIN store to {@link #slotMemory} being hoisted above it — so with only a
   * trailing bump, a reader whose data load already returned the NEW bytes could still read the OLD
   * generation at validation time and certify bytes the publisher was mid-way through writing. With
   * the odd marker published first, and the {@code storeStore} fence pinning it there, the data store
   * cannot become visible before the odd store, so a reader that saw the new bytes must, by
   * coherence, see at least the odd generation when it validates.
   * </p>
   *
   * @param segment the new backing segment
   */
  /** Complete a slot-memory publication after every potentially-throwing operation has succeeded. */
  private void publishSlotMemory(final MemorySegment segment, final long coordinates) {
    final long generation = stampBindingGeneration;
    stampBindingGeneration = generation + 1;
    VarHandle.storeStoreFence();
    // The new segment IS the allocation, so any zero-copy base override no longer applies — and
    // leaving it set would resolve the OLD, already-released allocation and hand back coordinates
    // for a slot this page no longer reads.
    stampBaseSegment = null;
    slotMemory = segment;
    stampCoordinates = coordinates;
    stampBindingGeneration = generation + 2;
  }

  // ===== Guard-based lifetime management =====

  /**
   * Acquire a guard (increment reference count). Pages with guards cannot be evicted.
   *
   * @return true if the guard was acquired, false if the page is already closed or orphaned
   */
  public boolean acquireGuard() {
    if (closed.get() || isOrphaned) {
      return false;
    }
    guardCount.incrementAndGet();
    // Double-check after increment to prevent acquire-after-close/orphan race.
    if (closed.get() || isOrphaned) {
      // Lost the race with close()/markOrphaned(): undo the guard. If this was the last
      // guard on an orphaned-but-not-yet-closed page, complete the deferred teardown so
      // the off-heap slot is not leaked.
      if (guardCount.decrementAndGet() == 0 && isOrphaned) {
        if (closed.compareAndSet(false, true)) {
          releaseMemory();
        }
      }
      return false;
    }
    hot = true;
    return true;
  }

  /**
   * Release a guard (decrement reference count). If orphaned and guard count reaches zero, close the
   * page. Uses atomic close-once to prevent TOCTOU race between releaseGuard and markOrphaned.
   */
  public void releaseGuard() {
    final int remaining = guardCount.decrementAndGet();
    if (remaining < 0) {
      throw new IllegalStateException("Guard count underflow for page " + recordPageKey);
    }
    // MEM-104: a second reader may have taken its guard between the count and the mark. Behind the mark
    // no guard succeeds any more, so only a zero seen after it is final.
    if (remaining == 0 && isOrphaned && guardCount.get() == 0) {
      if (closed.compareAndSet(false, true)) {
        releaseMemory();
      }
    }
  }

  /**
   * Get current guard count.
   *
   * @return guard count
   */
  public int getGuardCount() {
    return guardCount.get();
  }

  /**
   * Mark page as orphaned: it left its owning structure, so no new guard is handed out and the last
   * {@link #releaseGuard()} tears the page down. The physical teardown of an UNGUARDED page is
   * {@link #close()}'s job, exactly as {@link CacheablePage#markOrphaned()} specifies and as
   * {@code KeyValueLeafPage} implements it — {@link CacheablePage#retire()} is the two together.
   *
   * <p>
   * Marking takes no monitor, which is what lets a cache publish the orphan bit while still holding
   * the lock that serializes its detachments: a thread that finds the mapping gone then also sees
   * that the page is dead, rather than taking a page the cache is about to close as its own. Doing
   * the teardown here would put {@link #releaseMemory()}'s monitor back under that lock (MEM-202).
   * </p>
   */
  public void markOrphaned() {
    isOrphaned = true;
  }

  /**
   * Check if page is orphaned.
   *
   * @return true if orphaned
   */
  public boolean isOrphaned() {
    return isOrphaned;
  }

  /**
   * Close the page and release its off-heap memory. Thread-safe; only the first effective call
   * releases the memory segment.
   *
   * <p>
   * <b>Guard-aware teardown.</b> A page with live guards is in active use by a reader, so the slot
   * release is deferred: the page is marked orphaned and the last {@link #releaseGuard()} performs
   * the actual teardown. This guarantees eviction can never free a slot out from under a reader that
   * has already acquired a guard — the reader-side eviction race that surfaced as silent key loss
   * under memory pressure. A racing {@link #acquireGuard()} sees {@link #isOrphaned} on its
   * post-increment re-check and retries instead.
   */
  public void close() {
    isOrphaned = true;
    if (guardCount.get() == 0) {
      if (closed.compareAndSet(false, true)) {
        releaseMemory();
      }
    }
  }

  /**
   * Release off-heap memory and references retained solely by this page. Must only be called once —
   * callers must first win the {@link #closed} transition after observing zero live guards.
   */
  private synchronized void releaseMemory() {
    // Permanently tombstone this page's stamp binding before invoking an external releaser. The
    // ordinary frame-slot releaser bumps its slot version, but a releaser that fails before that
    // bump must still make every outstanding optimistic read retry. Leaving the generation odd is
    // sufficient and adds no load to the read-side validation path.
    stampBindingGeneration |= 1L;
    Throwable failure = null;
    try {
      if (releaser != null) {
        releaser.run();
      }
    } catch (final RuntimeException | Error frameReleaseFailure) {
      failure = frameReleaseFailure;
    }
    final Throwable sideReferenceReleaseFailure = retireAndReleaseSideReferences();
    try {
      if (sideReferenceReleaseFailure != null) {
        if (failure == null) {
          failure = sideReferenceReleaseFailure;
        } else {
          addSuppressedSafely(failure, sideReferenceReleaseFailure);
        }
      }
    } finally {
      completePageRef = null;
    }
    if (failure instanceof RuntimeException runtimeException) {
      throw runtimeException;
    }
    if (failure instanceof Error error) {
      throw error;
    }
  }

  /** Preserve the primary teardown failure even for a reused Throwable or disabled suppression. */
  public static void addSuppressedSafely(final Throwable primary, final Throwable secondary) {
    if (primary == secondary) {
      return;
    }
    try {
      primary.addSuppressed(secondary);
    } catch (final RuntimeException | Error ignored) {
      // Teardown must keep propagating the failure that triggered cleanup.
    }
  }

  /** Release unpublished constructor/growth ownership without replacing the triggering failure. */
  private static void releaseAfterFailure(final Throwable primary, final @Nullable Runnable owner) {
    if (owner == null) {
      return;
    }
    try {
      owner.run();
    } catch (final RuntimeException | Error cleanupFailure) {
      addSuppressedSafely(primary, cleanupFailure);
    }
  }

  /**
   * Enter one allocation-free side-map access. The second lifecycle read closes the race in which
   * retirement starts after the first check but before this reader is published.
   */
  void beginSideReferenceRead() {
    if (sideReferenceLifecycle.get() != SIDE_REFERENCES_ACTIVE) {
      throw sideReferencesRetiredException();
    }
    sideReferenceReaders.incrementAndGet();
    if (sideReferenceLifecycle.get() != SIDE_REFERENCES_ACTIVE) {
      // This decrement can be the transition to zero after the retiring thread already returned.
      // Route it through the ordinary exit so exactly one thread performs deferred reclamation.
      endSideReferenceRead();
      throw sideReferencesRetiredException();
    }
  }

  /**
   * Diagnostic/cache-accounting variant: a retired page retains no cache-owned side-map storage and
   * should report zero rather than allocate an exception merely to sample its weight.
   */
  private boolean tryBeginSideReferenceRead() {
    if (sideReferenceLifecycle.get() != SIDE_REFERENCES_ACTIVE) {
      return false;
    }
    sideReferenceReaders.incrementAndGet();
    if (sideReferenceLifecycle.get() != SIDE_REFERENCES_ACTIVE) {
      endSideReferenceRead();
      return false;
    }
    return true;
  }

  void endSideReferenceRead() {
    final int remaining = sideReferenceReaders.decrementAndGet();
    if (remaining < 0) {
      throw new IllegalStateException("Side-reference reader count underflow for page " + recordPageKey);
    }
    if (remaining == 0) {
      // Never surface deferred cleanup failure from a reader's finally block: doing so would replace
      // that reader's successful result or stable corruption exception. clear() already severs the
      // PageReference graph before trim() can be the (exceptional) failing operation.
      tryReleaseRetiredSideReferences();
    }
  }

  /**
   * Retire the side map after the frame releaser has invalidated its stamp. Retirement itself never
   * waits: an already-published reader keeps the table stable and the last exit performs the clear.
   *
   * @return a synchronous cleanup failure when this thread won reclamation; deferred reader cleanup
   *         deliberately consumes its own failure
   */
  private @Nullable Throwable retireAndReleaseSideReferences() {
    if (!sideReferenceLifecycle.compareAndSet(SIDE_REFERENCES_ACTIVE, SIDE_REFERENCES_RETIRED)) {
      return null;
    }
    return tryReleaseRetiredSideReferences();
  }

  /** Claim and perform exactly-once reclamation when no published side-map reader remains. */
  private @Nullable Throwable tryReleaseRetiredSideReferences() {
    // The mark first: a zero seen before it may already be outdated by a reader that entered since.
    if (sideReferenceLifecycle.get() != SIDE_REFERENCES_RETIRED || sideReferenceReaders.get() != 0
        || !sideReferenceLifecycle.compareAndSet(SIDE_REFERENCES_RETIRED, SIDE_REFERENCES_RELEASING)) {
      return null;
    }
    Throwable failure = null;
    try {
      pageReferences.releaseRetainedReferences();
    } catch (final RuntimeException | Error sideReferenceReleaseFailure) {
      failure = sideReferenceReleaseFailure;
    } finally {
      sideReferenceLifecycle.set(SIDE_REFERENCES_RELEASED);
    }
    return failure;
  }

  private FrameReusedException sideReferencesRetiredException() {
    return new FrameReusedException("HOT leaf " + recordPageKey + " side references were retired after frame reuse");
  }

  /** Package-private lifecycle probes used by deterministic retirement-race tests. */
  boolean sideReferencesRetired() {
    return sideReferenceLifecycle.get() != SIDE_REFERENCES_ACTIVE;
  }

  boolean sideReferencesReleased() {
    return sideReferenceLifecycle.get() == SIDE_REFERENCES_RELEASED;
  }

  // ===== KeyValuePage interface implementation =====

  @Override
  public long getPageKey() {
    return recordPageKey;
  }

  /**
   * The key of a page that no cache has admitted (MEM-205). A field of its own for that would make
   * every leaf eight bytes larger; the key field has room for it: it holds this reference from the
   * birth of the page to its first admission and never again. No cache holds a page under it.
   */
  private static final PageReference NEVER_CACHED = new PageReference();

  /**
   * Last reference this page was cached under, {@code null} after its mapping was removed, and
   * {@link #NEVER_CACHED} before the first admission. Volatile: written by the caching thread, read
   * by the transaction tearing down its page containers, with no lock between them.
   *
   * <p>
   * Writers are the cache alone: the admission, inside the per-key compute that publishes the
   * mapping, and the detachments that forget the key. Readers hold no lock. What they get is the
   * reference and nothing behind it that changes: they compare it by identity, or hand it to the
   * cache's map as a key, which reads the five numbers of its identity. Those were written before the
   * reference became a key and stay as they are while it is one, and this field is written after
   * that, so the volatile read that brings the reference brings them too. No reader follows the
   * reference to its page, its fragments or its log entry.
   */
  // Sonar S3077 asks for more than a volatile reference when the object behind it is shared and
  // changes. Here only the reference is published; see above. An atomic holder would be one more
  // object for every leaf.
  @SuppressWarnings("java:S3077")
  private volatile PageReference lastCacheKey = NEVER_CACHED;

  @Override
  public PageReference lastCacheKey() {
    final PageReference key = lastCacheKey;
    return key == NEVER_CACHED
        ? null
        : key;
  }

  @Override
  public void setLastCacheKey(final PageReference cacheKey) {
    // To forget a key is no admission: a page that was never cached stays one. Only the thread that
    // admits a page takes it out of that state, before its mapping is published.
    if (cacheKey == null && lastCacheKey == NEVER_CACHED) {
      return;
    }
    this.lastCacheKey = cacheKey;
  }

  @Override
  public boolean neverCached() {
    return lastCacheKey == NEVER_CACHED;
  }

  @Override
  public IndexType getIndexType() {
    return indexType;
  }

  @Override
  public int getRevision() {
    return revision;
  }

  @Override
  public int size() {
    return entryCount;
  }

  @Override
  public boolean isClosed() {
    return closed.get();
  }

  @Override
  public MemorySegment slots() {
    return slotMemory;
  }

  /**
   * Whether this leaf is an immutable compact read image. The slot bytes and any retained wire
   * metadata live in a compact-image pool block, or in a scratch lease when the pool's account
   * refused one ({@link #holdsScratchImage()}); the page releases either from its teardown. Writers
   * take an independent writable copy. The fragment cache keeps such images in the half allocator
   * pressure cannot reclaim, with the heap-resident ones: every decoded HOT leaf image is native now,
   * so that the segment accessors shared by all pages only ever see native receivers (see
   * {@link io.sirix.page.PageLayout#getBitmapWord(byte[], int)}).
   */
  public boolean isCompactImage() {
    return binarySearchOnly;
  }

  @Override
  public int getUsedSlotsSize() {
    return usedSlotMemorySize;
  }

  @Override
  public MemorySegment getSlot(int slotNumber) {
    if (slotNumber < 0 || slotNumber >= entryCount) {
      return null;
    }
    if (packedBody != null) {
      final int keyLength = packedBody.keyTailLength(slotNumber);
      final long value = packedBody.valueRef(slotNumber);
      final byte[] slot = new byte[2 * Short.BYTES + keyLength + refLength(value)];
      final MemorySegment ordinary = MemorySegment.ofArray(slot);
      ordinary.set(JAVA_SHORT_UNALIGNED, 0, (short) keyLength);
      packedBody.copyKeyTail(slotNumber, keyLength, slot, Short.BYTES);
      ordinary.set(JAVA_SHORT_UNALIGNED, Short.BYTES + (long) keyLength, (short) refLength(value));
      copyRefInto(value, 0, slot, 2 * Short.BYTES + keyLength, refLength(value));
      return ordinary;
    }
    final int offset = slotOffsets[slotNumber];
    return slotMemory.asSlice(offset, getSlotSize(slotNumber));
  }

  /** Exact encoded size of one slot without materialising a {@link MemorySegment} slice. */
  public int getSlotSize(final int slotNumber) {
    Objects.checkIndex(slotNumber, entryCount);
    if (packedBody != null) {
      return 2 * Short.BYTES + packedBody.keyTailLength(slotNumber) + refLength(packedBody.valueRef(slotNumber));
    }
    final int offset = slotOffsets[slotNumber];
    final int suffixLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, offset));
    final int valueOffset = offset + 2 + suffixLen;
    final int valueLen = Short.toUnsignedInt(SegmentAccess.getShortLE(slotMemory, valueOffset));
    return 2 + suffixLen + 2 + valueLen;
  }

  @Override
  public byte[] getSlotAsByteArray(int slotNumber) {
    MemorySegment slot = getSlot(slotNumber);
    if (slot == null) {
      return null;
    }
    byte[] data = new byte[(int) slot.byteSize()];
    MemorySegment.copy(slot, ValueLayout.JAVA_BYTE, 0, data, 0, data.length);
    return data;
  }

  @Override
  public void setSlot(MemorySegment data, int slotNumber) {
    // For HOTLeafPage, this is handled by put()
    throw new UnsupportedOperationException("Use put() for HOTLeafPage");
  }

  @Override
  public void setSlot(byte[] recordData, int offset) {
    // For HOTLeafPage, this is handled by put()
    throw new UnsupportedOperationException("Use put() for HOTLeafPage");
  }

  @Override
  public MemorySegment deweyIds() {
    return null; // HOTLeafPage doesn't use Dewey IDs
  }

  @Override
  public int getUsedDeweyIdSize() {
    return 0;
  }

  @Override
  public byte[] getDeweyIdAsByteArray(int offset) {
    return null;
  }

  @Override
  public MemorySegment getDeweyId(int offset) {
    return null;
  }

  @Override
  public void setDeweyId(byte[] deweyId, int offset) {
    // Not supported
  }

  @Override
  public void setDeweyId(MemorySegment deweyId, int offset) {
    // Not supported
  }

  @Override
  public void setRecord(DataRecord record) {
    throw new UnsupportedOperationException("HOTLeafPage uses put() instead of setRecord()");
  }

  @Override
  public DataRecord[] records() {
    return null; // HOTLeafPage stores raw key-value pairs, not DataRecords
  }

  @Override
  public DataRecord getRecord(int offset) {
    return null;
  }

  @Override
  @SuppressWarnings("unchecked")
  public <I extends Iterable<DataRecord>> I values() {
    // Return empty list - HOTLeafPage stores raw key-value pairs
    List<DataRecord> emptyList = Collections.emptyList();
    return (I) emptyList;
  }

  @Override
  public void setPageReference(long key, PageReference reference) {
    Objects.requireNonNull(reference);
    beginSideReferenceRead();
    try {
      pageReferences.put(key, reference);
      segmentReferencesChanged = true;
    } finally {
      endSideReferenceRead();
    }
  }

  /** Whether a segment reference was put or removed since this leaf was copied or built. */
  public boolean hasChangedSegmentReferences() {
    return segmentReferencesChanged;
  }

  /**
   * Install an unpublished leaf's decoded side trailer: {@code count} (compositeKey, diskOffset)
   * pairs stored interleaved in {@code pairs[0..2*count)}, under one lifecycle hold.
   *
   * <p>
   * The map is created already sized for {@code count} (fastutil sizes its tables in the
   * constructor), so no rehash of an empty table is ever inlined here, and the loop touches only
   * primitive arrays and final classes: there is no interface call inside it whose receiver-type
   * guard a JIT could hoist above the loop. Both shapes previously deoptimized the compiled decoder
   * in the middle of cold lookups. The install is atomic: a rejected pair leaves the leaf unchanged.
   * </p>
   */
  public void readSideReferences(final long[] pairs, final int count) {
    Objects.requireNonNull(pairs);
    if (count < 0) {
      throw new IllegalArgumentException("Negative HOT-leaf side-reference count");
    }
    if ((long) count * 2 > pairs.length) {
      throw new IndexOutOfBoundsException("Truncated HOT-leaf side-reference trailer");
    }
    beginSideReferenceRead();
    try {
      if (!pageReferences.isEmpty()) {
        throw new IllegalStateException("Side-reference decoding requires an empty unpublished leaf");
      }
      if (count == 0) {
        return;
      }
      final SideReferenceMap decoded = new SideReferenceMap(count);
      for (int index = 0, pair = 0; index < count; index++, pair += 2) {
        final long offset = pairs[pair + 1];
        if (offset < 0) {
          throw new IllegalStateException("Invalid HOT-leaf side-reference offset");
        }
        decoded.put(pairs[pair], new PageReference().setKey(offset));
      }
      pageReferences = decoded;
    } finally {
      endSideReferenceRead();
    }
  }

  /** Package-private probe for decoder tests: the side map's current table slot count. */
  int sideReferenceTableCapacity() {
    beginSideReferenceRead();
    try {
      return pageReferences.tableCapacity();
    } finally {
      endSideReferenceRead();
    }
  }

  /** Apply the owning resource identity without a temporary values view, array or list. */
  public void fixupSideReferenceIds(final long databaseId, final long resourceId) {
    beginSideReferenceRead();
    try {
      pageReferences.fixupIds(databaseId, resourceId);
    } finally {
      endSideReferenceRead();
    }
  }

  @Override
  public PageReference getPageReference(long key) {
    if (READ_WORK_DIAG) {
      SIDE_REFERENCE_READS.increment();
    }
    beginSideReferenceRead();
    try {
      return pageReferences.get(key);
    } finally {
      endSideReferenceRead();
    }
  }

  /**
   * Remove a side-map reference (an overflow page no longer referenced after its owning slot shrank
   * or was tombstoned). Returns the removed reference or {@code null} if absent.
   */
  public @Nullable PageReference removePageReference(long key) {
    beginSideReferenceRead();
    try {
      final PageReference removed = pageReferences.remove(key);
      segmentReferencesChanged |= removed != null;
      return removed;
    } finally {
      endSideReferenceRead();
    }
  }

  /**
   * The slot whose value is a referenced posting-chunk marker carrying {@code refKey}, or {@code -1}.
   * A posting index's composite keys are not 8-byte path keys, so a referenced chunk's side reference
   * is routed to the leaf that holds the marker, not by {@link #overflowPageRefOwnerSlot}'s
   * derivation. A bounded scan of this leaf's slot headers locates the owner during structural moves
   * and detects local side-map collisions when a folded payload is referenced.
   */
  public int findReferencedPostingOwner(final long refKey) {
    if (indexType != IndexType.CAS && indexType != IndexType.VALIDTIME) {
      return -1;
    }
    for (int index = 0; index < entryCount; index++) {
      final long ref = valueRef(index);
      if (NodeReferencesSerializer.isReferenced(this, ref) && refLongBEAt(ref, 1) == refKey) {
        return index;
      }
    }
    return -1;
  }

  /** Number of side-map references on this page. */
  public int segmentRefCount() {
    beginSideReferenceRead();
    try {
      return pageReferences.size();
    } finally {
      endSideReferenceRead();
    }
  }

  /**
   * Conservative, allocation-free estimate of the heap retained by this HOT leaf, excluding its
   * separately charged native slot frame. The fixed charge covers the leaf object, slot-offset and
   * dirty-bit arrays, atomics, and an empty side map; variable arrays and side references are added
   * explicitly so a bounded cache remains honest for unusually deep keys and large projection leaves.
   *
   * @return estimated retained heap bytes, or zero once eviction has retired this leaf
   */
  public long estimatedRetainedHeapBytes() {
    if (!tryBeginSideReferenceRead()) {
      return 0L;
    }
    try {
      return estimatedRetainedHeapBytesUnderSideReferenceRead();
    } finally {
      endSideReferenceRead();
    }
  }

  /**
   * Validate the canonical committed-cache ownership shape and return its retained-heap estimate in
   * the same side-map critical section. Canonical cached leaves are fully materialized and their side
   * references are durable key-only objects: an in-memory side page, fragment chain, pending/log
   * claim, or {@link #completePageRef} would retain a graph that the bounded cache weight does not
   * charge.
   *
   * <p>
   * The validation and estimate are allocation-free and atomic with respect to side-map retirement. A
   * retired leaf fails loudly with {@link FrameReusedException}; a live but noncanonical leaf fails
   * with {@link IllegalStateException} rather than entering the cache under an incomplete weight.
   * </p>
   *
   * @return the conservative on-heap byte estimate for a canonical cache-admission leaf
   */
  public long estimatedCanonicalCacheRetainedHeapBytes() {
    beginSideReferenceRead();
    try {
      if (completePageRef != null || !pageReferences.allCanonicalCacheReferences()) {
        throw new IllegalStateException(
            "HOT leaf " + recordPageKey + " retains noncanonical ownership state at cache admission");
      }
      return estimatedRetainedHeapBytesUnderSideReferenceRead();
    } finally {
      endSideReferenceRead();
    }
  }

  /** Caller must hold one side-reference read critical section. */
  private long estimatedRetainedHeapBytesUnderSideReferenceRead() {
    long bytes = ESTIMATED_FIXED_HEAP_BYTES + (packedBody == null
        ? 0
        : packedBody.heapBytes());
    bytes += estimatedArrayHeapBytes(commonPrefix.length, Byte.BYTES);
    bytes += estimatedArrayHeapBytes(ancestorOwnedBits.length, Integer.BYTES);
    bytes += estimatedArrayHeapBytes(ancestorOwnedValues.length, Byte.BYTES);
    bytes += estimatedArrayHeapBytes(densePKBytes == null
        ? 0
        : densePKBytes.length, Byte.BYTES);
    bytes += estimatedArrayHeapBytes(densePKShorts == null
        ? 0
        : densePKShorts.length, Short.BYTES);
    bytes += estimatedArrayHeapBytes(densePKInts == null
        ? 0
        : densePKInts.length, Integer.BYTES);
    bytes += (long) pageReferences.size() * ESTIMATED_SIDE_REFERENCE_HEAP_BYTES;
    return bytes;
  }

  private static long estimatedArrayHeapBytes(final int length, final int elementBytes) {
    return length == 0
        ? 0L
        : ESTIMATED_ARRAY_OVERHEAD_BYTES + (long) length * elementBytes;
  }

  /**
   * Allocation-free proof that every overflow/side-map reference has a durable offset and no live,
   * frozen, or pending transaction claim.
   *
   * @return {@code true} when this leaf can be serialized without recursive side-page writes
   */
  /**
   * Would serializing this leaf right now emit a sparse VERSIONED FRAGMENT rather than a
   * self-contained image? True when the leaf descends from a committed complete fragment and carries
   * uncommitted modifications: the serializer then writes ONLY the dirty entries, because the
   * committed read path re-combines fragment chains.
   *
   * <p>
   * A consumer that reloads a single serialized image STANDALONE — the pinned trie spill's
   * mid-transaction write is the one such consumer — must never write this shape: the deserializer
   * has no chain to combine, so the reload would present the dirty subset as the whole leaf and
   * silently drop every clean entry. Keys vanishing from a live trie leaf surface later as routing
   * contradictions (an I8-unsafe branch, a descent landing on a since-released sibling), far from
   * this cause. The spill's eligibility check excludes this shape; the leaf stays resident until a
   * commit resets its dirty tracking.
   * </p>
   */
  public boolean wouldEmitSparseFragment() {
    return getCompletePageRef() != null && hasDirty();
  }

  public boolean allSideReferencesDurableAndUnclaimed() {
    beginSideReferenceRead();
    try {
      return pageReferences.allDurableAndUnclaimed();
    } finally {
      endSideReferenceRead();
    }
  }

  /**
   * Side-map keys in ascending order — the serializer emits entries sorted so identical maps produce
   * identical bytes.
   */
  public long[] overflowPageRefKeysSorted() {
    final long[] keys;
    beginSideReferenceRead();
    try {
      keys = pageReferences.keySet().toLongArray();
    } finally {
      endSideReferenceRead();
    }
    Arrays.sort(keys);
    return keys;
  }

  /**
   * Copy the side-map's primitive keys into serializer-owned scratch. The order is deliberately
   * unspecified; the serializer sorts the populated prefix before emitting it.
   *
   * @param destination destination with capacity of at least {@link #segmentRefCount()}
   * @return number of copied keys
   */
  public int copyOverflowPageRefKeysInto(final long[] destination) {
    beginSideReferenceRead();
    try {
      return pageReferences.copyKeysInto(destination);
    } finally {
      endSideReferenceRead();
    }
  }

  /**
   * Commit descent into side-map references, mirroring {@code KeyValueLeafPage#commit} for overflow
   * references (#1076): segment pages hang off this map WITHOUT a TransactionIntentLog entry (logKey
   * stays NULL), so the default {@code Page#commit}'s logKey filter would skip them and the leaf
   * would serialize dangling {@code -1} keys. The storage-engine writer's commit branch writes each
   * in-memory {@link OverflowPage} and assigns its durable offset key strictly before this leaf's own
   * bytes are produced.
   */
  @Override
  public void commit(final StorageEngineWriter pageWriteTrx) {
    beginSideReferenceRead();
    try {
      pageReferences.commitReferences(pageWriteTrx);
    } finally {
      endSideReferenceRead();
    }
  }

  @Override
  public Set<Map.Entry<Long, PageReference>> referenceEntrySet() {
    beginSideReferenceRead();
    try {
      // Convert fastutil entry set to standard Set<Map.Entry>
      Set<Map.Entry<Long, PageReference>> result = new HashSet<>();
      for (var entry : pageReferences.long2ObjectEntrySet()) {
        result.add(Map.entry(entry.getLongKey(), entry.getValue()));
      }
      return result;
    } finally {
      endSideReferenceRead();
    }
  }

  @Override
  @SuppressWarnings("unchecked")
  public <C extends KeyValuePage<DataRecord>> C newInstance(long recordPageKey, IndexType indexType,
      StorageEngineReader storageEngineReader) {
    return (C) new HOTLeafPage(recordPageKey, storageEngineReader.getRevisionNumber(), indexType);
  }

  // ===== Page interface =====

  @Override
  public List<PageReference> getReferences() {
    beginSideReferenceRead();
    try {
      // HOTLeafPage doesn't have child page references in the traditional sense
      // Return the overflow page references
      return new ArrayList<>(pageReferences.values());
    } finally {
      endSideReferenceRead();
    }
  }

  @Override
  public PageReference getOrCreateReference(int offset) {
    return null; // HOTLeafPage doesn't have child references
  }

  @Override
  public boolean setOrCreateReference(int offset, PageReference pageReference) {
    return false;
  }

  // ===== Prefix compression accessors =====

  /**
   * Get the common prefix shared by all keys in this page.
   *
   * @return the common prefix (never null, may be empty)
   */
  public byte[] getCommonPrefix() {
    return commonPrefix;
  }

  /**
   * Get the common prefix length.
   *
   * @return the length of the common prefix
   */
  public int getCommonPrefixLen() {
    return commonPrefixLen;
  }

  /**
   * Get the slot offset for the given entry index (for serialization).
   *
   * @param index the entry index
   * @return the offset into slotMemory
   * @throws IllegalStateException on a stored leaf, which has no slots
   */
  public int getSlotOffset(int index) {
    if (packedBody != null) {
      throw new IllegalStateException("A stored HOT leaf has no slot directory");
    }
    return slotOffsets[index];
  }

  // ===== Utility methods =====

  @Override
  public long getActualMemorySize() {
    // What this page RETAINS, not what it reads through. Whenever slotMemory is a slice of a larger
    // allocation this page will release — an allocator frame rounded up to its size class, or a
    // transferred decompression frame — stampBaseSegment is that allocation, and the cache has to be
    // charged all of it or eviction frees more than the budget ever counted. A page whose memory IS
    // its slot memory, and a compact image, leave that override null and stay exact: a compact image's
    // pool block is charged to the compact-image pool's own account (MEM-301), class slack included.
    final MemorySegment retained = stampBaseSegment;
    if (retained != null) {
      return retained.byteSize();
    }
    if (packedBody != null && slotMemory != null) {
      return packedBody.byteSize();
    }
    return slotMemory != null
        ? slotMemory.byteSize()
        : 0;
  }

  @Override
  public boolean holdsFrameOfClass(final int classIdx) {
    final long coordinates = stampCoordinates;
    return !closed.get() && coordinates >= 0L && (int) (coordinates >>> 32) == classIdx;
  }

  @Override
  public boolean holdsCompactImageBlockOfClass(final int classIndex) {
    return !closed.get() && releaser instanceof CompactImagePool.Block block && block.classIndex() == classIndex;
  }

  /**
   * Whether this compact image lives in a scratch lease because the compact-image account refused it
   * (MEM-301). A cache must not retain such an image: the lease is lent memory, held only while a
   * reader uses the page.
   */
  public boolean holdsScratchImage() {
    return releaser instanceof CompactImagePool.ScratchImage;
  }

  @Override
  public void markAccessed() {
    hot = true;
  }

  @Override
  public boolean isHot() {
    return hot;
  }

  @Override
  public void clearHot() {
    hot = false;
  }

  @Override
  public void incrementVersion() {
    version.incrementAndGet();
  }

  /**
   * Get current version.
   *
   * @return version number
   */
  public int getVersion() {
    return version.get();
  }

  // ===== Slot-granular CoW: dirty bitmap accessors =====

  /**
   * Mark an entry index as dirty. Centralized in mutators so writers stay oblivious. No bounds-check
   * — callers already validated against entryCount before invoking a mutator.
   *
   * <p>
   * Public so the SLIDING_SNAPSHOT carry-forward
   * ({@link io.sirix.settings.VersioningType#carryForwardAgingHOTEntries}) can mark an aging entry
   * for re-emission without mutating its value.
   * </p>
   */
  public void markEntryDirty(final int index) {
    dirtyBitmap[index >>> 6] |= 1L << (index & 63);
  }

  /**
   * Check if an entry index has been mutated since copy().
   */
  public boolean isEntryDirty(final int index) {
    return index >>> 6 < dirtyBitmap.length && (dirtyBitmap[index >>> 6] & (1L << (index & 63))) != 0;
  }

  /** The first dirty entry index from {@code from} on, or {@link #MAX_ENTRIES}. */
  int nextDirtyEntry(final int from) {
    for (int word = from >>> 6; word < dirtyBitmap.length; word++) {
      final long rest = word == from >>> 6
          ? dirtyBitmap[word] & -1L << from
          : dirtyBitmap[word];
      if (rest != 0) {
        return (word << 6) + Long.numberOfTrailingZeros(rest);
      }
    }
    return MAX_ENTRIES;
  }

  /**
   * Clear every bit in the dirty bitmap. Called on copy() so the new leaf starts clean. Public so
   * cross-package callers (versioning combine) can reset dirty marks on a freshly-merged leaf.
   */
  public void clearDirtyBitmap() {
    for (int i = 0; i < dirtyBitmap.length; i++) {
      dirtyBitmap[i] = 0L;
    }
  }

  /**
   * Number of entries currently marked dirty in the bitmap. Used by tests pinning the slot-granular
   * sparse-fragment invariants — a single-key write must leave dirtyEntryCount equal to 1 so the
   * rev's on-disk fragment carries only that one slot.
   *
   * @return total population count across the dirty bitmap, capped at {@link #entryCount}
   */
  public int dirtyEntryCount() {
    int count = 0;
    for (int i = 0; i < dirtyBitmap.length; i++) {
      count += Long.bitCount(dirtyBitmap[i]);
    }
    return count;
  }

  /**
   * @return {@code true} if at least one entry has been marked dirty.
   */
  public boolean hasDirty() {
    for (int i = 0; i < dirtyBitmap.length; i++) {
      if (dirtyBitmap[i] != 0L) {
        return true;
      }
    }
    return false;
  }

  /**
   * Read a raw word from the dirty bitmap. Exposed for serialization and tests.
   */
  public long getDirtyBitmapWord(final int wordIndex) {
    return dirtyBitmap.length == 0
        ? 0L
        : dirtyBitmap[wordIndex];
  }

  /**
   * Set this leaf's reference to the complete (post-merge) page. The complete page supplies preserved
   * entries when a versioning strategy needs a full-fragment emit at serialize time.
   */
  public void setCompletePageRef(final @Nullable HOTLeafPage completePage) {
    this.completePageRef = completePage;
  }

  /**
   * Whether the transaction log may take the slots of this leaf out of memory: nobody reads it, it
   * can change, and it has no side pages, which a background write may still have to complete.
   */
  public boolean canBeParked() {
    return packedBody == null && !binarySearchOnly && !isClosed() && !isOrphaned() && guardCount.get() == 0
        && segmentRefCount() == 0;
  }

  /**
   * What a leaf leaves behind when its slots are written out: the leaf itself, closed, for what it
   * has on the heap, and where and what the bytes are. It is no part of the leaf, so that a leaf that
   * never leaves the memory is no larger for it.
   */
  public static final class ParkedSlots {
    private static final long NOT_WRITTEN = -1L;

    private long place = NOT_WRITTEN;
    private long checksum;
    private boolean isCopy;
  }

  /**
   * Write the slots out and give their memory back. The leaf is closed after this; what it has on the
   * heap stays for {@link #restoreParked}.
   *
   * @param store takes the bytes
   * @param parked what an earlier call for the same entry left; its place in the file is used again
   */
  public void park(final Writer store, final ParkedSlots parked) {
    if (!canBeParked()) {
      throw new IllegalStateException("HOT leaf " + recordPageKey + " cannot leave the memory");
    }
    parked.checksum = slotChecksum(slotMemory, usedSlotMemorySize);
    parked.isCopy = completePageRef != null;
    parked.place = store.writeSpilledBytes(parked.place, slotMemory, usedSlotMemorySize, DEFAULT_SIZE);
    close();
  }

  /**
   * This parked leaf as it was, in a new page: the same slots, the same changed entries, the same
   * relation to the stored leaf. The commit writes the bytes it would have written without the pause.
   */
  public HOTLeafPage restoreParked(final Writer store, final ParkedSlots parked) {
    if (!isClosed()) {
      throw new IllegalStateException("HOT leaf " + recordPageKey + " is not parked");
    }
    final MemorySegmentAllocator allocator = Allocators.getInstance();
    final AllocatorSegmentReleaser frame = new AllocatorSegmentReleaser(allocator);
    try {
      final MemorySegment slots = Objects.requireNonNull(allocator.allocate(DEFAULT_SIZE));
      frame.bind(slots);
      store.readSpilledBytes(parked.place, slots, usedSlotMemorySize);
      if (slotChecksum(slots, usedSlotMemorySize) != parked.checksum) {
        throw new SirixIOException("The spilled slots of HOT leaf " + recordPageKey + " are damaged");
      }
      final HOTLeafPage leaf = new HOTLeafPage(recordPageKey, revision, indexType, slots, frame, slotOffsets,
          entryCount, usedSlotMemorySize, commonPrefix, commonPrefixLen, false, null, false);
      System.arraycopy(dirtyBitmap, 0, leaf.dirtyBitmap, 0, DIRTY_BITMAP_WORDS);
      leaf.completeDump = completeDump;
      leaf.segmentReferencesChanged = segmentReferencesChanged;
      leaf.olderFragmentChecksums = olderFragmentChecksums;
      leaf.ancestorOwnedBits = ancestorOwnedBits;
      leaf.ancestorOwnedValues = ancestorOwnedValues;
      if (parked.isCopy) {
        // Only its presence is asked for: the leaf already holds every entry of the stored one.
        leaf.completePageRef = leaf;
      }
      return leaf;
    } catch (final RuntimeException | Error failure) {
      releaseAfterFailure(failure, frame);
      throw failure;
    }
  }

  private static long slotChecksum(final MemorySegment slots, final int used) {
    return PageHasher.computeLong(slots.asSlice(0L, used), PageHasher.DEFAULT_ALGORITHM);
  }

  /**
   * @return the complete page reference, or {@code null} if this is a fresh / fully-materialized
   *         leaf.
   */
  public @Nullable HOTLeafPage getCompletePageRef() {
    return completePageRef;
  }

  public boolean isCompleteDump() {
    return completeDump;
  }

  public void setCompleteDump(final boolean completeDump) {
    this.completeDump = completeDump;
  }

  /**
   * Walk the dirty-bitmap word-by-word, invoking {@code consumer} on each set bit's index.
   * Zero-allocation; uses {@link Long#numberOfTrailingZeros} for branchless bit iteration.
   */
  public void iterateDirtyEntries(final IntConsumer consumer) {
    for (int w = 0; w < dirtyBitmap.length; w++) {
      long word = dirtyBitmap[w];
      while (word != 0L) {
        final int bit = Long.numberOfTrailingZeros(word);
        consumer.accept((w << 6) | bit);
        word &= word - 1L;
      }
    }
  }

  /**
   * Shift dirtyBitmap to mirror an insert at {@code pos}: bits in {@code [pos, MAX_ENTRIES-1)} move
   * up by 1. The bit at position {@code pos} after the shift is cleared; the caller subsequently
   * marks the inserted index dirty.
   *
   * <p>
   * Semantically: dirtyBitmap behaves like a bitwise variant of
   * {@code System.arraycopy(slotOffsets, pos, slotOffsets, pos + 1, entryCount - pos)}.
   * </p>
   */
  void shiftDirtyBitmapForInsert(final int pos) {
    if (pos < 0 || pos >= MAX_ENTRIES) {
      return;
    }
    final int posWord = pos >>> 6;
    final int posBit = pos & 63;

    // Walk MSB-word downward so we never overwrite a source word before reading it.
    for (int w = DIRTY_BITMAP_WORDS - 1; w > posWord; w--) {
      final long shifted = dirtyBitmap[w] << 1;
      // Inject bit 63 of the lower word as bit 0 of this word.
      final long carryIn = (dirtyBitmap[w - 1] >>> 63) & 1L;
      dirtyBitmap[w] = shifted | carryIn;
    }
    // posWord: keep [0, posBit), shift [posBit, 62] up to [posBit+1, 63], drop original bit 63
    // (the loop above already absorbed it as carry-in).
    final long lowMask = posBit == 0
        ? 0L
        : (1L << posBit) - 1L;
    final long lowBits = dirtyBitmap[posWord] & lowMask;
    final long shiftedHigh = (dirtyBitmap[posWord] & ~lowMask) << 1;
    long updated = lowBits | shiftedHigh;
    // Clear the inserted slot's bit; caller marks it explicitly afterwards.
    updated &= ~(1L << posBit);
    dirtyBitmap[posWord] = updated;
  }

  /**
   * Clear dirty-bitmap bits at indices &gt;= {@code newEntryCount}. Used after a split/truncation to
   * drop stale bits that no longer correspond to a reachable entry.
   */
  void truncateDirtyBitmap(final int newEntryCount) {
    if (newEntryCount <= 0) {
      clearDirtyBitmap();
      return;
    }
    if (newEntryCount >= MAX_ENTRIES) {
      return;
    }
    final int word = newEntryCount >>> 6;
    final int bit = newEntryCount & 63;
    if (bit == 0) {
      dirtyBitmap[word] = 0L;
    } else {
      dirtyBitmap[word] &= (1L << bit) - 1L;
    }
    for (int w = word + 1; w < DIRTY_BITMAP_WORDS; w++) {
      dirtyBitmap[w] = 0L;
    }
  }

  /**
   * Snapshot the dirty-bitmap into {@code dst} (must have length &gt;= {@link #DIRTY_BITMAP_WORDS}).
   * Used by {@link #splitToWithInsert} for atomic rollback alongside entryCount/usedSlotMemorySize.
   */
  void snapshotDirtyBitmap(final long[] dst) {
    System.arraycopy(dirtyBitmap, 0, dst, 0, DIRTY_BITMAP_WORDS);
  }

  /**
   * Restore the dirty-bitmap from a previously {@link #snapshotDirtyBitmap snapshotted} buffer.
   */
  void restoreDirtyBitmap(final long[] src) {
    System.arraycopy(src, 0, dirtyBitmap, 0, DIRTY_BITMAP_WORDS);
  }

  /**
   * Shift dirtyBitmap to mirror a deletion at {@code pos}: bits in {@code (pos, MAX_ENTRIES)} move
   * down by 1, the bit at {@code pos} is dropped, and the previously-MSB bit becomes 0.
   *
   * <p>
   * HOTLeafPage's {@link #delete(byte[])} currently tombstones in place (no slotOffsets shift); this
   * helper exists for completeness so future compacting-delete code stays correct.
   * </p>
   */
  void shiftDirtyBitmapForDelete(final int pos) {
    if (pos < 0 || pos >= MAX_ENTRIES) {
      return;
    }
    final int posWord = pos >>> 6;
    final int posBit = pos & 63;

    // posWord: keep [0, posBit), shift (posBit, 63] down by 1 to [posBit, 62]. Bit 63 carries in
    // from posWord+1 bit 0 (if any).
    final long lowMask = posBit == 0
        ? 0L
        : (1L << posBit) - 1L;
    final long lowBits = dirtyBitmap[posWord] & lowMask;
    final long highMask = posBit == 63
        ? 0L
        : ~((1L << (posBit + 1)) - 1L);
    final long shiftedHigh = (dirtyBitmap[posWord] & highMask) >>> 1;
    long updated = lowBits | shiftedHigh;
    if (posWord + 1 < DIRTY_BITMAP_WORDS) {
      updated |= (dirtyBitmap[posWord + 1] & 1L) << 63;
    }
    dirtyBitmap[posWord] = updated;
    // Words above posWord: shift down 1, with carry-in from the next word's bit 0.
    for (int w = posWord + 1; w < DIRTY_BITMAP_WORDS; w++) {
      long shifted = dirtyBitmap[w] >>> 1;
      if (w + 1 < DIRTY_BITMAP_WORDS) {
        shifted |= (dirtyBitmap[w + 1] & 1L) << 63;
      }
      dirtyBitmap[w] = shifted;
    }
  }

  @Override
  public String toString() {
    return "HOTLeafPage{" + "pageKey=" + recordPageKey + ", revision=" + revision + ", indexType=" + indexType
        + ", entryCount=" + entryCount + ", usedSlotMemorySize=" + usedSlotMemorySize + ", guardCount="
        + guardCount.get() + ", closed=" + closed.get() + '}';
  }
}
