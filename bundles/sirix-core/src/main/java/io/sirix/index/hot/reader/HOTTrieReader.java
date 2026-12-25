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

package io.sirix.index.hot.reader;

import io.sirix.api.StorageEngineReader;
import io.sirix.index.hot.cache.HOTMiniPageCache.ReadScope;
import io.sirix.index.hot.DiscriminativeBitComputer;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.page.HOTLeafEntry;
import io.sirix.page.PageReference;
import io.sirix.page.OverflowPage;
import io.sirix.page.interfaces.Page;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.concurrent.Semaphore;

/**
 * HOT trie reader for HOT (Height Optimized Trie) navigation.
 * 
 * <p>
 * This class provides read-only access to HOT indexes with optimistic stamp validation. Every batch
 * of leaf-content reads is confirmed against the allocator's per-slot version before its result
 * escapes. After a failed validation, the reader retains a lifetime guard on each replacement leaf
 * until it advances or closes, ensuring progress under continuous eviction.
 * </p>
 *
 * <p>
 * <b>Key Features:</b>
 * </p>
 * <ul>
 * <li>Optimistic lifetime checks, with guarded recovery only after eviction races a read</li>
 * <li>Zero-copy value access via MemorySegment slices</li>
 * <li>SIMD-optimized child lookup via HOTIndirectPage</li>
 * <li>Bounded traversal arrays allocated on first range descent and reused thereafter</li>
 * </ul>
 * 
 * <p>
 * <b>Usage:</b>
 * </p>
 * 
 * <pre>{@code
 * try (HOTTrieReader reader = new HOTTrieReader(storageEngineReader)) {
 *   MemorySegment value = reader.get(rootRef, key);
 *   if (value != null) {
 *     // Use value...
 *   }
 * }
 * }</pre>
 * 
 * @author Johannes Lichtenberger
 * @see HOTLeafPage
 * @see HOTIndirectPage
 * @see io.sirix.index.hot.AbstractHOTIndexWriter
 */
public final class HOTTrieReader implements AutoCloseable {

  /**
   * Maximum tree height for pre-allocated path traversal arrays.
   *
   * <p>
   * With minimum fanout of 2 (BiNode): max height = log2(2^63) ~ 63. With typical fanout of 16+
   * (SpanNode/MultiNode): height ~ 13. We use 64 as a generous safety margin. Exceeding this limit
   * indicates a bug in split/merge logic or index corruption.
   * </p>
   */
  private static final int MAX_TREE_HEIGHT = 64;

  /**
   * Cursor sibling-prefetch window. Tunable via {@code -Dsirix.hot.prefetch.window=N}. Default 16
   * matches NVMe command-queue sweet spot; too-small starves the I/O scheduler; too-large bloats the
   * virtual-thread carrier pool without further gain once the device is saturated.
   */
  private static final int PREFETCH_WINDOW = Integer.getInteger("sirix.hot.prefetch.window", 16);

  /**
   * Maximum concurrent in-flight prefetch virtual threads across the whole JVM.
   *
   * <p>
   * <b>iter#04 measurement finding (see {@code profiling-output/iter04-prefetcher-analysis.md} and
   * {@code profiling-output/iteration-log.md} iter#04 section):</b> on the cold 100 M brackit-scale
   * bench, any non-zero cap is a net loss versus disabling prefetching entirely. Concrete 5-round
   * alternating A/B medians:
   * </p>
   *
   * <table>
   * <caption>Cold-wall medians by prefetch cap</caption>
   * <tr>
   * <th>cap</th>
   * <th>median wall</th>
   * <th>hydrate median</th>
   * </tr>
   * <tr>
   * <td>0 (disabled)</td>
   * <td>5.10 s</td>
   * <td>1,178 ms</td>
   * </tr>
   * <tr>
   * <td>40 (= {@code 2 × cores})</td>
   * <td>5.59 s</td>
   * <td>1,362 ms</td>
   * </tr>
   * <tr>
   * <td>1024 (unbounded)</td>
   * <td>5.68 s</td>
   * <td>1,395 ms</td>
   * </tr>
   * </table>
   *
   * <p>
   * The lock-profile evidence: with prefetch unbounded, {@code sun.nio.ch.NativeThreadSet}
   * accumulates <b>6× more contention-time</b> (38.2 billion ns vs 6.7 billion ns) because every
   * concurrent {@code FileChannel.read} acquires this lock. Hundreds of prefetch virtual threads
   * hammer it in parallel with the synchronous reader, starving the sync path of NVMe command-queue
   * slots and direct-buffer pool entries.
   * </p>
   *
   * <p>
   * Default: <b>0 (prefetching disabled)</b>. The Semaphore machinery is retained as an opt-in
   * rollback ({@code -Dsirix.hot.prefetch.parallelism=N>0}) in case a different workload (deeper
   * tree, higher-latency storage) makes prefetching net-positive.
   * </p>
   *
   * <p>
   * Tunable via {@code -Dsirix.hot.prefetch.parallelism=N}:
   * </p>
   * <ul>
   * <li>{@code N == 0}: Prefetching disabled entirely (default).</li>
   * <li>{@code N > 0}: Semaphore cap = {@code N}. At most {@code N} concurrent prefetch virtual
   * threads are in flight JVM-wide; additional requests are silently dropped (the synchronous reader
   * loads on demand).</li>
   * </ul>
   *
   * <p>
   * HFT-grade properties: {@code tryAcquire()} is lock-free on the fast path (AQS CAS on the permit
   * counter). No caller ever parks on this Semaphore — {@link #prefetchPage} uses
   * {@code tryAcquire → skip} so a full-to-capacity prefetcher simply drops the hint rather than
   * serializing the descent. With the default of 0 permits, every {@code tryAcquire} returns
   * {@code false} on a single CAS with no allocation.
   * </p>
   */
  private static final int PREFETCH_PARALLELISM_DEFAULT = 0;

  /**
   * Current prefetch-parallelism cap. Volatile because the test hook
   * {@link #setPrefetchParallelismForTest(int)} rebuilds the limiter on another thread and we want
   * readers to see the latest reference.
   */
  private static volatile Semaphore PREFETCH_LIMIT = initialPrefetchLimit();

  private static Semaphore initialPrefetchLimit() {
    final int configured = Integer.getInteger("sirix.hot.prefetch.parallelism", PREFETCH_PARALLELISM_DEFAULT);
    // N == 0 → disable prefetching. Represent by a zero-permit Semaphore so the
    // tryAcquire branch always returns false without allocating or branching on
    // a second flag.
    return new Semaphore(Math.max(0, configured));
  }

  /** Resolve a posting payload through this reader's revision and transaction intent log. */
  public @Nullable OverflowPage readSideOverflowPage(final PageReference reference) {
    return storageEngineReader.readSideOverflowPage(reference);
  }

  public boolean verifyChecksumsOnRead() {
    return storageEngineReader.getResourceSession().getResourceConfig().verifyChecksumsOnRead;
  }

  /** The storage engine reader. */
  private final StorageEngineReader storageEngineReader;

  /**
   * Range walks need a parent stack; detached projection point reads do not. Allocate the bounded
   * buffers only when a walk first records an indirect parent, then reuse them for later walks.
   */
  private static final class TraversalPath {
    private final PageReference[] references = new PageReference[MAX_TREE_HEIGHT];
    private final HOTIndirectPage[] nodes = new HOTIndirectPage[MAX_TREE_HEIGHT];
    private final int[] childIndices = new int[MAX_TREE_HEIGHT];
    /** Binna lower/upper-bound backtracking needs the MSB captured during routed descent. */
    private final short[] mostSignificantBits = new short[MAX_TREE_HEIGHT];
    /** Exclusive sibling-hint watermark, preventing repeated prefetch of a visited window. */
    private final int[] prefetchedUntil = new int[MAX_TREE_HEIGHT];
  }

  private @Nullable TraversalPath traversalPath;

  private TraversalPath traversalPath() {
    if (traversalPath == null) {
      traversalPath = new TraversalPath();
    }
    return traversalPath;
  }

  private int pathDepth = 0;

  // Uncontended reads use stamps without guard churn. A torn read switches the rest of this walk
  // to guarded handoff; retrying the same unpinned protocol cannot guarantee progress against an
  // evictor that repeatedly runs between snapshot and validation. endWalk() (also run by close() and
  // by a range cursor's close) resets this mode before the reader is reused for another walk.
  private HOTLeafPage currentLeaf = null;
  private PageReference currentLeafRef = null;
  private long currentLeafStamp = HOTLeafPage.STAMP_INVALID;
  private boolean guardReads;
  private boolean currentLeafGuarded;

  /**
   * The leaf binding {@link #currentLeafStamp} was issued under, snapshotted immediately before it.
   *
   * <p>
   * A stamp is a per-SLOT sequence number and proves nothing without the slot it belongs to: two
   * slots' counters are unrelated and can hold equal values at once, so validating a stamp against
   * whatever slot the leaf is bound to NOW can return {@code true} by coincidence. Carrying the
   * binding here costs one {@code long} per reader and turns that coincidence into a rejected read.
   * {@link HOTLeafPage#STAMP_INVALID} is odd, so the initial value never validates either.
   * </p>
   */
  private long currentLeafBinding = HOTLeafPage.STAMP_INVALID;

  /**
   * Bound on validate-and-retry rounds for a single positioning decision, shared by every consumer of
   * the optimistic-stamp protocol. A retry re-reads a freshly reloaded copy of the same immutable
   * content. A failed read enables guarded handoff for the rest of the walk, so eviction cannot
   * repeatedly invalidate the replacement leaf during a read batch.
   *
   * <p>
   * ONE declaration on purpose: this budget was previously restated under five different names across
   * five classes (plus a bare literal), so tuning it meant finding all six and missing one left a
   * single scan path on the old value.
   * </p>
   */
  public static final int MAX_STAMP_RETRIES = 64;

  /**
   * Create a new HOTTrieReader.
   *
   * @param storageEngineReader the storage engine reader
   */
  public HOTTrieReader(StorageEngineReader storageEngineReader) {
    this.storageEngineReader = Objects.requireNonNull(storageEngineReader);
    // Child-first-key memoization is sound ONLY on a read-only snapshot: everything below a
    // committed PageReference is immutable (swizzle/evict cycles reload identical content), so
    // a subtree's first key is a constant of the parent page object. A WRITE transaction can
    // re-point a child reference's page without touching the parent node, which no
    // parent-local invalidation can observe — so writer-backed readers never touch the cache.
    //
    // hasTrxIntentLog() rather than `instanceof StorageEngineWriter`, and the distinction is
    // load-bearing here for the same reason AbstractHOTIndexReader states it for the lookup cache:
    // StorageEngineWriter#getStorageEngineReader hands out a PLAIN NodeStorageEngineReader carrying
    // the writer's intent log, which is not a StorageEngineWriter yet resolves uncommitted pages
    // under an already-committed revision number. AbstractHOTIndexReader constructs this class with
    // exactly the reader it was handed, so the two memoizations sit one call apart and must agree
    // on what "read-only snapshot" means — the intent-log test is the property that actually
    // matters, and it is strictly the more conservative of the two.
    this.firstKeyCacheEnabled = !storageEngineReader.hasTrxIntentLog();
    // Span-hint capability, resolved once: a backend advertising a prefetch batch takes the
    // ZERO-THREAD advisory route (one batched WILLNEED/ring submit per sibling window) instead
    // of the virtual-thread read pool — the vthread route stays as the opt-in for backends
    // without the primitive (see the NativeThreadSet lock findings above PREFETCH_LIMIT).
    this.spanPrefetchCapable = storageEngineReader.recordPagePrefetchBatch() > 0;
  }

  /** See the constructor. */
  private final boolean spanPrefetchCapable;

  /** Scratch for the span-hint sibling window (transaction-confined, like this reader). */
  private PageReference @Nullable [] spanScratch;

  private PageReference[] spanScratch() {
    if (spanScratch == null) {
      spanScratch = new PageReference[PREFETCH_WINDOW];
    }
    return spanScratch;
  }

  /** See the constructor — memoized first-key probes are restricted to read-only snapshots. */
  private final boolean firstKeyCacheEnabled;

  /**
   * Find value for exact key match. Returns null if not found - no Optional allocation!
   *
   * <p>
   * The returned slice views UNPINNED slot memory: the found/not-found decision is stamp-validated
   * before this method returns, but a caller that reads the slice afterwards must confirm those reads
   * via {@link #validateCurrentLeaf()} (retrying through {@link #refreshCurrentLeaf()} on failure) —
   * or copy the bytes and validate the copy.
   * </p>
   *
   * @param rootRef the root page reference
   * @param key the search key
   * @return the value as a MemorySegment slice, or null if not found
   */
  public @Nullable MemorySegment get(PageReference rootRef, byte[] key) {
    Objects.requireNonNull(rootRef);
    Objects.requireNonNull(key);

    // Re-navigate through the canonical PEXT route on every lookup. The tree's routing and
    // disjoint-subtree invariants make that route authoritative, and its log_32 height keeps it
    // shallow without introducing mutable reader-side routing state.

    // navigateToLeaf resolves the leaf through loadPage, which snapshots its optimistic stamp
    // as this reader's current leaf. The leaf stays evictable the whole time: findEntry and the
    // slice computation may read torn bytes if the slot is reclaimed mid-read, so the batch is
    // validated once before the result escapes — and retried on a fresh copy if it fails.
    // Content per PageReference is immutable, so a retry re-derives the identical answer.
    for (int attempt = 0; attempt < MAX_STAMP_RETRIES; attempt++) {
      final HOTLeafPage leaf = navigateToLeaf(rootRef, key);
      final MemorySegment value;
      try {
        final int index = leaf.findEntry(key);
        value = index >= 0
            ? leaf.getValueSlice(index)
            : null;
      } catch (RuntimeException e) {
        if (validateCurrentLeaf()) {
          throw e; // stable bytes — genuine corruption, not a torn read
        }
        continue;
      }
      if (!validateCurrentLeaf()) {
        continue;
      }
      return value;
    }
    throw stampRetriesExhausted("get");
  }

  /**
   * Check if a key exists in the trie.
   *
   * @param rootRef the root page reference
   * @param key the search key
   * @return true if key exists
   */
  public boolean containsKey(PageReference rootRef, byte[] key) {
    Objects.requireNonNull(rootRef);
    Objects.requireNonNull(key);

    // Same optimistic discipline as get(): compute on the evictable leaf, validate the stamp
    // before the boolean escapes, retry on a reloaded copy if the bytes were torn.
    for (int attempt = 0; attempt < MAX_STAMP_RETRIES; attempt++) {
      final HOTLeafPage leaf = navigateToLeaf(rootRef, key);
      final boolean found;
      try {
        found = leaf.findEntry(key) >= 0;
      } catch (RuntimeException e) {
        if (validateCurrentLeaf()) {
          throw e;
        }
        continue;
      }
      if (!validateCurrentLeaf()) {
        continue;
      }
      return found;
    }
    throw stampRetriesExhausted("containsKey");
  }

  /**
   * Create a range cursor for iterating over a key range.
   *
   * @param rootRef the root page reference
   * @param fromKey the start key (inclusive), or {@code null} to start at the leftmost leaf — which
   *        is NOT the same as an empty array: {@code null} takes the deterministic
   *        {@code navigateToLeftmostLeaf} descent, an empty array a PEXT-routed
   *        {@link #lowerBound(PageReference, byte[])} on an all-zero partial key
   * @param toKey the end key (inclusive), or {@code null} for an unbounded upper end
   * @return the range cursor
   */
  public HOTRangeCursor range(PageReference rootRef, byte @Nullable [] fromKey, byte @Nullable [] toKey) {
    return new HOTRangeCursor(this, rootRef, fromKey, toKey);
  }

  /**
   * Result of a lower-bound or upper-bound seek. The leaf is positioned via the reader's internal
   * path-stack; subsequent {@link #advanceToNextLeaf()} calls continue iteration in lex order (HOT
   * children are sorted by first-key, so leftmost-first sibling traversal is lex-monotonic). When the
   * seek lands past every key in the trie, {@link #leaf} is {@code null} and the caller should treat
   * the cursor as exhausted.
   */
  public static final class LowerBoundResult {
    /** Leaf containing the seeked entry, or {@code null} if the seek is past end-of-trie. */
    public final @Nullable HOTLeafPage leaf;
    /** Entry index within {@link #leaf} of the seeked entry. {@code -1} when {@code leaf == null}. */
    public final int indexInLeaf;

    private LowerBoundResult(@Nullable HOTLeafPage leaf, int indexInLeaf) {
      this.leaf = leaf;
      this.indexInLeaf = indexInLeaf;
    }

    /** Sentinel for "seek past end of trie". */
    private static final LowerBoundResult EXHAUSTED = new LowerBoundResult(null, -1);

    /**
     * Sentinel for "a stamp validation failed mid-seek" — the leaf whose content fed a positioning
     * decision was reclaimed while being read. Never escapes to callers: the public entry points
     * ({@code lowerBound}/{@code upperBound}) re-run the whole seek on freshly reloaded copies.
     */
    private static final LowerBoundResult RETRY = new LowerBoundResult(null, -2);
  }

  /**
   * Locate the first entry whose key is {@code >= searchKey}, in lex order.
   *
   * <p>
   * Reference: Robert Binna, <i>The Height Optimized Trie</i>, §4.2; reference impl
   * {@code HOTSingleThreaded::lower_or_upper_bound} ({@code HOTSingleThreaded.hpp:347-415}).
   * </p>
   *
   * <p>
   * Algorithm (5 phases, adapted for multi-entry leaves):
   * </p>
   * <ol>
   * <li><b>PEXT-routed descent with stack.</b> Use the existing
   * {@link #navigateToLeaf(PageReference, byte[])} machinery — captures
   * {@code (parentNode, childIdx, mostSignificantBitIndex)} at every level. Lands at a candidate leaf
   * chosen by partial-key match, which may not be the lex-correct leaf when {@code searchKey} doesn't
   * exist.</li>
   * <li><b>Position in the candidate leaf, then mismatch-bit detection.</b> An absent
   * {@code searchKey} whose insertion point lies strictly inside the candidate leaf has its bound at
   * that position. Otherwise it sorts below or above the whole leaf, which the leaf alone cannot
   * place: compute the first absolute bit position where {@code searchKey} differs from the leaf's
   * first key (every entry of the leaf shares the partial-key prefix above the disc bit, hence the
   * mismatch info). A first key that merely extends {@code searchKey}, and a {@code searchKey} that
   * is the first key followed only by zero bytes, are answered directly without requiring such a
   * bit.</li>
   * <li><b>Walk stack up to branching depth.</b> Pop levels while the disc bit lies below the level's
   * most-significant disc bit — bits above the disc bit already matched perfectly, so those levels
   * routed correctly; bits at or above the disc bit determine where {@code searchKey} actually
   * branches.</li>
   * <li><b>Compute affected subtree at branching depth.</b> Find the contiguous run of siblings
   * sharing the matched entry's bit-prefix above the disc bit. HOT children are stored lex-sorted by
   * first-key, so disc-bit-prefix groups are contiguous in child-index order. Walk outward from the
   * matched index using {@link DiscriminativeBitComputer#computeDifferingBit} on first-keys, on the
   * one side that decides the bound.</li>
   * <li><b>Position at next entry.</b> If the searchKey's bit at the disc position is 1 (it sorts
   * above the candidate leaf), lower-bound is one past the affected subtree; if 0 (it sorts below),
   * it is the first index of the affected subtree. Descend leftmost from there. If the next index
   * falls past the branching node's last child, bubble up via {@link #advanceToNextLeaf()}.</li>
   * </ol>
   *
   * @param rootRef root of the HOT subtree
   * @param searchKey the lex search key
   * @return position of the first entry {@code >= searchKey}, or {@link LowerBoundResult#EXHAUSTED}
   *         when no such entry exists
   */
  public LowerBoundResult lowerBound(PageReference rootRef, byte[] searchKey) {
    Objects.requireNonNull(rootRef, "rootRef");
    Objects.requireNonNull(searchKey, "searchKey");
    return retryingBound(rootRef, searchKey, searchKey.length, true);
  }

  /**
   * Locate the first entry whose key is at least {@code searchKey[0..searchKeyLen)}.
   *
   * <p>
   * This overload is the canonical seek for reusable serialization buffers. Tail bytes outside the
   * valid prefix never participate in PEXT routing, leaf insertion-point lookup, mismatch-bit
   * detection, or the final branch decision, so callers do not need to allocate an exactly-sized
   * array before every seek.
   * </p>
   *
   * @param rootRef root of the HOT subtree
   * @param searchKey buffer containing the lexicographic search key
   * @param searchKeyLen number of valid bytes in {@code searchKey}
   * @return position of the first entry {@code >= searchKey[0..searchKeyLen)}, or exhaustion
   */
  public LowerBoundResult lowerBound(final PageReference rootRef, final byte[] searchKey, final int searchKeyLen) {
    Objects.requireNonNull(rootRef, "rootRef");
    Objects.checkFromIndexSize(0, searchKeyLen, Objects.requireNonNull(searchKey, "searchKey").length);
    return retryingBound(rootRef, searchKey, searchKeyLen, true);
  }

  /**
   * Locate the first entry whose key is {@code > searchKey}, in lex order. See
   * {@link #lowerBound(PageReference, byte[])} for algorithm details.
   */
  public LowerBoundResult upperBound(PageReference rootRef, byte[] searchKey) {
    Objects.requireNonNull(rootRef, "rootRef");
    Objects.requireNonNull(searchKey, "searchKey");
    return retryingBound(rootRef, searchKey, searchKey.length, false);
  }

  /**
   * Locate the first entry whose key is greater than {@code searchKey[0..searchKeyLen)} without
   * trimming a reusable serialization buffer.
   *
   * @param rootRef root of the HOT subtree
   * @param searchKey buffer containing the lexicographic search key
   * @param searchKeyLen number of valid bytes in {@code searchKey}
   * @return position of the first entry {@code > searchKey[0..searchKeyLen)}, or exhaustion
   */
  public LowerBoundResult upperBound(final PageReference rootRef, final byte[] searchKey, final int searchKeyLen) {
    Objects.requireNonNull(rootRef, "rootRef");
    Objects.checkFromIndexSize(0, searchKeyLen, Objects.requireNonNull(searchKey, "searchKey").length);
    return retryingBound(rootRef, searchKey, searchKeyLen, false);
  }

  private LowerBoundResult retryingBound(final PageReference rootRef, final byte[] searchKey, final int searchKeyLen,
      final boolean isLowerBound) {
    for (int attempt = 0; attempt < MAX_STAMP_RETRIES; attempt++) {
      final LowerBoundResult result = lowerOrUpperBound(rootRef, searchKey, searchKeyLen, isLowerBound);
      if (result != LowerBoundResult.RETRY) {
        return result;
      }
    }
    throw stampRetriesExhausted(isLowerBound
        ? "lowerBound"
        : "upperBound");
  }

  /**
   * Bounded torn-read recovery: reload the current leaf through its {@link PageReference} so the
   * caller can re-read the SAME position on a fresh copy. Content per reference is immutable, so
   * every index the caller already computed stays valid.
   *
   * @param round how many consecutive torn rounds this is, including the current one
   * @param operation names the caller, for the exhaustion diagnostic
   */
  public void recoverTorn(final int round, final String operation) {
    if (round > MAX_STAMP_RETRIES) {
      throw stampRetriesExhausted(operation);
    }
    if (!refreshCurrentLeaf()) {
      throw new IllegalStateException(operation + ": evicted leaf could not be reloaded through its PageReference");
    }
  }

  /** A seek that could not observe stable leaf bytes in {@link #MAX_STAMP_RETRIES} rounds. */
  public static IllegalStateException stampRetriesExhausted(final String operation) {
    return new IllegalStateException("HOT: " + operation + " failed stamp validation on every one of "
        + MAX_STAMP_RETRIES + " attempts — sustained allocator thrashing");
  }

  /**
   * A non-null HOT root denotes a materialized trie, including the valid empty-root-leaf state.
   * Consequently, a missing page, child, or routing decision below that root is corruption rather
   * than key absence. Keep that distinction explicit so point lookups and ranges never turn a broken
   * structure into a plausible empty result.
   */
  private static IllegalStateException structuralCorruption(final String detail) {
    return new IllegalStateException("HOT structural corruption: " + detail);
  }

  // Sonar S3776: the range-seek hot path kept as one compiled unit (JMH-measured).
  // Splitting it changes what the compiler inlines on every lower/upper-bound seek.
  @SuppressWarnings("java:S3776")
  private LowerBoundResult lowerOrUpperBound(final PageReference rootRef, final byte[] searchKey,
      final int searchKeyLen, final boolean isLowerBound) {
    // Phase 1: PEXT-routed descent with stack tracking.
    final HOTLeafPage candidateLeaf = navigateToLeafUnchecked(rootRef, searchKey, searchKeyLen);

    // Phase 2: try exact match in candidate leaf first (cheap fast path; matches the
    // C++ reference where exact match through PEXT is the common case). findEntry and the
    // entry count are one read batch against the unpinned leaf — validated ONCE below, before
    // any decision derived from them escapes.
    final int exact;
    final int candidateEntryCount;
    try {
      exact = candidateLeaf.findEntry(searchKey, searchKeyLen);
      candidateEntryCount = candidateLeaf.getEntryCount();
    } catch (RuntimeException e) {
      if (validateCurrentLeaf()) {
        throw e; // stable bytes — genuine corruption, not a torn read
      }
      return LowerBoundResult.RETRY;
    }
    if (!validateCurrentLeaf()) {
      return LowerBoundResult.RETRY;
    }
    if (exact >= 0) {
      if (isLowerBound) {
        return new LowerBoundResult(candidateLeaf, exact);
      }
      // upper_bound: step past the exact match.
      return advanceOneFrom(candidateLeaf, exact);
    }

    // Phase 2b: insertion point strictly inside the candidate. Sirix's HOT leaves are multi-entry
    // (up to 512 keys); {@link HOTLeafPage#findEntry} returns {@code -(insertionPoint+1)} for an
    // absent key. A leaf holds a contiguous run of the sorted key set, so when both neighbours of
    // {@code searchKey} are entries of this leaf, {@code candidateLeaf[insertionPoint]} is the
    // bound for lower_bound and, with no entry equal to {@code searchKey}, for upper_bound too.
    // Binna's reference (single-TID leaves) has no such case.
    if (candidateEntryCount == 0) {
      // Shouldn't happen — empty leaves aren't part of a populated trie.
      return LowerBoundResult.EXHAUSTED;
    }
    final int insertionPoint = -(exact + 1);
    if (insertionPoint > 0 && insertionPoint < candidateEntryCount) {
      return new LowerBoundResult(candidateLeaf, insertionPoint);
    }

    // Phase 2c: searchKey sorts below every entry of the candidate (insertionPoint == 0) or above
    // every entry. Neither end is decided by this leaf: PEXT routes on the discriminative bits of
    // the path only, so an absent key that differs from the stored keys in a more significant,
    // non-discriminative bit is routed by its lower bits into the middle of a subtree it sorts
    // entirely below (or above), while earlier (later) leaves hold keys on its other side.
    final boolean belowLeaf = insertionPoint == 0;
    if (pathDepth == 0) {
      // The root is a leaf, hence the only one: the insertion point decides alone.
      return belowLeaf
          ? new LowerBoundResult(candidateLeaf, 0)
          : LowerBoundResult.EXHAUSTED;
    }

    final int discBit;
    try {
      // Allocation-free: the leaf compares its first slot's common-prefix + off-heap suffix in
      // place and honors searchKeyLen, including zero padding beyond the logical end.
      discBit = mismatchBitWithFirstKey(candidateLeaf, searchKey, searchKeyLen, belowLeaf);
    } catch (RuntimeException e) {
      if (validateCurrentLeaf()) {
        throw e;
      }
      return LowerBoundResult.RETRY;
    }
    if (!validateCurrentLeaf()) {
      return LowerBoundResult.RETRY;
    }
    if (discBit == NO_MISMATCH_BIT) {
      // Nothing is stored between searchKey and the candidate's first key, so the bound is that key
      // (searchKey sorts before it) or the entry after this leaf (searchKey sorts after it).
      return belowLeaf
          ? new LowerBoundResult(candidateLeaf, 0)
          : firstEntryOfNextLeaf();
    }

    // Phase 3: walk stack up while discBit is BELOW the level's most-significant disc bit.
    // (Smaller absoluteBitIndex = "more significant" = earlier in key.) The C++ reference
    // condition is `significantBitIdx < mostSignificantBitIndexes[depth]`; we mirror it.
    final TraversalPath path = traversalPath();
    int branchingDepth = pathDepth - 1; // start at parent of the leaf
    while (branchingDepth > 0 && discBit < path.mostSignificantBits[branchingDepth]) {
      branchingDepth--;
    }

    // Phase 4: at the branching depth, find the end of the affected subtree that decides the bound.
    // HOT writers sort children by first-key (lex), so the affected subtree (children that share
    // matched's bit value at {@code discBit} AND all higher-significance disc bits) is a contiguous
    // run in child-index order around the matched child. searchKey has a 0 at discBit exactly when
    // it sorts below the candidate's first key, so belowLeaf carries the reference's searchKeyBit:
    // below → the bound is the FIRST entry of the run, above → the entry AFTER the run. Only that
    // side is resolved: every first-key probe can cost a leftmost descent, and the other side's
    // extent changes nothing.
    final HOTIndirectPage branchingNode = path.nodes[branchingDepth];
    final int matchedIdx = path.childIndices[branchingDepth];
    final int numChildren = branchingNode.getNumChildren();
    final byte[] matchedFirstKey = getFirstKeyOfChild(branchingNode, matchedIdx);
    int nextChildIdx;
    if (belowLeaf) {
      nextChildIdx = matchedIdx;
      while (nextChildIdx > 0
          && inAffectedSubtree(matchedFirstKey, getFirstKeyOfChild(branchingNode, nextChildIdx - 1), discBit)) {
        nextChildIdx--;
      }
    } else {
      nextChildIdx = matchedIdx + 1;
      while (nextChildIdx < numChildren
          && inAffectedSubtree(matchedFirstKey, getFirstKeyOfChild(branchingNode, nextChildIdx), discBit)) {
        nextChildIdx++;
      }
    }

    // Phase 5: position at the lower-bound child. For upper_bound on a non-exact match the answer
    // is the same as lower_bound (the first key strictly greater than searchKey), because no leaf
    // entry equals searchKey.
    if (nextChildIdx >= numChildren) {
      // Past the last child of the branching node — bubble up. That level is exhausted, so pop it
      // and let the advanceToNextLeaf() machinery continue with the next sibling further up.
      pathDepth = branchingDepth;
      return firstEntryOfNextLeaf();
    }

    // Update path so subsequent advanceToNextLeaf() walks correctly: replace the branching
    // child with nextChildIdx, then descend leftmost into it.
    path.childIndices[branchingDepth] = nextChildIdx;
    pathDepth = branchingDepth + 1;
    final PageReference nextRef = branchingNode.getChildReference(nextChildIdx);
    if (nextRef == null) {
      throw structuralCorruption("lower-bound child " + nextChildIdx + " has no reference");
    }
    final HOTLeafPage targetLeaf = descendToLeftmostLeaf(nextRef);
    return new LowerBoundResult(targetLeaf, 0);
  }

  /**
   * {@link #mismatchBitWithFirstKey} result when no bit separates the search key from the first key.
   */
  private static final int NO_MISMATCH_BIT = -1;

  /**
   * The absolute bit at which {@code searchKey} first differs from {@code leaf}'s first key, or
   * {@link #NO_MISMATCH_BIT} when the leaf decides the bound without the walk. Keys are compared as
   * zero-padded bit strings, so a key and the same key followed by {@code 0x00} bytes have no
   * differing bit although they are ordered by length; {@link HOTLeafPage#msdbWith} requires one.
   *
   * <ul>
   * <li>Below the leaf: a first key that merely extends {@code searchKey} is the smallest stored key
   * with that prefix. A smaller one would be separated from it at a bit past {@code searchKey}'s end,
   * where {@code searchKey} reads 0 and would have been routed to the smaller key's side.</li>
   * <li>Above the leaf: {@code searchKey} equal to the first key followed only by zero bytes routes
   * exactly as that key does, and every key between the two is such a zero continuation as well and
   * shares their leaf. The bound is therefore the entry after this leaf.</li>
   * </ul>
   *
   * @param belowLeaf whether {@code searchKey} sorts below every entry of {@code leaf}; otherwise it
   *        sorts above every entry
   */
  private static int mismatchBitWithFirstKey(final HOTLeafPage leaf, final byte[] searchKey, final int searchKeyLen,
      final boolean belowLeaf) {
    if (belowLeaf) {
      if (leaf.compareKeyPrefix(0, searchKey, searchKeyLen) == 0) {
        return NO_MISMATCH_BIT;
      }
    } else {
      final int firstKeyLen = leaf.getKeyLength(0);
      if (leaf.compareKeyWithBound(0, searchKey, Math.min(firstKeyLen, searchKeyLen)) == 0) {
        // searchKey starts with the first key; scan the rest of its valid bytes for a set bit.
        int tail = firstKeyLen;
        while (tail < searchKeyLen && searchKey[tail] == 0) {
          tail++;
        }
        if (tail == searchKeyLen) {
          return NO_MISMATCH_BIT;
        }
      }
    }
    return leaf.msdbWith(0, searchKey, searchKeyLen);
  }

  /**
   * Whether a sibling belongs to the affected subtree of the matched child for the mismatch bit
   * {@code discBit} (Binna §4.2): its first key agrees with the matched child's first key on every
   * bit up to and including {@code discBit}. A sibling that differs at or above {@code discBit} lies
   * on the other side of a BiNode the search key's position is decided at or above.
   */
  private static boolean inAffectedSubtree(final byte[] matchedFirstKey, final byte[] siblingFirstKey,
      final int discBit) {
    final int diff = DiscriminativeBitComputer.computeDifferingBit(matchedFirstKey, siblingFirstKey);
    // diff < 0 ⇒ identical first keys (never on a well-formed trie); treated as in-subtree.
    return diff < 0 || diff > discBit;
  }

  /**
   * Entry 0 of the leaf after the path stack's current position, or exhaustion past the last leaf.
   */
  private LowerBoundResult firstEntryOfNextLeaf() {
    final HOTLeafPage next = advanceToNextLeaf();
    if (next == null) {
      return LowerBoundResult.EXHAUSTED;
    }
    return new LowerBoundResult(next, 0);
  }

  /**
   * Step one entry forward from {@code (leaf, idx)}, advancing across leaves via the path stack when
   * the leaf is exhausted. Used for upper_bound stepping past an exact match.
   */
  private LowerBoundResult advanceOneFrom(HOTLeafPage leaf, int idx) {
    // The entry count is a leaf-content read on an unpinned page; validate before the
    // stay-or-advance decision escapes. leaf is the reader's current leaf on every call path.
    final int count;
    try {
      count = leaf.getEntryCount();
    } catch (RuntimeException e) {
      if (validateCurrentLeaf()) {
        throw e;
      }
      return LowerBoundResult.RETRY;
    }
    if (!validateCurrentLeaf()) {
      return LowerBoundResult.RETRY;
    }
    if (idx + 1 < count) {
      return new LowerBoundResult(leaf, idx + 1);
    }
    final HOTLeafPage next = advanceToNextLeaf();
    if (next == null) {
      return LowerBoundResult.EXHAUSTED;
    }
    return new LowerBoundResult(next, 0);
  }

  /**
   * Resolve the lex-smallest key under {@code parent}'s child {@code childIdx}, descending leftmost
   * when the child is itself an indirect page. Mirrors writer-side first-key resolution but reuses
   * this reader's {@link #loadPage} to swizzle on cold pages.
   *
   * <p>
   * Cost: at most one full leftmost descent of the subtree per call. For typical fanout-32 HOT trees,
   * the lower_bound walk-outward at the branching depth fires this O(run-length) times, with run
   * length bounded by {@code numChildren ≤ 32}.
   * </p>
   */
  private byte[] getFirstKeyOfChild(HOTIndirectPage parent, int childIdx) {
    if (firstKeyCacheEnabled) {
      final byte[] cached = parent.cachedChildFirstKey(childIdx);
      if (cached != null) {
        return cached;
      }
    }
    // The materialized first key is read off an unpinned leaf and — worse — memoized into the
    // parent, where a torn copy would poison every later probe. Validate the stamp BEFORE
    // caching or returning; a failed validation restarts the (cheap, leftmost) descent.
    for (int attempt = 0; attempt < MAX_STAMP_RETRIES; attempt++) {
      PageReference ref = parent.getChildReference(childIdx);
      if (ref == null) {
        throw structuralCorruption("child " + childIdx + " has no reference while resolving its first key");
      }
      int depth = 0;
      while (true) {
        if (depth++ >= MAX_TREE_HEIGHT) {
          throw structuralCorruption("subtree exceeds maximum height while resolving child " + childIdx);
        }
        final Page page = loadPage(ref);
        if (page == null) {
          throw structuralCorruption("child " + childIdx + " references an unresolved page");
        }
        if (page instanceof HOTLeafPage leaf) {
          final int entryCount;
          final byte @Nullable [] firstKey;
          try {
            entryCount = leaf.getEntryCount();
            firstKey = entryCount == 0
                ? null
                : leaf.getFirstKey();
          } catch (RuntimeException e) {
            if (validateCurrentLeaf()) {
              throw e;
            }
            break;
          }
          if (!validateCurrentLeaf()) {
            break;
          }
          if (entryCount == 0 || firstKey == null) {
            throw structuralCorruption("indirect child " + childIdx + " resolves to an empty leaf");
          }
          if (firstKeyCacheEnabled) {
            storageEngineReader.getBufferManager()
                               .getPageCache()
                               .cachedPageGrew(parent.cacheChildFirstKey(childIdx, firstKey));
          }
          return firstKey;
        }
        if (!(page instanceof HOTIndirectPage indirect)) {
          throw structuralCorruption("child " + childIdx + " resolves to " + page.getClass().getName());
        }
        if (indirect.getNumChildren() == 0) {
          throw structuralCorruption("child " + childIdx + " resolves through an empty indirect page");
        }
        ref = indirect.getChildReference(0);
        if (ref == null) {
          throw structuralCorruption("leftmost descendant of child " + childIdx + " has no reference");
        }
      }
    }
    throw stampRetriesExhausted("getFirstKeyOfChild");
  }

  /**
   * Navigate through HOT trie to reach the leaf containing the key. Uses pre-allocated path arrays -
   * ZERO allocations!
   * 
   * <p>
   * <b>Prefetching Strategy (Reference: thesis section 4.3.4):</b>
   * </p>
   * <p>
   * For optimal performance on modern CPUs with deep memory hierarchies:
   * </p>
   * <ul>
   * <li>Prefetch child's first cache line before navigating (hide memory latency)</li>
   * <li>HOT's compound nodes reduce tree height → fewer prefetch opportunities needed</li>
   * <li>Java's MemorySegment.prefetch() can be used with off-heap pages (JDK 21+)</li>
   * </ul>
   *
   * @param rootRef the root reference
   * @param key the search key
   * @return the PEXT-routed leaf page; an empty trie is represented by an empty root leaf
   * @throws IllegalStateException if the materialized trie contains an unresolved or invalid route
   */
  public HOTLeafPage navigateToLeaf(PageReference rootRef, byte[] key) {
    Objects.requireNonNull(rootRef, "rootRef");
    Objects.requireNonNull(key, "key");
    return navigateToLeafUnchecked(rootRef, key, key.length);
  }

  /**
   * Read one opaque projection slot. Committed fragment chains can be searched without materializing
   * unrelated slots; already materialized leaves retain the usual optimistic path. A partial lookup
   * never installs a leaf swizzle or positions a range cursor.
   */
  public @Nullable HOTLeafEntry readProjectionEntry(final PageReference rootRef, final byte[] key,
      final long sideReferenceKey) {
    return readProjectionEntry(rootRef, key, sideReferenceKey, HOTReadIntent.POINT);
  }

  /** A scan bypasses requested-slot reads and always resolves through the complete loader. */
  public @Nullable HOTLeafEntry readProjectionEntry(final PageReference rootRef, final byte[] key,
      final long sideReferenceKey, final HOTReadIntent intent) {
    return readProjectionEntry(rootRef, key, sideReferenceKey, intent, null);
  }

  /**
   * Resolve a projection slot with a content-only side-reference policy. Materialized inline values
   * can avoid entering the overflow map; fragment and mini-page reads keep their complete provenance
   * internally. A null predicate preserves the opaque-entry API's reference-copying behavior.
   */
  public @Nullable HOTLeafEntry readProjectionEntry(final PageReference rootRef, final byte[] key,
      final long sideReferenceKey, final HOTReadIntent intent, final @Nullable Predicate<byte[]> sideReferenceNeeded) {
    return readProjectionEntry(rootRef, key, sideReferenceKey, intent, sideReferenceNeeded, null);
  }

  /** Metadata shares the owning seek's admission budget without changing side-reference policy. */
  public @Nullable HOTLeafEntry readProjectionEntry(final PageReference rootRef, final byte[] key,
      final long sideReferenceKey, final HOTReadIntent intent, final @Nullable Predicate<byte[]> sideReferenceNeeded,
      final @Nullable ReadScope scope) {
    Objects.requireNonNull(rootRef);
    Objects.requireNonNull(key);
    Objects.requireNonNull(intent);
    pathDepth = 0;
    attempts: for (int attempt = 0; attempt <= MAX_STAMP_RETRIES; attempt++) {
      PageReference reference = rootRef;
      for (int depth = 0; depth < MAX_TREE_HEIGHT; depth++) {
        final Page swizzled = reference.getPage();
        if (intent != HOTReadIntent.SCAN && firstKeyCacheEnabled && !(swizzled instanceof HOTIndirectPage)
            && (!(swizzled instanceof HOTLeafPage) || swizzled.isClosed())) {
          clearCurrentLeaf();
          final HOTLeafEntry entry = scope == null
              ? storageEngineReader.readHOTProjectionEntry(reference, key, sideReferenceKey, intent)
              : storageEngineReader.readHOTProjectionEntry(reference, key, sideReferenceKey, intent, scope);
          if (entry != HOTLeafEntry.BELOW_INDIRECT_PAGE) {
            return entry != null && entry.sideReference() != null && sideReferenceNeeded != null
                && !sideReferenceNeeded.test(entry.value())
                    ? new HOTLeafEntry(entry.value(), null)
                    : entry;
          }
          // A split may leave the old leaf's fragment list on an indirect reference. The page it names,
          // not the stale list, determines the route; keep the same bounded descent. The page is loaded
          // again if the page cache has released it meanwhile.
        }
        final Page page = loadPage(reference);
        if (page instanceof HOTLeafPage leaf) {
          final HOTLeafEntry result;
          try {
            result = HOTLeafEntry.copyOf(leaf, key, sideReferenceKey, sideReferenceNeeded);
          } catch (final RuntimeException failure) {
            if (validateCurrentLeaf()) {
              throw failure;
            }
            continue attempts;
          }
          if (validateCurrentLeaf()) {
            return result;
          }
          continue attempts;
        }
        if (!(page instanceof HOTIndirectPage node)) {
          throw structuralCorruption("projection point route references an unresolved or invalid page");
        }
        final int child = node.findChildIndex(key, key.length);
        if (child < 0 || (reference = node.getChildReference(child)) == null) {
          throw structuralCorruption("projection point route has no PEXT child");
        }
      }
      throw structuralCorruption("projection point route exceeds maximum tree height");
    }
    throw stampRetriesExhausted("readProjectionEntry");
  }

  private HOTLeafPage navigateToLeafUnchecked(final PageReference rootRef, final byte[] key, final int keyLen) {
    pathDepth = 0;
    PageReference currentRef = rootRef;

    while (true) {
      Page page = loadPage(currentRef);
      if (page == null) {
        throw structuralCorruption("PEXT route references an unresolved page");
      }

      if (page instanceof HOTLeafPage leaf) {
        return leaf;
      }

      if (!(page instanceof HOTIndirectPage hotNode)) {
        throw structuralCorruption("PEXT route reached " + page.getClass().getName());
      }

      // Find child reference using HOT node type-specific logic (uses PEXT/Long.compress)
      final int childIndex = hotNode.findChildIndex(key, keyLen);
      if (childIndex < 0) {
        throw structuralCorruption("indirect page produced no PEXT child");
      }

      final PageReference childRef = hotNode.getChildReference(childIndex);
      if (childRef == null) {
        throw structuralCorruption("PEXT child " + childIndex + " has no reference");
      }

      // Async SSD prefetch: fire-and-forget load of the next sibling's page on a virtual thread.
      // Overlaps SSD I/O with the CPU work of descending into the current subtree. Only on the
      // opt-in thread route: a point descent has no evidence that the sibling is needed next (the
      // range cursor's window carries the sequential case, and a multi-key batch carries its own),
      // so on an advisory backend this would be one speculative advice syscall per level of every
      // lookup — on the hot path, for a page that is usually never read.
      if (!spanPrefetchCapable) {
        final int nextSibling = childIndex + 1;
        if (nextSibling < hotNode.getNumChildren()) {
          final PageReference siblingRef = hotNode.getChildReference(nextSibling);
          if (siblingRef != null && siblingRef.getPage() == null && siblingRef.getKey() >= 0) {
            prefetchPage(siblingRef);
          }
        }
      }

      // Record path for parent-based range traversal. Capture the per-level MSB so a
      // subsequent {@link #lowerOrUpperBound} call can walk back up to the branching depth
      // (Binna §4.2). Cheap: a single short read from the indirect page.
      traversalPath().mostSignificantBits[pathDepth] = hotNode.getMostSignificantBitIndex();
      pushPath(currentRef, hotNode, childIndex);

      currentRef = childRef;
    }
  }

  /**
   * Navigate to the leftmost leaf in the subtree. Used for range scan initialization.
   *
   * @param rootRef the root reference
   * @return the leftmost leaf; an empty trie is represented by an empty root leaf
   * @throws IllegalStateException if the materialized trie contains an unresolved or invalid child
   */
  public HOTLeafPage navigateToLeftmostLeaf(PageReference rootRef) {
    Objects.requireNonNull(rootRef);
    pathDepth = 0;
    PageReference currentRef = rootRef;

    while (true) {
      Page page = loadPage(currentRef);
      if (page == null) {
        throw structuralCorruption("leftmost route references an unresolved page");
      }

      if (page instanceof HOTLeafPage leaf) {
        return leaf;
      }

      if (!(page instanceof HOTIndirectPage hotNode)) {
        throw structuralCorruption("leftmost route reached " + page.getClass().getName());
      }

      // Take the first (leftmost) child
      if (hotNode.getNumChildren() == 0) {
        throw structuralCorruption("leftmost route reached an empty indirect page");
      }
      final int childIndex = 0;
      final PageReference childRef = hotNode.getChildReference(childIndex);
      if (childRef == null) {
        throw structuralCorruption("leftmost child has no reference");
      }

      // Async SSD prefetch: fire-and-forget load of second child on a virtual thread.
      if (hotNode.getNumChildren() > 1) {
        final PageReference siblingRef = hotNode.getChildReference(1);
        if (siblingRef != null && siblingRef.getPage() == null && siblingRef.getKey() >= 0) {
          prefetchPage(siblingRef);
        }
      }

      pushPath(currentRef, hotNode, childIndex);
      currentRef = childRef;
    }
  }

  /**
   * Advance to the next leaf in sorted order using parent-based traversal. This is the COW-compatible
   * alternative to sibling pointers.
   *
   * @return the next leaf, or null if no more leaves
   */
  public @Nullable HOTLeafPage advanceToNextLeaf() {
    // Pop back up the tree until we find an unvisited sibling
    final TraversalPath path = traversalPath();
    while (pathDepth > 0) {
      final int parentIdx = pathDepth - 1;
      final HOTIndirectPage parent = path.nodes[parentIdx];
      final int numChildren = parent.getNumChildren();

      for (int nextChildIdx = path.childIndices[parentIdx] + 1; nextChildIdx < numChildren; nextChildIdx++) {
        path.childIndices[parentIdx] = nextChildIdx;

        final PageReference nextChildRef = parent.getChildReference(nextChildIdx);
        if (nextChildRef == null) {
          throw structuralCorruption("range successor child " + nextChildIdx + " has no reference");
        }
        // Prefetch-batch: issue PREFETCH_WINDOW in-flight reads for the upcoming
        // siblings. Deepens NVMe/io_uring queue depth — on FFM-io_uring storage
        // these coalesce into a single submit; on FILE_CHANNEL the advisory route
        // hands the window to the kernel as one readahead batch (or, opted in, each
        // fires on a separate virtual thread). The per-level watermark makes this
        // one batch per window of leaves, not one per leaf.
        prefetchSiblingWindow(parent, nextChildIdx + 1, numChildren, parentIdx);

        return descendToLeftmostLeaf(nextChildRef);
      }

      // No more siblings at this level, pop up
      pathDepth--;
    }

    // Exhausted the tree
    return null;
  }

  /**
   * Descend to the leftmost leaf from a given reference. Prefetches the next sibling at each level
   * for range scan readahead.
   */
  private HOTLeafPage descendToLeftmostLeaf(PageReference ref) {
    final Page page = loadPage(ref);
    if (page == null) {
      throw structuralCorruption("leftmost descendant references an unresolved page");
    }

    if (page instanceof HOTLeafPage leaf) {
      return leaf;
    }

    if (!(page instanceof HOTIndirectPage hotNode)) {
      throw structuralCorruption("leftmost descendant reached " + page.getClass().getName());
    }

    // Prefetch-batch at descent: schedule PREFETCH_WINDOW in-flight reads for
    // the current inner node's first N children. Saturates queue depth on the
    // way down — the cursor will visit all of them in order anyway.
    final int numChildren = hotNode.getNumChildren();
    if (numChildren == 0) {
      throw structuralCorruption("leftmost descent reached an empty indirect page");
    }
    final PageReference childRef = hotNode.getChildReference(0);
    if (childRef == null) {
      throw structuralCorruption("leftmost descendant has no child reference");
    }
    // Push first: the hint watermark lives on the path slot this node now occupies.
    pushPath(ref, hotNode, 0);
    prefetchSiblingWindow(hotNode, 1, numChildren, pathDepth - 1);
    return descendToLeftmostLeaf(childRef);
  }

  /**
   * Prefetch up to {@link #PREFETCH_WINDOW} consecutive child references of {@code parent} starting
   * at index {@code startIdx} (inclusive) up to {@code numChildren} (exclusive). Each eligible
   * reference (not already swizzled, with a valid disk key) fires a fire-and-forget async load.
   *
   * <p>
   * Why a window rather than a single sibling: the kernel I/O scheduler and NVMe command queue
   * benefit from queue depths in the 8-32 range. A single one-ahead prefetch leaves the device idle
   * between reads on cold cache. A window of {@value #PREFETCH_WINDOW} matches typical NVMe QD sweet
   * spots and, on FFM-io_uring storage, the individual reads can be batched into a single
   * {@code io_uring_enter} submit on the underlying reader.
   */
  private void prefetchSiblingWindow(final HOTIndirectPage parent, final int startIdx, final int numChildren,
      final int depth) {
    // Hint each sibling once per visit of its parent: start past the watermark, and advance it.
    final TraversalPath path = traversalPath();
    final int from = Math.max(startIdx, path.prefetchedUntil[depth]);
    final int end = Math.min(startIdx + PREFETCH_WINDOW, numChildren);
    if (from >= end) {
      return;
    }
    path.prefetchedUntil[depth] = end;
    if (spanPrefetchCapable) {
      // One batched span hint for the whole window: zero threads, zero locks, and the
      // backend coalesces (WILLNEED readahead on mmap; one ring submit on io_uring).
      int n = 0;
      for (int i = from; i < end; i++) {
        final PageReference ref = parent.getChildReference(i);
        if (ref != null && ref.getPage() == null && ref.getKey() >= 0) {
          spanScratch()[n++] = ref;
        }
      }
      if (n > 0) {
        storageEngineReader.prefetchPageSpans(spanScratch(), n);
      }
      return;
    }
    for (int i = from; i < end; i++) {
      final PageReference ref = parent.getChildReference(i);
      if (ref != null && ref.getPage() == null && ref.getKey() >= 0) {
        prefetchPage(ref);
      }
    }
  }

  /**
   * References per advisory hint batch of {@link #prefetchLeafPaths}; the projection walk's frontier
   * size.
   */
  private static final int LEAF_PATH_HINT_BATCH = 128;

  /**
   * Level-synchronous warm-up for a batch of point lookups: all keys descend together, and at each
   * level every not-yet-resident child page of the whole batch is hinted in one advisory batch BEFORE
   * any of them is loaded, so a level's device round trips overlap instead of following each other
   * key by key (a lookup at a time turns depth × k dependent reads into depth batches).
   *
   * <p>
   * Pages are loaded through the ordinary {@link #loadPage} route — swizzled onto their references,
   * stamp-checked like any descent — so the per-key navigation that follows finds every page of its
   * path resident and re-derives the identical answer; the total decode work is the same, only its
   * I/O is overlapped. A no-op on a backend without the advisory primitive (nothing is even walked),
   * and it never reports a malformed route: the key's own descent does that, exactly as today.
   *
   * @param rootRef the trie root
   * @param keys {@code count} serialized keys, key {@code i} at
   *        {@code [i * keyLen, (i + 1) * keyLen)}
   * @param keyLen the serialized key length
   * @param count the number of keys
   */
  public void prefetchLeafPaths(final PageReference rootRef, final byte[] keys, final int keyLen, final int count) {
    Objects.requireNonNull(rootRef, "rootRef");
    Objects.requireNonNull(keys, "keys");
    if (keyLen <= 0 || count < 0 || (long) count * keyLen > keys.length) {
      throw new IllegalArgumentException("invalid key batch: " + count + " keys of " + keyLen + " bytes");
    }
    if (!spanPrefetchCapable || count < 2) {
      return;
    }
    final PageReference[] frontier = new PageReference[count];
    Arrays.fill(frontier, rootRef);
    final PageReference[] hints = new PageReference[Math.min(count, LEAF_PATH_HINT_BATCH)];
    final byte[] key = new byte[keyLen];
    int active = count;
    try {
      for (int depth = 0; depth < MAX_TREE_HEIGHT && active > 0; depth++) {
        // Hint this level's frontier — every reference not yet swizzled, once (consecutive keys
        // share nodes, so adjacent duplicates are the common case).
        int hinted = 0;
        PageReference last = null;
        for (int i = 0; i < count; i++) {
          final PageReference ref = frontier[i];
          if (ref == null || ref == last || ref.getPage() != null || ref.getKey() < 0) {
            continue;
          }
          last = ref;
          hints[hinted++] = ref;
          if (hinted == hints.length) {
            storageEngineReader.prefetchPageSpans(hints, hinted);
            hinted = 0;
          }
        }
        if (hinted > 0) {
          storageEngineReader.prefetchPageSpans(hints, hinted);
        }
        // Load the level (page-cache hits after the hints) and step every key one level down.
        active = 0;
        for (int i = 0; i < count; i++) {
          final PageReference ref = frontier[i];
          if (ref == null) {
            continue;
          }
          final Page page = loadPage(ref);
          if (!(page instanceof HOTIndirectPage hotNode)) {
            frontier[i] = null; // a leaf (resident now), or a route the key's own descent will report
            continue;
          }
          System.arraycopy(keys, i * keyLen, key, 0, keyLen);
          final int childIndex = hotNode.findChildIndex(key, keyLen);
          final PageReference childRef = childIndex < 0
              ? null
              : hotNode.getChildReference(childIndex);
          frontier[i] = childRef;
          if (childRef != null) {
            active++;
          }
        }
      }
    } catch (final RuntimeException advisoryFailure) {
      // Advisory only: whatever failed here fails identically, with its own diagnostics, on the
      // key's own descent — which is where a corrupt route has always been reported.
    }
  }

  /**
   * Record one parent; buffers are allocated once on the first range descent and then reused.
   */
  private void pushPath(PageReference ref, HOTIndirectPage node, int childIdx) {
    if (pathDepth >= MAX_TREE_HEIGHT) {
      throw new IllegalStateException("HOT tree exceeds maximum height: " + MAX_TREE_HEIGHT);
    }
    final TraversalPath path = traversalPath();
    path.references[pathDepth] = ref;
    path.nodes[pathDepth] = node;
    path.childIndices[pathDepth] = childIdx;
    path.prefetchedUntil[pathDepth] = 0;
    pathDepth++;
  }

  /**
   * Clear traversal path (allows GC but no allocation).
   */
  void clearPath() {
    final TraversalPath path = traversalPath;
    if (path != null) {
      for (int i = 0; i < pathDepth; i++) {
        path.references[i] = null;
        path.nodes[i] = null;
      }
    }
    pathDepth = 0;
  }

  /**
   * Get the current traversal path depth.
   */
  public int getPathDepth() {
    return pathDepth;
  }

  /** Diagnostic accessor: indirect node at the given path depth. */
  public @Nullable HOTIndirectPage pathNodeAt(int depth) {
    Objects.checkIndex(depth, MAX_TREE_HEIGHT);
    return traversalPath == null
        ? null
        : traversalPath.nodes[depth];
  }

  /** Diagnostic accessor: child index taken at the given path depth. */
  public int pathChildAt(int depth) {
    Objects.checkIndex(depth, MAX_TREE_HEIGHT);
    return traversalPath == null
        ? 0
        : traversalPath.childIndices[depth];
  }

  /** Diagnostic: clear the traversal path. Public wrapper around clearPath(). */
  public void clearPathPublic() {
    clearPath();
  }

  /**
   * Load a page from storage. Checks the page reference's in-memory page first (swizzle check), then
   * falls back to storage. After loading from storage, the page is swizzled onto the reference so
   * subsequent accesses avoid SSD I/O entirely.
   *
   * <p>
   * <b>SSD optimization:</b> Swizzling loaded pages onto their PageReference eliminates redundant I/O
   * for repeated traversals through the same internal nodes. Since HOT trees have low height
   * (typically 3-5 levels with compound nodes), keeping all internal nodes swizzled is
   * memory-efficient and avoids the dominant cost of random SSD reads.
   * </p>
   */
  private @Nullable Page loadPage(PageReference ref) {
    if (guardReads) {
      return loadGuardedPage(ref);
    }
    // Resolving a HOT leaf and snapshotting its optimistic stamp are fused here so no caller can
    // observe a leaf without a stamp to validate against: a concurrent eviction would otherwise
    // let a reader mistake an evicted page for a missing key. On a lost race the leaf is simply
    // reloaded — eviction is transient, not absence.
    // A swizzled page that is already closed means a concurrent eviction reclaimed its
    // off-heap slot; drop it and reload a fresh copy rather than hand back dead memory.
    Page page = ref.getPage();
    if (page == null || page.isClosed()) {
      // CRITICAL: check BOTH storage key AND log key before giving up. A page in the
      // transaction log has key == NULL_ID_LONG but a valid logKey.
      if (ref.getKey() < 0 && ref.getLogKey() < 0) {
        return null; // not in storage and not in the transaction log
      }
      // The storage engine handles versioning/fragment combining and the log lookup.
      page = storageEngineReader.loadHOTPage(ref);
      if (page == null) {
        return null;
      }
      swizzle(ref, page);
    }

    if (!(page instanceof HOTLeafPage leaf)) {
      return page; // an indirect page — eviction only de-swizzles it, never closes it
    }
    // NO PIN. Snapshot the leaf's optimistic stamp instead: an odd stamp means the leaf is
    // closed or its slot is mid-teardown — drop the swizzle and reload a fresh copy. Every
    // read of this leaf's content must later pass validateCurrentLeaf() before its result is
    // trusted; the leaf stays evictable the entire time.
    //
    // The binding comes FIRST and travels with the stamp: a stamp is a per-slot sequence, so a
    // rebind between the two reads must be detectable, and an ODD binding means a rebind is in
    // flight right now — nothing read under it could be proved, so reload instead of reading.
    final long binding = leaf.readStampBinding();
    final long stamp = leaf.readStamp();
    if ((binding & 1L) != 0L || (stamp & 1L) != 0L) {
      ref.clearPageIfSame(leaf);
      guardReads = true;
      return loadGuardedPage(ref);
    }
    // Second-chance signal for the ClockSweeper: a leaf under active read survives one
    // eviction cycle. Purely advisory — correctness never depends on it. Guarded because
    // markAccessed is a volatile store and a seek re-resolves the same leaf many times (every
    // first-key probe descends to one), so the unguarded form paid a store fence per probe on a
    // flag that is already set after the first.
    if (!leaf.isHot()) {
      leaf.markAccessed();
    }
    currentLeaf = leaf;
    currentLeafRef = ref;
    currentLeafBinding = binding;
    currentLeafStamp = stamp;
    return leaf;
  }

  /**
   * Point the reference at the page just loaded so future descents skip I/O. This publishes an object
   * reference, not a lifetime guard; stamp validation still protects against eviction.
   *
   * <p>
   * An indirect page of a read-only transaction is shared, and the storage engine reader has pointed
   * the reference at it. The page cache may have evicted and released it since, and would not learn
   * that the reference points at it again.
   * </p>
   */
  // spec: MEM-303
  private void swizzle(final PageReference ref, final Page page) {
    if (page instanceof HOTLeafPage || storageEngineReader.hasTrxIntentLog()) {
      ref.setPage(page);
    }
  }

  /** Keep the loader's guard through the caller's complete read batch, including cache handoff. */
  private @Nullable Page loadGuardedPage(final PageReference ref) {
    clearCurrentLeaf();
    final Page page = storageEngineReader.loadHOTPageAndGuard(ref);
    if (!(page instanceof HOTLeafPage leaf)) {
      return page;
    }
    boolean adopted = false;
    try {
      final long binding = leaf.readStampBinding();
      final long stamp = leaf.readStamp();
      if ((binding & 1L) != 0L || (stamp & 1L) != 0L) {
        throw new IllegalStateException("Guarded HOT leaf has an invalid lifetime stamp");
      }
      currentLeaf = leaf;
      currentLeafRef = ref;
      currentLeafBinding = binding;
      currentLeafStamp = stamp;
      currentLeafGuarded = true;
      adopted = true;
      return leaf;
    } finally {
      if (!adopted) {
        leaf.releaseGuard();
      }
    }
  }

  /**
   * Resolve {@code ref} to its page — the public form of the descent's page load, for consumers that
   * enumerate a subtree's references themselves instead of walking it with a cursor.
   *
   * <p>
   * A resolved {@link HOTLeafPage} becomes this reader's current leaf with its optimistic stamp
   * snapshotted, so the caller reads its content under the same discipline the cursor uses:
   * {@link #validateCurrentLeaf()} before any result escapes, {@link #recoverTorn} to re-read on a
   * freshly reloaded copy. An indirect page carries no stamp — it is never closed by eviction, only
   * de-swizzled.
   *
   * @return the page, or {@code null} when the reference resolves to nothing
   */
  public @Nullable Page resolvePage(final PageReference ref) {
    Objects.requireNonNull(ref);
    return loadPage(ref);
  }

  /**
   * Whether every read of {@link #currentLeaf}'s content since {@link #loadPage} resolved it saw
   * stable bytes. One call covers the whole batch of reads since the snapshot.
   */
  public boolean validateCurrentLeaf() {
    final HOTLeafPage leaf = currentLeaf;
    if (leaf == null || leaf.validateStamp(currentLeafBinding, currentLeafStamp)) {
      return true;
    }
    guardReads = true;
    return false;
  }

  /** The most-recently-resolved leaf, or {@code null}. Reads of it require stamp validation. */
  public @Nullable HOTLeafPage currentLeafPage() {
    return currentLeaf;
  }

  /**
   * Re-resolve {@link #currentLeaf} through its {@link PageReference} after a failed validation.
   * Content per reference is immutable, so every entry index computed against the stale copy remains
   * valid against the fresh one — callers keep their position and redo only the reads.
   *
   * @return {@code true} when the leaf was re-resolved (fields updated), {@code false} when it is no
   *         longer resolvable
   */
  public boolean refreshCurrentLeaf() {
    final PageReference ref = currentLeafRef;
    if (ref == null) {
      return false;
    }
    final Page swizzled = ref.getPage();
    if (swizzled != null && swizzled.isClosed()) {
      ref.setPage(null);
    }
    return loadPage(ref) instanceof HOTLeafPage;
  }

  /**
   * Asynchronously prefetch a page into swizzled state.
   *
   * <p>
   * <b>SSD optimization:</b> Fires the I/O on a virtual thread so the calling traversal can continue
   * descending without blocking on sibling I/O. When the virtual thread completes, the result is
   * swizzled onto the PageReference (volatile field). If the traversal later reaches this reference,
   * {@link #loadPage} finds it already swizzled and avoids a redundant read.
   * </p>
   *
   * <p>
   * Race safety: if {@code loadPage} is called before the async task finishes, it will not find a
   * swizzled page and will load synchronously. The duplicate load is benign — both paths produce the
   * same immutable page and {@code setPage} on the volatile field is idempotent.
   * </p>
   *
   * <p>
   * <b>Concurrency cap:</b> Gated by {@link #PREFETCH_LIMIT}. When the Semaphore is drained
   * (prefetcher already saturating the kernel I/O queue), the call returns immediately without
   * starting a virtual thread — the hint is dropped and the synchronous {@link #loadPage} path will
   * load on demand. See {@code iter04-prefetcher-analysis.md} for the formal-verification argument
   * that skipping prefetch never affects correctness of the returned {@code MemorySegment} values.
   * </p>
   */
  private void prefetchPage(PageReference ref) {
    if (spanPrefetchCapable) {
      // Zero-thread advisory route: a single-ref span hint (madvise/ring submit) replaces the
      // virtual-thread read — same skip-safe contract, no permits, no thread churn.
      spanScratch()[0] = ref;
      storageEngineReader.prefetchPageSpans(spanScratch(), 1);
      return;
    }
    final Semaphore limit = PREFETCH_LIMIT;
    if (!limit.tryAcquire()) {
      // Either (a) prefetching disabled (N=0 permits) or (b) cap reached.
      // Skip-on-contention is safe: the synchronous reader will load the page
      // on demand when it reaches this ref.
      return;
    }
    // IMPORTANT: release path is try/finally inside the virtual thread body so
    // any Throwable from loadHOTPage/setPage does not leak a permit.
    Thread.startVirtualThread(() -> {
      try {
        final Page loaded = storageEngineReader.loadHOTPage(ref);
        if (loaded != null) {
          swizzle(ref, loaded);
        }
      } catch (Throwable t) {
        // Prefetch is a hint — swallow failures. The synchronous read path
        // will re-attempt the load and propagate the error to the caller if
        // it's a real IO error (not a benign race with concurrent eviction).
      } finally {
        limit.release();
      }
    });
  }

  /**
   * Test-only hook: rebuild the static {@link #PREFETCH_LIMIT} with a new permit cap. Needed because
   * the default cap is computed at class-load time. Declared {@code public} only so cross-package
   * tests ({@code io.sirix.index.projection.ProjectionIndexHOTStorageTest}) can sweep permit values
   * without reflection.
   *
   * <p>
   * <b>Do not call from production code.</b> Use the JVM property
   * {@code -Dsirix.hot.prefetch.parallelism=N} instead.
   * </p>
   *
   * <p>
   * Caller must ensure no prefetch virtual threads are outstanding against the previous
   * {@code PREFETCH_LIMIT} (otherwise the release on the old Semaphore is harmless — the old instance
   * is GC'd once all tasks complete).
   * </p>
   */
  public static void setPrefetchParallelismForTest(int permits) {
    if (permits < 0) {
      throw new IllegalArgumentException("permits must be >= 0");
    }
    PREFETCH_LIMIT = new Semaphore(permits);
  }

  /**
   * Test-only accessor for the current Semaphore's available-permit count. Declared {@code public}
   * for the same reason as {@link #setPrefetchParallelismForTest(int)}. <b>Do not call from
   * production code.</b>
   */
  public static int getPrefetchAvailablePermitsForTest() {
    return PREFETCH_LIMIT.availablePermits();
  }

  /**
   * Release the currently guarded leaf page.
   */
  private void clearCurrentLeaf() {
    final HOTLeafPage guarded = currentLeafGuarded
        ? currentLeaf
        : null;
    currentLeaf = null;
    currentLeafRef = null;
    currentLeafBinding = HOTLeafPage.STAMP_INVALID;
    currentLeafStamp = HOTLeafPage.STAMP_INVALID;
    currentLeafGuarded = false;
    if (guarded != null) {
      guarded.releaseGuard();
    }
  }

  /**
   * Get the storage engine reader.
   */
  StorageEngineReader getStorageEngineReader() {
    return storageEngineReader;
  }

  /**
   * Finish the current walk: release the current leaf's lifetime guard if one is held, return to
   * optimistic unguarded reads, and clear the traversal path. Idempotent and allocation-free; the
   * reader stays reusable for the next walk.
   *
   * <p>
   * Callers must not read the previously resolved leaf, or any slice of it, after this returns: the
   * leaf may be evicted at any point afterwards, and {@link #validateCurrentLeaf()} no longer covers
   * it.
   * </p>
   */
  public void endWalk() {
    try {
      clearCurrentLeaf();
    } finally {
      guardReads = false;
      clearPath();
    }
  }

  @Override
  public void close() {
    endWalk();
  }
}
