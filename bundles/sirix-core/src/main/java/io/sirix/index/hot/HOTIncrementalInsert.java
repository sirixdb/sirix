/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.index.IndexType;
import io.sirix.index.hot.AbstractHOTIndexWriter.LeafLimit;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Faithful port of Binna's incremental HOT insert (descent, split, integrate, cascade), adapted for
 * SirixDB's persistent page structure and multi-value leaf pages. See
 * {@code docs/HOT_INCREMENTAL_PORT_PLAN.md} for the design and {@code
 * docs/HOT_INCREMENTAL_SPLIT_VERIFICATION.md} for the correctness proofs.
 *
 * <p>
 * This class provides the {@link BiNode} type, the leaf-page and indirect-node split primitives
 * ({@link #splitLeafPage}, {@link #splitIndirect}, {@link #addEntry}), the descent analysis
 * ({@link #analyzeDescent}), and the spine integration with the capacity cascade
 * ({@link #integrate}). The orchestration that drives them on the live insert path is
 * {@code AbstractHOTIndexWriter.doIndex}.
 *
 * @author Johannes Lichtenberger
 */
public final class HOTIncrementalInsert {

  /**
   * Diagnostic: leaf splits that carried a segment-reference side map onto their halves. The shape is
   * reached by overflowing leaves carrying projection segments or referenced posting chunks, so a
   * test that means to exercise {@link #routeSegmentRefs} must assert this counter moved.
   */
  public static final AtomicLong SPLIT_SEGMENT_REF_CARRIES = new AtomicLong();

  /** Diagnostic: individual segment references re-homed by {@link #routeSegmentRefs}. */
  public static final AtomicLong SPLIT_SEGMENT_REFS_ROUTED = new AtomicLong();

  /**
   * Diagnostic: prefix shrinks {@link HOTLeafPage} refused because the rebuilt residents plus the
   * pending entry do not fit its buffers. Counts that capacity refusal alone — not a shrink refused
   * for the entry limit or an unrepresentable suffix, and not an insert that ran out of bytes without
   * shortening the prefix. A test that means to exercise the prefix-shrink capacity refusal must
   * assert this counter moved.
   */
  public static final AtomicLong PREFIX_SHRINK_REFUSED_FOR_CAPACITY = new AtomicLong();

  /**
   * Diagnostic: adjacent leaf pairs {@link #consolidateNodeLeaves} left unmerged because the merged
   * leaf refused an entry poured into it — the byte budget the entry-count gate cannot see. Counts
   * the caller taking its leaf-full path whatever made the union not fit; it does not distinguish a
   * refused prefix shrink from a plain byte overflow.
   */
  public static final AtomicLong CONSOLIDATION_PAIR_DID_NOT_FIT = new AtomicLong();

  /**
   * Diagnostic: the placement condition of {@link #canMergeBiNodeAtExistingDiscBit} found false — a
   * sibling's partial sorts between the split child's slot and the partial its other half would take.
   * Counts that refusal alone, not a C2 collision and not the unexpected straddle orientation.
   *
   * <p>
   * It does <em>not</em> count attempted folds. The predicate is also called speculatively, at every
   * spine level of {@code AbstractHOTIndexWriter.canIntegrateBiNodeCleanly}'s pre-check walk —
   * including levels the cascade would never reach, and from callers that then take an entirely
   * different arm — so a movement proves only that the condition was false somewhere the walk looked.
   * A test that means to prove a fold was really attempted and declined must pin
   * {@code AbstractHOTIndexWriter.OFF_PATH_OVERFLOW_FALLBACK} as well, which is incremented only at
   * the decline site (as {@code HOTDeclinedOverflowFrontierRouteTest} does), or call the predicate
   * directly (as {@code HOTExistingBitFoldPlacementTest} does).
   */
  public static final AtomicLong EXISTING_BIT_FOLD_NOT_ADJACENT = new AtomicLong();

  /**
   * Folds of a split at a bit the node does not discriminate on yet, declined because the split
   * child's next sibling is told apart from it only by a bit <em>below</em> the split bit: the β=1
   * half's partial would then sort past that sibling ({@link #freshBitLandsBesideSlot}).
   */
  public static final AtomicLong FRESH_BIT_FOLD_NOT_ADJACENT = new AtomicLong();

  private HOTIncrementalInsert() {
    throw new AssertionError("utility class — static primitives only");
  }

  /**
   * A <b>virtual</b> node — the unit of a split result in flight. It mirrors Binna's ephemeral
   * {@code BiNode} (the return value of {@code split}, immediately consumed by
   * {@code integrateBiNodeIntoTree}). A {@code BiNode} is <em>never</em> a page: it has no page key,
   * no transaction-log entry, and no serialized form. When a {@code BiNode} must stand alone it is
   * materialized as a 2-entry {@link HOTIndirectPage}; physically the trie is only compound nodes and
   * leaf pages.
   *
   * @param discriminativeBitIndex the absolute, MSB-first bit position this BiNode splits on
   * @param height {@code 1 + max(height(left), height(right))}; a leaf page has height 0
   * @param left the side whose keys have {@code discriminativeBitIndex == 0}
   * @param right the side whose keys have {@code discriminativeBitIndex == 1}
   */
  public record BiNode(int discriminativeBitIndex, int height, PageReference left, PageReference right) {
  }

  /**
   * Split an overflowing leaf page into a {@link BiNode} of two pages, incorporating the entry
   * {@code (newKey, newValue)} that did not fit.
   *
   * <p>
   * The split bit is the <em>key-set MSDB</em> — the most significant bit on which the leaf's keys
   * differ — computed as {@code msdb(minKey, maxKey)} of the sorted union (the union's extremes
   * bracket every key, so they witness the set's MSDB). Because the union is sorted and the split bit
   * is its MSDB, the partition is a clean prefix (bit 0) / suffix (bit 1) cut, so both halves are
   * complete {@code R(S)}-subtrees (Fact R1 — {@code HOT_FORMAL_FOUNDATION.md}) and the produced
   * {@code BiNode} satisfies the trie condition when integrated under the leaf's parent.
   *
   * <p>
   * The caller has already decided (the merge-vs-branch test) that {@code newKey} belongs in this
   * leaf's {@code R(S)}-subtree; if it duplicates an existing key the values are OR-merged
   * ({@link #mergeIndexValues}). Tombstones are entries and are carried through unchanged.
   *
   * <p>
   * <b>Segment references.</b> A leaf's side map (projection-index segment references,
   * {@code docs/PROJECTION_INDEX_STORAGE_REDESIGN.md} §2.3) is not part of the {@code (key,
   * value)} entry set, so the rebuilt halves would not carry it. Each reference is re-homed onto the
   * half that now holds its OWNING SLOT ({@link #routeSegmentRefs}) — the owner-slot-residency
   * contract {@code HOTLeafPage#moveOverflowPageRefsAfterSplit} applies to the in-place split
   * variants, and {@code AbstractHOTIndexWriter#reattachSegmentRefs} to the rebuild paths.
   *
   * <p>
   * <b>Purity.</b> Allocates only new pages; never mutates or closes {@code source} (its side map is
   * copied onto the halves, not moved off it). The caller owns {@code source}'s lifecycle (it becomes
   * an orphaned page after the splice).
   *
   * @param source the overflowing leaf page (≥ 2 entries; the caller checks
   *        {@link HOTLeafPage#canSplit()})
   * @param newKey the key that did not fit
   * @param newValue the value that did not fit
   * @param revision the revision stamped onto every created page
   * @param indexType the index type
   * @param pageKeyAllocator supplier of fresh persistent page keys
   * @return the split result — a {@code BiNode} over the two halves
   */
  public static BiNode splitLeafPage(final HOTLeafPage source, final byte[] newKey, final byte[] newValue,
      final int revision, final IndexType indexType, final LongSupplier pageKeyAllocator) {
    Objects.requireNonNull(source, "source");
    Objects.requireNonNull(newKey, "newKey");
    Objects.requireNonNull(newValue, "newValue");
    Objects.requireNonNull(indexType, "indexType");
    Objects.requireNonNull(pageKeyAllocator, "pageKeyAllocator");

    // The sorted, distinct union of the leaf's entries with the new one spliced in at its
    // lexicographic position (an existing value is merged or replaced according to the index type).
    final int sourceCount = source.getEntryCount();
    final List<HOTBulkBuilder.Entry> union = new ArrayList<>(sourceCount + 1);
    boolean placed = false;
    for (int i = 0; i < sourceCount; i++) {
      final byte[] key = source.getKey(i);
      final int cmp = Arrays.compareUnsigned(key, newKey);
      if (cmp == 0) {
        // Posting indexes union duplicate NodeReferences. Opaque slots replace payload bytes,
        // including zero-length tombstones. Never feed those bytes to the bitmap decoder.
        final byte[] mergedValue = indexType.hasOpaqueValues()
            ? newValue
            : mergeIndexValues(source.copyStoredValue(i), newValue);
        union.add(new HOTBulkBuilder.Entry(key, mergedValue));
        placed = true;
      } else {
        if (!placed && cmp > 0) {
          union.add(new HOTBulkBuilder.Entry(newKey, newValue));
          placed = true;
        }
        union.add(new HOTBulkBuilder.Entry(key, source.copyStoredValue(i)));
      }
    }
    if (!placed) {
      union.add(new HOTBulkBuilder.Entry(newKey, newValue));
    }
    final int n = union.size();
    if (n < 2) {
      throw new IllegalArgumentException("a leaf split needs at least two entries, got " + n);
    }

    // Split bit = the union's key-set MSDB. The sorted union's extremes witness it.
    final int splitBit = HOTBulkBuilder.msdb(union.get(0).key(), union.get(n - 1).key());

    // A sorted union split on its own MSDB is a clean prefix(bit 0)/suffix(bit 1) cut: m is the
    // first entry with the split bit set. m ∈ [1, n-1] — union[0] is the min (bit 0), union[n-1]
    // the max (bit 1).
    int m = 0;
    while (m < n && !HOTBulkBuilder.bitAt(union.get(m).key(), splitBit)) {
      m++;
    }

    Page left = null;
    Page right = null;
    try {
      left = buildHalf(union.subList(0, m), revision, indexType, pageKeyAllocator);
      right = buildHalf(union.subList(m, n), revision, indexType, pageKeyAllocator);
      if (source.segmentRefCount() > 0) {
        routeSegmentRefs(source, left, right, splitBit);
      }
      final int height = 1 + Math.max(heightOf(left), heightOf(right));
      return new BiNode(splitBit, height, swizzle(left), swizzle(right));
    } catch (final RuntimeException | Error failure) {
      closeFreshPage(left, failure);
      if (right != left) {
        closeFreshPage(right, failure);
      }
      throw failure;
    }
  }

  /**
   * Split off {@code newKey} alone when the split bit of {@link #splitLeafPage} would put every entry
   * of {@code source} on the other side — the shape of an ascending append to a full leaf. That side
   * would be a copy of a page which did not change (TXN-313), so the source itself stays there.
   *
   * @param source the overflowing leaf page, which has entries
   * @param sourceRef a reference to {@code source} which the result may own
   * @param newKey the key that did not fit
   * @param newValue the value that did not fit
   * @return the source beside a fresh leaf with the new entry, or {@code null} when the key is
   *         present or the split cuts through the source
   */
  static @Nullable BiNode splitOffNewKey(final HOTLeafPage source, final PageReference sourceRef, final byte[] newKey,
      final byte[] newValue, final int revision, final IndexType indexType, final LongSupplier pageKeyAllocator) {
    final byte[] first = source.getKey(0);
    final byte[] last = source.getKey(source.getEntryCount() - 1);
    final boolean below = Arrays.compareUnsigned(newKey, first) < 0;
    if (!below && Arrays.compareUnsigned(newKey, last) <= 0) {
      return null;
    }
    final int splitBit = HOTBulkBuilder.msdb(below
        ? newKey
        : first,
        below
            ? last
            : newKey);
    if (HOTBulkBuilder.bitAt(first, splitBit) != HOTBulkBuilder.bitAt(last, splitBit)) {
      return null;
    }
    final Page keyLeaf =
        buildHalf(List.of(new HOTBulkBuilder.Entry(newKey, newValue)), revision, indexType, pageKeyAllocator);
    return below
        ? new BiNode(splitBit, 1, swizzle(keyLeaf), sourceRef)
        : new BiNode(splitBit, 1, sourceRef, swizzle(keyLeaf));
  }

  /**
   * Re-home {@code source}'s segment-reference side map onto the split halves: every reference lands
   * on the leaf that now holds its owning slot, so a reader navigating to the post-split leaf finds
   * the slot AND its out-of-line segment page.
   *
   * <p>
   * Projection owners use {@link PathKeySerializer}'s encoding of the side-map owner slot. Posting
   * owners are identified by {@link HOTLeafPage#findReferencedPostingOwner}, because their side-map
   * keys are hashes of composite keys. The projection-derived split bit chooses only the first half
   * to probe; both halves are searched for actual ownership. Residency, never a routed descent,
   * decides the destination. A reference whose owner is in neither half is data loss and fails
   * loudly.
   *
   * <p>
   * References are <em>copied</em>, not moved: {@code source} is abandoned by the splice, and the
   * same {@link PageReference} instances keep whatever durable key an earlier commit assigned (an
   * unreachable page is never re-committed), so the halves share the committed segment pages exactly
   * as the rebuild paths' reattach does.
   */
  private static void routeSegmentRefs(final HOTLeafPage source, final Page left, final Page right,
      final int splitBit) {
    final long[] refKeys = source.overflowPageRefKeysSorted();
    final byte[] ownerKey = new byte[HOTLongKeySerializer.SERIALIZED_SIZE];
    SPLIT_SEGMENT_REF_CARRIES.incrementAndGet();
    SPLIT_SEGMENT_REFS_ROUTED.addAndGet(refKeys.length);
    for (int i = 0; i < refKeys.length; i++) {
      final long refKey = refKeys[i];
      final long ownerSlot = HOTLeafPage.overflowPageRefOwnerSlot(refKey);
      PathKeySerializer.INSTANCE.serialize(ownerSlot, ownerKey, 0);
      final boolean rightSide = HOTBulkBuilder.bitAt(ownerKey, splitBit);
      HOTLeafPage target = findOwningLeaf(rightSide
          ? right
          : left, ownerKey, refKey);
      if (target == null) {
        target = findOwningLeaf(rightSide
            ? left
            : right, ownerKey, refKey);
      }
      if (target == null) {
        throw new IllegalStateException(
            "Incremental leaf split: owning slot " + ownerSlot + " (refKey=" + refKey + ") of leaf pageKey="
                + source.getPageKey() + " is in neither half — the split dropped an entry it carried.");
      }
      target.setPageReference(refKey, source.getPageReference(refKey));
    }
  }

  /**
   * The leaf of {@code half} that physically holds the projection key or posting marker, or
   * {@code null} when the half does not hold it. A half is a single leaf in the common case; only a
   * half too large for one page is a {@link HOTBulkBuilder} subtree, and then the walk is bounded by
   * that half's few pages. Every page of a half is in memory and swizzled onto its reference
   * ({@link HOTBulkBuilder} and {@link #swizzle}), so this needs no page resolution.
   */
  private static @Nullable HOTLeafPage findOwningLeaf(final Page half, final byte[] ownerKey, final long refKey) {
    if (half instanceof HOTLeafPage leaf) {
      return leaf.findEntry(ownerKey) >= 0 || leaf.findReferencedPostingOwner(refKey) >= 0
          ? leaf
          : null;
    }
    if (half instanceof HOTIndirectPage indirect) {
      for (int i = 0; i < indirect.getNumChildren(); i++) {
        final PageReference childRef = indirect.getChildReference(i);
        final Page child = childRef == null
            ? null
            : childRef.getPage();
        if (child != null) {
          final HOTLeafPage found = findOwningLeaf(child, ownerKey, refKey);
          if (found != null) {
            return found;
          }
        }
      }
    }
    return null;
  }

  /**
   * Build one half of a split. The common case — a half that fits a single leaf page — is built
   * directly, with no {@code R(S)} machinery; a half too large for one page (entry count or, on a
   * value-heavy index, byte capacity) falls back to {@link HOTBulkBuilder} for a canonical multi-page
   * subtree.
   */
  private static Page buildHalf(final List<HOTBulkBuilder.Entry> entries, final int revision, final IndexType indexType,
      final LongSupplier pageKeyAllocator) {
    if (entries.size() <= HOTLeafPage.MAX_ENTRIES) {
      final HOTLeafPage leaf = new HOTLeafPage(pageKeyAllocator.getAsLong(), revision, indexType);
      try {
        boolean fits = true;
        for (final HOTBulkBuilder.Entry entry : entries) {
          if (!leaf.put(entry.key(), entry.value())) {
            fits = false; // byte-capacity overflow
            break;
          }
        }
        if (fits) {
          return leaf;
        }
        leaf.close(); // discard the speculative page and fall back to a multi-page build
      } catch (final RuntimeException | Error failure) {
        closeFreshPage(leaf, failure);
        throw failure;
      }
    }
    return HOTBulkBuilder.build(entries, revision, indexType, pageKeyAllocator).rootPage();
  }

  /** Close every fresh leaf below an unpublished split half while preserving its primary failure. */
  private static void closeFreshPage(final @Nullable Page page, final Throwable failure) {
    if (page == null) {
      return;
    }
    if (page instanceof HOTIndirectPage indirect) {
      for (int i = 0; i < indirect.getNumChildren(); i++) {
        try {
          final PageReference childRef = indirect.getChildReference(i);
          if (childRef != null) {
            closeFreshPage(childRef.getPage(), failure);
          }
        } catch (final RuntimeException | Error cleanupFailure) {
          addSuppressedSafely(failure, cleanupFailure);
        }
      }
      return;
    }
    try {
      page.close();
    } catch (final RuntimeException | Error cleanupFailure) {
      addSuppressedSafely(failure, cleanupFailure);
    }
  }

  /** Never let a secondary cleanup/suppression failure replace the failure that triggered cleanup. */
  static void addSuppressedSafely(final Throwable primary, final Throwable secondary) {
    if (primary == secondary) {
      return;
    }
    try {
      primary.addSuppressed(secondary);
    } catch (final RuntimeException | Error ignored) {
      // Cleanup must keep walking sibling subtrees even when suppression itself cannot allocate.
    }
  }

  /**
   * Split an overflowing indirect compound node into a {@link BiNode} of two fresh compound nodes —
   * Binna's {@code split} ({@code HOTSingleThreadedNode.hpp:549-565}).
   *
   * <p>
   * The node is partitioned at its <em>own</em> most significant discriminative bit ({@code node.MSB}
   * — the root BiNode of the block's flattened binary trie). Children whose partial has
   * {@code node.MSB} clear form the left half, the rest the right half. Because the children are in
   * ascending partial-key order (I7) and {@code node.MSB} carries the highest partial weight, the
   * partition is a clean prefix / suffix cut.
   *
   * <p>
   * Each half is {@code compressEntries}'d ({@link #compressHalf}) into a fresh node: every
   * discriminative bit that is constant across the half — {@code node.MSB} itself, plus any bit that
   * only branched in the sibling half — is dropped (a stale bit kept across split generations would
   * inflate the 32-bit partial key), the surviving bits are re-packed MSB-first, and the layout
   * (SingleMask / MultiMask) is re-chosen for the half's narrower bit span. The trie condition (I11)
   * holds for the result — {@code B.discriminativeBitIndex ==
   * node.MSB} and every disc bit of either half is strictly less significant (every child of
   * {@code node} is an {@code R(S)}-subtree, constant on {@code node}'s disc bits). See
   * {@code docs/HOT_INCREMENTAL_SPLIT_VERIFICATION.md} Theorem II(b).
   *
   * <p>
   * <b>Purity.</b> Allocates only new compound pages; never mutates {@code node} or any child. The
   * halves share {@code node}'s (unchanged) child subtrees by reference — the copy-on-write
   * discipline: a split rewrites the spine, not the subtrees.
   *
   * @param node the overflowing compound node (≥ 2 children, ≥ 1 disc bit)
   * @param revision the revision stamped onto every created page
   * @param pageKeyAllocator supplier of fresh persistent page keys
   * @return the split result — a {@code BiNode} on {@code node.MSB}
   */
  public static BiNode splitIndirect(final HOTIndirectPage node, final int revision, final IndexType indexType,
      final LongSupplier pageKeyAllocator) {
    Objects.requireNonNull(node, "node");
    Objects.requireNonNull(pageKeyAllocator, "pageKeyAllocator");
    final int[] discBits = discriminativeBits(node);
    final int m = discBits.length;
    final int n = node.getNumChildren();
    if (m == 0 || n < 2) {
      throw new IllegalArgumentException(
          "an indirect split needs >= 2 children and >= 1 disc bit, got n=" + n + " m=" + m);
    }
    final int[] partials = node.getPartialKeysRef();

    // node.MSB = discBits[0] carries the highest partial weight; partials are ascending (I7),
    // so the first child with node.MSB set begins the right half — a clean prefix/suffix cut.
    final int topWeight = 1 << (m - 1);
    int s = 0;
    while (s < n && (partials[s] & topWeight) == 0) {
      s++;
    }
    if (s == 0 || s == n) {
      throw new IllegalArgumentException("node.MSB does not discriminate the children — not a valid HOT node");
    }

    final int sourceHeight = node.getHeight();
    final PageReference left = compressHalf(sliceChildren(node, 0, s), Arrays.copyOfRange(partials, 0, s), discBits,
        sourceHeight, revision, indexType, pageKeyAllocator);
    final PageReference right = compressHalf(sliceChildren(node, s, n - s), Arrays.copyOfRange(partials, s, n),
        discBits, sourceHeight, revision, indexType, pageKeyAllocator);
    final int height = 1 + Math.max(heightOf(left, sourceHeight), heightOf(right, sourceHeight));
    return new BiNode(discBits[0], height, left, right);
  }

  /**
   * The most significant discriminative bit {@link #compressHalf} keeps for the children
   * {@code [from, to)} of a node being split: the first bit whose column varies across them, which
   * becomes that half's own MSB. {@code -1} for a lone child — it is pulled up bare and gets no node.
   *
   * <p>
   * A half drops every column that is constant within it, so its MSB can be far less significant than
   * the node's was. The node's children satisfied the trie condition against the node (I11); whether
   * they satisfy it against the half is a separate question, which the caller has to ask before it
   * publishes the split.
   */
  static int mostSignificantLiveBit(final int[] discBits, final int[] partials, final int from, final int to) {
    if (to - from < 2) {
      return -1;
    }
    final int m = discBits.length;
    for (int k = 0; k < m; k++) {
      final int weight = 1 << (m - 1 - k);
      final int first = partials[from] & weight;
      for (int i = from + 1; i < to; i++) {
        if ((partials[i] & weight) != first) {
          return discBits[k];
        }
      }
    }
    return -1;
  }

  /**
   * {@code compressEntries} for one half of an indirect split: drop every discriminative bit that is
   * constant across {@code halfChildren} (it no longer branches), re-pack the surviving bits into
   * MSB-first partial keys, and assemble a fresh compound node. A half of a single child is the bare
   * child reference — Binna's 1:31 caveat ({@code
   * HOTSingleThreaded.hpp:524-528}): a lone entry is pulled up, never wrapped.
   *
   * @param halfChildren the half's child references, in ascending partial-key order
   * @param halfPartials the half's stored partials (parallel to {@code halfChildren}), encoded
   *        against the parent's full {@code discBits}
   * @param discBits the parent node's discriminative bits, ascending absolute positions
   * @return the assembled half (a fresh swizzled compound node, or the lone child reference)
   */
  private static PageReference compressHalf(final PageReference[] halfChildren, final int[] halfPartials,
      final int[] discBits, final int sourceHeight, final int revision, final IndexType indexType,
      final LongSupplier pageKeyAllocator) {
    return compressHalf(halfChildren, halfPartials, discBits, sourceHeight, null, null, revision, indexType,
        pageKeyAllocator);
  }

  /**
   * {@link #compressHalf(PageReference[], int[], int[], int, int, IndexType, LongSupplier)} where
   * {@code firstSplitHalf} and {@code secondSplitHalf} are the two halves of a split below, which the
   * source node did not hold.
   */
  private static PageReference compressHalf(final PageReference[] halfChildren, final int[] halfPartials,
      final int[] discBits, final int sourceHeight, final @Nullable PageReference firstSplitHalf,
      final @Nullable PageReference secondSplitHalf, final int revision, final IndexType indexType,
      final LongSupplier pageKeyAllocator) {
    final int n = halfChildren.length;
    if (n == 1) {
      return halfChildren[0]; // 1:31 — a lone child is pulled up bare, no compound wrapper.
    }
    final int m = discBits.length;
    // A disc bit is live in this half iff its partial bit is not constant across the children.
    // node.MSB is constant by construction (0 in the left half, 1 in the right); a bit that
    // only branched in the sibling half is constant 0 here. Both are dropped.
    final boolean[] live = new boolean[m];
    int liveCount = 0;
    for (int k = 0; k < m; k++) {
      final int weight = 1 << (m - 1 - k);
      final int first = halfPartials[0] & weight;
      boolean varies = false;
      for (int i = 1; i < n; i++) {
        if ((halfPartials[i] & weight) != first) {
          varies = true;
          break;
        }
      }
      live[k] = varies;
      if (varies) {
        liveCount++;
      }
    }
    final int[] liveDiscBits = new int[liveCount];
    final int[] liveOldColumns = new int[liveCount];
    int li = 0;
    for (int k = 0; k < m; k++) {
      if (live[k]) {
        liveDiscBits[li] = discBits[k];
        liveOldColumns[li] = k;
        li++;
      }
    }
    // Re-pack: live column k (old index liveOldColumns[k]) carries new weight 1 << (liveCount-1-k).
    final int[] newPartials = new int[n];
    for (int i = 0; i < n; i++) {
      int p = 0;
      for (int k = 0; k < liveCount; k++) {
        if ((halfPartials[i] & (1 << (m - 1 - liveOldColumns[k]))) != 0) {
          p |= 1 << (liveCount - 1 - k);
        }
      }
      newPartials[i] = p;
    }
    int maxChildHeight = 0;
    for (final PageReference child : halfChildren) {
      maxChildHeight = Math.max(maxChildHeight, child == firstSplitHalf || child == secondSplitHalf
          ? heightOfSplitHalf(child)
          : heightOf(child, sourceHeight));
    }
    return swizzle(HOTBulkBuilder.assembleIndirect(liveDiscBits, newPartials, halfChildren, maxChildHeight + 1,
        revision, indexType, pageKeyAllocator));
  }

  /**
   * Split a <em>full</em> compound node while inserting one new entry — Binna's {@code split}
   * ({@code HOTSingleThreadedNode.hpp:549}), the full-node case of {@code insertNewValue}. The node
   * is partitioned at its own most significant discriminative bit ({@code node.MSB}) into two
   * compound halves; the new entry — described by {@code info} computed on the <em>original</em> node
   * — folds into whichever half owns its affected subtree, and the result is a {@link BiNode} on
   * {@code node.MSB} the caller integrates where the node sat.
   *
   * <p>
   * The affected half is built by {@link #compressRangeWithEntry} (Binna's
   * {@code compressEntriesAndAddOneEntryIntoNewNode} — a fused range-compress + entry-insert that
   * works in the original node's coordinate space, never a re-derivation on an already-compressed
   * half); the other half by {@link #compressHalf} (a plain range-compress).
   *
   * <p>
   * <b>Precondition.</b> {@code beta} is a genuinely new discriminative bit of {@code node} (not one
   * of its existing ones) — only then is the affected subtree one-sided on {@code beta} (it is the
   * subtree the key branches off, constant on {@code beta} because {@code beta} is their most
   * significant differing bit). {@code info.affectedCount() < node.getNumChildren()} — the affected
   * subtree is not the whole node (that is the pull-up case). {@code node} must have &ge; 2 children
   * and &ge; 1 discriminative bit.
   *
   * <p>
   * <b>Purity.</b> Allocates only new pages; never mutates {@code node} or any child.
   *
   * @param node the full compound node to split
   * @param info the insert information computed on {@code node} ({@link #getInsertInformation})
   * @param beta the new entry's discriminative bit (absolute, MSB-first)
   * @param betaValue the new key's value at {@code beta} (0 or 1)
   * @param newChildRef the new child (the branch key's single-entry leaf)
   * @param revision the revision stamped onto every created page
   * @param pageKeyAllocator supplier of fresh persistent page keys
   * @return the split result — a {@code BiNode} on {@code node.MSB}
   */
  public static BiNode splitIndirectWithEntry(final HOTIndirectPage node, final InsertInfo info, final int beta,
      final int betaValue, final PageReference newChildRef, final int revision, final IndexType indexType,
      final LongSupplier pageKeyAllocator) {
    Objects.requireNonNull(node, "node");
    Objects.requireNonNull(info, "info");
    Objects.requireNonNull(newChildRef, "newChildRef");
    final int[] discBits = discriminativeBits(node);
    final int n = node.getNumChildren();
    if (discBits.length == 0 || n < 2) {
      throw new IllegalArgumentException("an indirect split needs >= 2 children and >= 1 disc bit, got n=" + n);
    }
    if (info.affectedCount() == n) {
      throw new IllegalArgumentException(
          "the affected subtree is the whole node — this is the pull-up case, not split");
    }
    if (Arrays.binarySearch(discBits, beta) >= 0) {
      throw new IllegalArgumentException("beta " + beta + " is already a discriminative bit of "
          + "the node — splitIndirectWithEntry requires a genuinely new discriminative bit (an "
          + "existing one would give a two-sided affected subtree)");
    }
    final int[] partials = node.getPartialKeysRef();
    final int splitPoint = indirectSplitPoint(node);
    if (splitPoint == 0 || splitPoint == n) {
      throw new IllegalArgumentException("node.MSB does not discriminate the children — not a valid HOT node");
    }
    final int nodeMsb = discBits[0];

    // The affected subtree shares the descended child's prefix above beta; node.MSB is more
    // significant than beta, so the whole affected subtree lies in one half — the one holding
    // the descended child. That half folds the new entry in; the other is a plain compress.
    final PageReference left;
    final PageReference right;
    if (info.firstAffected() >= splitPoint) {
      left = compressHalf(sliceChildren(node, 0, splitPoint), Arrays.copyOfRange(partials, 0, splitPoint), discBits,
          node.getHeight(), revision, indexType, pageKeyAllocator);
      right = compressRangeWithEntry(discBits, partials, node, splitPoint, n - splitPoint, info, beta, betaValue,
          newChildRef, revision, indexType, pageKeyAllocator);
    } else {
      left = compressRangeWithEntry(discBits, partials, node, 0, splitPoint, info, beta, betaValue, newChildRef,
          revision, indexType, pageKeyAllocator);
      right = compressHalf(sliceChildren(node, splitPoint, n - splitPoint), Arrays.copyOfRange(partials, splitPoint, n),
          discBits, node.getHeight(), revision, indexType, pageKeyAllocator);
    }
    final int height = 1 + Math.max(heightOf(left, node.getHeight()), heightOf(right, node.getHeight()));
    return new BiNode(nodeMsb, height, left, right);
  }

  /**
   * Build one half of a {@link #splitIndirectWithEntry}, folding the new entry in — Binna's
   * {@code compressEntriesAndAddOneEntryIntoNewNode} ({@code HOTSingleThreadedNode.hpp:511} and the
   * {@code compressRangeIntoNewNode}+insert constructor at {@code :186}).
   *
   * <p>
   * The range {@code [firstIndexInRange, firstIndexInRange + rangeLength)} of {@code node}'s children
   * is re-compressed onto its own {@code relevantBits} (the discriminative bits that still branch
   * within the range — Binna's {@code getRelevantBitsForRange}), {@code beta} is folded in, and the
   * new child is placed beside the affected subtree on {@code beta}'s {@code betaValue} side.
   * Crucially the {@code info} is the one computed on the <em>original</em> node —
   * {@code subtreePrefix} is re-encoded into the compressed layout, never re-derived.
   *
   * <p>
   * A range of a single child is the {@code 1:31} caveat: the lone child and the new child become a
   * materialized 2-entry node on {@code beta}.
   */
  private static PageReference compressRangeWithEntry(final int[] discBits, final int[] partials,
      final HOTIndirectPage node, final int firstIndexInRange, final int rangeLength, final InsertInfo info,
      final int beta, final int betaValue, final PageReference newChildRef, final int revision,
      final IndexType indexType, final LongSupplier pageKeyAllocator) {
    if (rangeLength == 1) {
      // 1:31 — the half is the lone affected child; pair it with the new child under beta.
      final PageReference existing = node.getChildReference(firstIndexInRange);
      final PageReference biLeft = betaValue == 1
          ? existing
          : newChildRef;
      final PageReference biRight = betaValue == 1
          ? newChildRef
          : existing;
      final int h = 1 + Math.max(heightOf(biLeft.getPage()), heightOf(biRight.getPage()));
      return swizzle(materialize(new BiNode(beta, h, biLeft, biRight), revision, pageKeyAllocator));
    }
    final int m = discBits.length;

    // relevantBits — the discriminative-bit columns that still branch within the range. For a
    // sorted partial sequence the bits newly set at each step capture exactly the varying columns
    // (Binna's getRelevantBitsForRange).
    int relevantBits = 0;
    for (int i = firstIndexInRange + 1; i < firstIndexInRange + rangeLength; i++) {
      relevantBits |= partials[i] & ~partials[i - 1];
    }
    final int liveCount = Integer.bitCount(relevantBits);
    final int[] liveOldColumn = new int[liveCount];
    final int[] liveDiscBits = new int[liveCount];
    for (int k = 0, li = 0; k < m; k++) {
      if ((relevantBits & (1 << (m - 1 - k))) != 0) {
        liveOldColumn[li] = k;
        liveDiscBits[li] = discBits[k];
        li++;
      }
    }

    // beta is a genuinely new discriminative bit of the node (a splitIndirectWithEntry
    // precondition) — hence new to the half too. It joins the compressed layout at its sorted
    // position; liveDiscBits is a subset of the node's disc bits, so beta is never among them.
    int betaFinalColumn = 0;
    while (betaFinalColumn < liveCount && liveDiscBits[betaFinalColumn] < beta) {
      betaFinalColumn++;
    }
    final int[] finalDiscBits = new int[liveCount + 1];
    System.arraycopy(liveDiscBits, 0, finalDiscBits, 0, betaFinalColumn);
    finalDiscBits[betaFinalColumn] = beta;
    System.arraycopy(liveDiscBits, betaFinalColumn, finalDiscBits, betaFinalColumn + 1, liveCount - betaFinalColumn);
    final int m2 = liveCount + 1;
    final int betaWeight = 1 << (m2 - 1 - betaFinalColumn);

    final int numBefore = info.firstAffected() - firstIndexInRange;
    final int affectedCount = info.affectedCount();
    if (numBefore < 0 || numBefore + affectedCount > rangeLength) {
      throw new IllegalStateException("affected subtree [" + info.firstAffected() + ", +" + affectedCount
          + ") is not contained in the split range [" + firstIndexInRange + ", +" + rangeLength + ")");
    }
    final int newN = rangeLength + 1;
    final int[] newPartials = new int[newN];
    final PageReference[] newChildren = new PageReference[newN];

    // Children before the affected subtree — re-encoded, beta column left at 0.
    for (int t = 0; t < numBefore; t++) {
      final int src = firstIndexInRange + t;
      newChildren[t] = node.getChildReference(src);
      newPartials[t] = reencodeCompressed(partials[src], m, m2, liveCount, liveOldColumn, betaFinalColumn);
    }
    // The new child: the affected subtree's above-beta prefix re-encoded, plus beta = betaValue.
    final int newEntryTarget = numBefore + (betaValue == 1
        ? affectedCount
        : 0);
    newChildren[newEntryTarget] = newChildRef;
    newPartials[newEntryTarget] =
        reencodeCompressed(info.subtreePrefix(), m, m2, liveCount, liveOldColumn, betaFinalColumn) | (betaValue == 1
            ? betaWeight
            : 0);
    // The affected subtree — re-encoded, on beta's 1 - betaValue side. beta is new to these
    // children (it is new to the node), so the re-encoding leaves their beta column 0; it is set
    // uniformly here — the affected subtree is one-sided on beta (beta = msdb).
    final int firstAffectedTarget = numBefore + (1 - betaValue);
    for (int a = 0; a < affectedCount; a++) {
      final int src = info.firstAffected() + a;
      newChildren[firstAffectedTarget + a] = node.getChildReference(src);
      int p = reencodeCompressed(partials[src], m, m2, liveCount, liveOldColumn, betaFinalColumn);
      if (betaValue == 0) {
        p |= betaWeight;
      }
      newPartials[firstAffectedTarget + a] = p;
    }
    // Children after the affected subtree — re-encoded, beta column 0.
    final int afterSrcStart = firstIndexInRange + numBefore + affectedCount;
    final int afterTargetStart = numBefore + affectedCount + 1;
    final int afterCount = rangeLength - numBefore - affectedCount;
    for (int i = 0; i < afterCount; i++) {
      newChildren[afterTargetStart + i] = node.getChildReference(afterSrcStart + i);
      newPartials[afterTargetStart + i] =
          reencodeCompressed(partials[afterSrcStart + i], m, m2, liveCount, liveOldColumn, betaFinalColumn);
    }

    int maxChildHeight = 0;
    for (final PageReference child : newChildren) {
      maxChildHeight = Math.max(maxChildHeight, heightOf(child, node.getHeight()));
    }
    return swizzle(HOTBulkBuilder.assembleIndirect(finalDiscBits, newPartials, newChildren, maxChildHeight + 1,
        revision, indexType, pageKeyAllocator));
  }

  /**
   * Re-encode an {@code m}-column partial key into the {@code m2}-column layout of a compressed split
   * half: keep only the columns that survived the compression ({@code liveOldColumn}), re-pack them
   * MSB-first, and skip {@code betaFinalColumn} (the new {@code beta} column). The {@code beta}
   * column itself is left 0; the caller sets it.
   */
  private static int reencodeCompressed(final int fullPartial, final int m, final int m2, final int liveCount,
      final int[] liveOldColumn, final int betaFinalColumn) {
    int out = 0;
    for (int i = 0; i < liveCount; i++) {
      if ((fullPartial & (1 << (m - 1 - liveOldColumn[i]))) != 0) {
        final int finalColumn = i >= betaFinalColumn
            ? i + 1
            : i;
        out |= 1 << (m2 - 1 - finalColumn);
      }
    }
    return out;
  }

  /**
   * For every adjacent child pair of {@code node}, whether it is <em>BiNode-paired</em> — the two
   * children of a single {@code BiNode} in the node's flattened binary trie whose subtree is exactly
   * those two children. Their key sets together then form one complete {@code R(S)}-subtree — the
   * precondition for collapsing them ({@link #mergeBiNodePairedLeaves}).
   *
   * <p>
   * This is the port of Binna's flattened-trie traversal ({@code collectEntryDepth},
   * {@code HOTSingleThreadedNode.hpp}): the sorted partial-key range is recursively partitioned at
   * its most significant <em>differing</em> bit (the range's root BiNode). A pair is BiNode-paired
   * exactly when the recursion isolates it as a two-element range — that range <em>is</em> a BiNode
   * whose two children are precisely those entries. A one-bit partial-key difference alone is
   * <em>not</em> sufficient: the two entries may sit in different sub-branches of a deeper BiNode,
   * and merging them would not yield a clean {@code R(S)}-subtree (an I6 routing break).
   *
   * @return {@code result[i]} iff children {@code i} and {@code i + 1} are BiNode-paired;
   *         {@code result} has length {@code max(0, numChildren - 1)}
   */
  public static boolean[] biNodePairs(final HOTIndirectPage node) {
    Objects.requireNonNull(node, "node");
    final int n = node.getNumChildren();
    final boolean[] paired = new boolean[Math.max(0, n - 1)];
    if (n >= 2) {
      markBiNodePairs(node.getPartialKeysRef(), 0, n - 1, paired);
    }
    return paired;
  }

  /**
   * Recursively partition the sorted partial-key range {@code [lo, hi]} at its most significant
   * differing bit, marking every two-element range as a BiNode pair. {@code partials[lo]} and
   * {@code partials[hi]} are the range's extremes (sorted ascending, distinct — I7/I3), so the
   * highest set bit of their XOR is the range's root-BiNode bit.
   */
  private static void markBiNodePairs(final int[] partials, final int lo, final int hi, final boolean[] paired) {
    if (hi <= lo) {
      return;
    }
    if (hi == lo + 1) {
      paired[lo] = true; // a two-element range is itself a BiNode over those two children
      return;
    }
    final int splitBit = Integer.highestOneBit(partials[lo] ^ partials[hi]);
    int mid = lo + 1;
    while ((partials[mid] & splitBit) == 0) {
      mid++;
    }
    markBiNodePairs(partials, lo, mid - 1, paired);
    markBiNodePairs(partials, mid, hi, paired);
  }

  /**
   * Whether children {@code leftIndex} and {@code leftIndex + 1} of {@code node} are BiNode-paired —
   * see {@link #biNodePairs}. Recomputes the whole pairing; a caller testing many indices of one node
   * should call {@link #biNodePairs} once instead.
   */
  public static boolean areBiNodePaired(final HOTIndirectPage node, final int leftIndex) {
    Objects.requireNonNull(node, "node");
    return leftIndex >= 0 && leftIndex + 1 < node.getNumChildren() && biNodePairs(node)[leftIndex];
  }

  /** A half-open direct-child range representing one complete flattened BiNode subtree. */
  record ChildRange(int fromInclusive, int toExclusive) {
    int size() {
      return toExclusive - fromInclusive;
    }
  }

  /**
   * Find the smallest complete flattened-BiNode range containing two child slots. A range may have
   * more than two entries: adjacent partials are not necessarily siblings when one of them shares a
   * deeper branch with a following entry.
   */
  static ChildRange minimalBiNodeRangeContaining(final HOTIndirectPage node, final int firstIndex,
      final int lastIndex) {
    Objects.requireNonNull(node, "node");
    final int n = node.getNumChildren();
    Objects.checkIndex(firstIndex, n);
    Objects.checkIndex(lastIndex, n);
    if (firstIndex >= lastIndex) {
      throw new IllegalArgumentException(
          "range endpoints must be ordered and distinct: " + firstIndex + ", " + lastIndex);
    }
    return minimalBiNodeRangeContaining(node.getPartialKeysRef(), 0, n - 1, firstIndex, lastIndex);
  }

  private static ChildRange minimalBiNodeRangeContaining(final int[] partials, final int lo, final int hi,
      final int firstIndex, final int lastIndex) {
    if (hi <= lo) {
      throw new IllegalArgumentException("two distinct child slots cannot fit in a singleton range");
    }
    final int splitBit = Integer.highestOneBit(partials[lo] ^ partials[hi]);
    int mid = lo + 1;
    while ((partials[mid] & splitBit) == 0) {
      mid++;
    }
    if (lastIndex < mid) {
      return minimalBiNodeRangeContaining(partials, lo, mid - 1, firstIndex, lastIndex);
    }
    if (firstIndex >= mid) {
      return minimalBiNodeRangeContaining(partials, mid, hi, firstIndex, lastIndex);
    }
    return new ChildRange(lo, hi + 1);
  }

  /**
   * Collapse two adjacent BiNode-paired leaf children of {@code node} into a single merged leaf — the
   * inverse of a leaf-page split, the structural core of incremental leaf consolidation. The joining
   * {@code BiNode} disappears; if its discriminative bit discriminated only this pair it is dropped
   * from the node, otherwise it is kept (it still branches elsewhere). Either way the re-encoding is
   * delegated to {@link #compressHalf}, which drops exactly the bits that became constant and
   * re-packs the surviving ones.
   *
   * <p>
   * The two leaves' partials already agree everywhere except the joining bit, and the lower child
   * carries that bit as 0, so the merged leaf inherits {@code partials[leftIndex]} unchanged — the
   * joining {@code BiNode}'s position.
   *
   * <p>
   * <b>Purity.</b> Allocates only the new compound page; never mutates {@code node}. The caller owns
   * {@code mergedLeaf} (it must hold exactly the union of the two children's entries) and the two
   * collapsed leaf pages.
   *
   * @param node the compound node whose pair is collapsed
   * @param leftIndex the lower of the two adjacent (BiNode-paired) child indices
   * @param mergedLeaf the leaf page holding the union of the two children's entries
   * @param revision the revision stamped onto the created page
   * @param pageKeyAllocator supplier of fresh persistent page keys
   * @return the rebuilt node (or, if it collapses to one child, that lone child reference)
   */
  public static PageReference mergeBiNodePairedLeaves(final HOTIndirectPage node, final int leftIndex,
      final HOTLeafPage mergedLeaf, final int revision, final IndexType indexType,
      final LongSupplier pageKeyAllocator) {
    Objects.requireNonNull(node, "node");
    Objects.requireNonNull(mergedLeaf, "mergedLeaf");
    Objects.requireNonNull(pageKeyAllocator, "pageKeyAllocator");
    return replaceAdjacentPairAndCompress(node, leftIndex, swizzle(mergedLeaf), revision, indexType, pageKeyAllocator);
  }

  /**
   * Replace two adjacent BiNode-paired children with one subtree and recompress the surviving parent
   * entries.
   *
   * <p>
   * The replacement occupies the lower child's complete {@code R(S)} region. Removing the upper child
   * can make one or more of the parent's discriminative-bit columns constant across every surviving
   * entry. Reusing the old mask in that case leaves a dead column in the parent (and stale
   * partial-key coordinates). Delegating the entire survivor array to {@link #compressHalf} drops
   * exactly those columns and repacks every partial atomically.
   *
   * <p>
   * <b>Purity.</b> This method never mutates {@code node} or {@code replacementRef}. The caller
   * retains ownership of both until it publishes the returned reference.
   *
   * @param node the compound node containing the adjacent pair
   * @param leftIndex the lower of the two adjacent BiNode-paired child indices
   * @param replacementRef the subtree replacing both children
   * @param revision the revision stamped onto the rebuilt parent
   * @param pageKeyAllocator supplier of fresh persistent page keys
   * @return a recompressed parent, or the replacement itself if it is the lone survivor
   */
  static PageReference replaceAdjacentPairAndCompress(final HOTIndirectPage node, final int leftIndex,
      final PageReference replacementRef, final int revision, final IndexType indexType,
      final LongSupplier pageKeyAllocator) {
    final int n = node.getNumChildren();
    Objects.checkIndex(leftIndex, n - 1);
    if (!biNodePairs(node)[leftIndex]) {
      throw new IllegalArgumentException("children " + leftIndex + " and " + (leftIndex + 1)
          + " are not BiNode-paired — their union is not a single complete R(S)-subtree");
    }
    return replaceChildRangeAndCompress(node, leftIndex, leftIndex + 2, replacementRef, revision, indexType,
        pageKeyAllocator);
  }

  /**
   * Replace one complete contiguous flattened-BiNode child range with a subtree, then drop every
   * parent discriminator column that became constant and repack the survivor partials.
   *
   * <p>
   * The range must be exact: broadening or narrowing it would make the replacement cover only a
   * fragment of an {@code R(S)} region and could redirect keys owned by a surviving sibling. The
   * replacement inherits the range's lower stored partial before {@link #compressHalf} converts all
   * survivors into their final coordinates.
   * </p>
   */
  static PageReference replaceChildRangeAndCompress(final HOTIndirectPage node, final int fromInclusive,
      final int toExclusive, final PageReference replacementRef, final int revision, final IndexType indexType,
      final LongSupplier pageKeyAllocator) {
    Objects.requireNonNull(node, "node");
    Objects.requireNonNull(replacementRef, "replacementRef");
    Objects.requireNonNull(replacementRef.getPage(), "replacementRef.page");
    Objects.requireNonNull(pageKeyAllocator, "pageKeyAllocator");
    final int n = node.getNumChildren();
    Objects.checkFromToIndex(fromInclusive, toExclusive, n);
    if (toExclusive - fromInclusive < 2) {
      throw new IllegalArgumentException("a collapsed child range must contain at least two entries");
    }
    final ChildRange exact = minimalBiNodeRangeContaining(node, fromInclusive, toExclusive - 1);
    if (exact.fromInclusive() != fromInclusive || exact.toExclusive() != toExclusive) {
      throw new IllegalArgumentException("children [" + fromInclusive + ", " + toExclusive
          + ") are not one complete flattened BiNode range; minimal complete range is [" + exact.fromInclusive() + ", "
          + exact.toExclusive() + ")");
    }

    final int[] partials = node.getPartialKeysRef();
    final int[] discBits = discriminativeBits(node);
    final int newCount = n - (toExclusive - fromInclusive) + 1;
    final PageReference[] newChildren = new PageReference[newCount];
    final int[] newPartials = new int[newCount];
    int target = 0;
    for (int source = 0; source < fromInclusive; source++) {
      newChildren[target] = node.getChildReference(source);
      newPartials[target++] = partials[source];
    }
    newChildren[target] = replacementRef;
    newPartials[target++] = partials[fromInclusive];
    for (int source = toExclusive; source < n; source++) {
      newChildren[target] = node.getChildReference(source);
      newPartials[target++] = partials[source];
    }
    return compressHalf(newChildren, newPartials, discBits, node.getHeight(), revision, indexType, pageKeyAllocator);
  }

  /**
   * Fold one compatible compound child into its parent without changing the composed router. The
   * child's first decision must follow every decision on the parent's path to that slot. Bits used on
   * OTHER parent paths may overlap: they share columns in the merged mask. No leaf minima or
   * descendant keys are inspected; work is bounded by two compound blocks. Returns null before page
   * allocation when fanout, mask width, path order or sparse-partial order forbids the fold. All
   * retained children/grandchildren must already be resolved and guarded by the caller.
   */
  static @Nullable HOTIndirectPage foldCompatibleChild(final HOTIndirectPage parent, final int slot,
      final HOTIndirectPage child, final int revision, final long pageKey, final HOTCommitNormalizer.Scratch scratch) {
    final int count = prepareCompatibleChild(parent, slot, child, scratch);
    if (count == 0) {
      return null;
    }
    int height = 1;
    for (int retained = 0; retained < count; retained++) {
      height = Math.max(height, heightOf(scratch.children[retained].getPage()) + 1);
    }
    return materializePreparedFold(revision, pageKey, count, height, scratch);
  }

  /** Compose into borrowed scratch; zero means refusal, before loading any clean boundary. */
  static int prepareCompatibleChild(final HOTIndirectPage parent, final int slot, final HOTIndirectPage child,
      final HOTCommitNormalizer.Scratch scratch) {
    Objects.requireNonNull(parent, "parent");
    Objects.requireNonNull(child, "child");
    Objects.requireNonNull(scratch, "scratch");
    Objects.checkIndex(slot, parent.getNumChildren());
    final int childCount = child.getNumChildren();
    final int count = parent.getNumChildren() + childCount - 1;
    if (childCount < 2 || count > HOTIndirectPage.MAX_NODE_ENTRIES) {
      return 0;
    }
    final int[] parentBits = scratch.parentBits;
    final int[] childBits = scratch.childBits;
    final int parentBitCount = parent.copyDiscriminativeBits(parentBits);
    final int childBitCount = child.copyDiscriminativeBits(childBits);
    final int[] parentPartials = parent.getPartialKeysRef();
    if (!isChildBelowParentPath(parentPartials, parent.getNumChildren(), slot, parentBitCount, scratch)) {
      return 0;
    }
    final int unionCount = mergeDiscriminativeBits(parentBitCount, childBitCount, scratch);
    if (unionCount == 0) {
      return 0;
    }
    final int[] bits = scratch.unionBits;
    final int firstByte = bits[0] >>> 3;
    final int lastByte = bits[unionCount - 1] >>> 3;
    if (!HOTIndirectPage.canNameDiscriminativeBytes(firstByte, lastByte)) {
      return 0; // MultiMask names a key byte by a u8 distance from its first one.
    }
    final int[] partials = scratch.partials;
    final PageReference[] children = scratch.children;
    int target = 0;
    for (int source = 0; source < parent.getNumChildren(); source++) {
      final int prefix = expandPartial(parentPartials[source], parentBits, parentBitCount, bits, unionCount);
      if (source == slot) {
        for (int c = 0; c < childCount; c++) {
          partials[target] = prefix | expandPartial(child.getPartialKey(c), childBits, childBitCount, bits, unionCount);
          children[target] = child.getChildReference(c);
          target++;
        }
      } else {
        partials[target] = prefix;
        children[target] = parent.getChildReference(source);
        target++;
      }
    }
    // Sparse masks may carry extra requirements below a path's branching decision. OR-ing the
    // prefix must not alias or reorder those entries: strict order preserves greatest-subset
    // priority, while each OR-ed partial matches exactly when both original partials match.
    for (int i = 1; i < count; i++) {
      if (Integer.compareUnsigned(partials[i - 1], partials[i]) >= 0) {
        return 0;
      }
    }
    scratch.unionBitCount = unionCount;
    return count;
  }

  /** Every decision above the selected slot must precede the child's first bit. */
  private static boolean isChildBelowParentPath(final int[] parentPartials, final int parentChildCount, final int slot,
      final int parentBitCount, final HOTCommitNormalizer.Scratch scratch) {
    final int[] parentBits = scratch.parentBits;
    final int[] childBits = scratch.childBits;
    int lo = 0;
    int hi = parentChildCount - 1;
    while (lo < hi) {
      final int splitBit = Integer.highestOneBit(parentPartials[lo] ^ parentPartials[hi]);
      final int column = parentBitCount - 1 - Integer.numberOfTrailingZeros(splitBit);
      if (childBits[0] <= parentBits[column]) {
        return false;
      }
      int mid = lo + 1;
      while ((parentPartials[mid] & splitBit) == 0) {
        mid++;
      }
      if (slot < mid) {
        hi = mid - 1;
      } else {
        lo = mid;
      }
    }
    return true;
  }

  /** Merge ordered mask columns into borrowed scratch; zero means the union exceeds 32 bits. */
  private static int mergeDiscriminativeBits(final int parentBitCount, final int childBitCount,
      final HOTCommitNormalizer.Scratch scratch) {
    final int[] parentBits = scratch.parentBits;
    final int[] childBits = scratch.childBits;
    int unionCount = parentBitCount;
    for (int childBit = 0; childBit < childBitCount; childBit++) {
      if (Arrays.binarySearch(parentBits, 0, parentBitCount, childBits[childBit]) < 0) {
        unionCount++;
      }
    }
    if (unionCount > Integer.SIZE) {
      return 0;
    }
    final int[] bits = scratch.unionBits;
    int pi = 0;
    int ci = 0;
    for (int i = 0; i < unionCount; i++) {
      final int pb = pi < parentBitCount
          ? parentBits[pi]
          : Integer.MAX_VALUE;
      final int cb = ci < childBitCount
          ? childBits[ci]
          : Integer.MAX_VALUE;
      bits[i] = Math.min(pb, cb);
      if (pb <= cb) {
        pi++;
      }
      if (cb <= pb) {
        ci++;
      }
    }
    return unionCount;
  }

  /** Materialize using the height captured while each retained child was resolved. */
  static HOTIndirectPage materializePreparedFold(final int revision, final long pageKey, final int count,
      final int height, final HOTCommitNormalizer.Scratch scratch) {
    return HOTIndirectPage.createFoldedNode(pageKey, revision, height, scratch.unionBits, scratch.unionBitCount,
        scratch.partials, scratch.children, count, scratch.shuffleIndices);
  }

  /** Preserve sparse path decisions when extending a compound node's mask. */
  private static int expandPartial(final int partial, final int[] oldBits, final int oldBitCount, final int[] newBits,
      final int newBitCount) {
    int result = 0;
    int next = 0;
    for (int old = 0; old < oldBitCount; old++) {
      while (newBits[next] < oldBits[old]) {
        next++;
      }
      if ((partial & (1 << (oldBitCount - 1 - old))) != 0) {
        result |= 1 << (newBitCount - 1 - next);
      }
    }
    return result;
  }

  /**
   * Materialize one exact complete flattened-BiNode child range as its own compressed subtree. Only
   * the parent block's reference/partial arrays are copied; descendant pages and entries stay
   * untouched. This is the extraction half of a bounded reference-only frontier splice.
   */
  static PageReference compressChildRange(final HOTIndirectPage node, final int fromInclusive, final int toExclusive,
      final int revision, final IndexType indexType, final LongSupplier pageKeyAllocator) {
    Objects.requireNonNull(node, "node");
    Objects.requireNonNull(pageKeyAllocator, "pageKeyAllocator");
    final int childCount = node.getNumChildren();
    Objects.checkFromToIndex(fromInclusive, toExclusive, childCount);
    if (toExclusive - fromInclusive < 2) {
      throw new IllegalArgumentException("a compressed child range must contain at least two entries");
    }
    final ChildRange exact = minimalBiNodeRangeContaining(node, fromInclusive, toExclusive - 1);
    if (exact.fromInclusive() != fromInclusive || exact.toExclusive() != toExclusive) {
      throw new IllegalArgumentException("children [" + fromInclusive + ", " + toExclusive
          + ") are not one complete flattened BiNode range; minimal complete range is [" + exact.fromInclusive() + ", "
          + exact.toExclusive() + ")");
    }
    final int count = toExclusive - fromInclusive;
    return compressHalf(sliceChildren(node, fromInclusive, count),
        Arrays.copyOfRange(node.getPartialKeysRef(), fromInclusive, toExclusive), discriminativeBits(node),
        node.getHeight(), revision, indexType, pageKeyAllocator);
  }

  /**
   * Re-encode a contiguous child slice while replacing (or removing) exactly one child.
   *
   * <p>
   * The replacement inherits the removed child's sparse partial. A persistent split of that child
   * only narrows its key range inside the same parent region, so retaining the sparse-path position
   * is exact. A {@code null} replacement removes the child; {@code null} is returned only when that
   * makes the requested slice empty. The source node and all retained descendants remain untouched.
   * </p>
   */
  static @Nullable PageReference compressChildSliceReplacing(final HOTIndirectPage node, final int fromInclusive,
      final int toExclusive, final int replacedChildIndex, final @Nullable PageReference replacement,
      final int revision, final IndexType indexType, final LongSupplier pageKeyAllocator) {
    Objects.requireNonNull(node, "node");
    Objects.requireNonNull(pageKeyAllocator, "pageKeyAllocator");
    Objects.checkFromToIndex(fromInclusive, toExclusive, node.getNumChildren());
    if (replacedChildIndex < fromInclusive || replacedChildIndex >= toExclusive) {
      throw new IndexOutOfBoundsException(
          "replacement child " + replacedChildIndex + " is outside slice [" + fromInclusive + ", " + toExclusive + ')');
    }

    final int outputCount = toExclusive - fromInclusive - (replacement == null
        ? 1
        : 0);
    if (outputCount == 0) {
      return null;
    }
    final PageReference[] children = new PageReference[outputCount];
    final int[] partials = new int[outputCount];
    final int[] sourcePartials = node.getPartialKeysRef();
    int target = 0;
    for (int source = fromInclusive; source < toExclusive; source++) {
      if (source == replacedChildIndex) {
        if (replacement != null) {
          children[target] = replacement;
          partials[target++] = sourcePartials[source];
        }
      } else {
        children[target] = node.getChildReference(source);
        partials[target++] = sourcePartials[source];
      }
    }
    dropCutAwayBranches(partials);
    return compressHalf(children, partials, discriminativeBits(node), node.getHeight(), revision, indexType,
        pageKeyAllocator);
  }

  /**
   * Clear the one-bits which the children of a suffix slice have from BiNodes the cut took apart: the
   * zero-side of such a BiNode lies in front of the slice, so the slice no longer branches there.
   *
   * <p>
   * The first child sits on the one-side of exactly the BiNodes whose zero-side is gone. Another
   * child shares those above the bit at which the two part, and only those; the bits below it are its
   * own path and stay. The first partial becomes zero (I4) and the order of the partials and the
   * route of every key of the slice are as before, because all keys below a cleared bit carry it.
   * </p>
   */
  private static void dropCutAwayBranches(final int[] partials) {
    final int first = partials[0];
    if (first == 0) {
      return; // a prefix of the node cuts no zero-side away
    }
    partials[0] = 0;
    for (int i = 1; i < partials.length; i++) {
      final int parting = Integer.highestOneBit(partials[i] ^ first);
      partials[i] &= ~(first & -(parting << 1));
    }
  }

  /**
   * Consolidate {@code node}'s leaf children — the thesis's <em>underflow</em> rule (§3.3.2) applied
   * with the leaf page treated as a {@code k}-constrained node: two sibling leaf pages whose combined
   * entry count is small enough are an underflow and are node-merged. The incremental insert leaves
   * the trie over-partitioned (a faithful leaf split at the key-set MSDB is uneven, freezing a small
   * half; a branch starts a single-entry leaf) — without consolidation the leaves drift to a fraction
   * of capacity.
   *
   * <p>
   * Greedily merges every adjacent BiNode-paired leaf-child pair whose union stays at or below
   * {@code targetMaxEntries}, repeating until none remain. Each merge is a
   * {@link #mergeBiNodePairedLeaves} (drops the joining discriminative bit). Only fires while the
   * node keeps &ge; 3 children, so the node never collapses to a lone leaf (which would drop a level
   * and stale ancestor heights).
   *
   * <p>
   * <b>Purity.</b> Allocates only new pages; never mutates {@code node}. Each merge replaces two leaf
   * pages with one. Original collapsed-child references are appended to {@code droppedLeavesOut} so
   * the caller can release their off-heap slots. A speculative merged leaf consumed by a later merge
   * is closed here instead: it has no transaction-log identity and therefore cannot be retired by
   * {@code releaseOrphanedHOTLeaves}. Leaves carrying side references are deliberately not merged;
   * copying only their key/value slots would orphan projection segments or referenced posting pages.
   *
   * <p>
   * <b>Leaf lifetime, and what the caller owes.</b> A child leaf is read through its swizzled page,
   * which the page cache may evict at any moment, so somebody has to hold every leaf this reads for
   * as long as it reads it. The work is split:
   *
   * <ul>
   * <li>This method holds the pair it inspects. Its eligibility test is already a read of both leaves
   * -- {@code segmentRefCount} throws once a frame is retired -- and the copy that follows reads
   * every entry, so the guards come first and are given back at the end of an attempt that skips the
   * pair. A pair that cannot be held is left for a later attempt rather than failing.</li>
   * <li><b>The caller must hold the node's direct leaf children</b> for the duration of this call, at
   * least every child the page cache can evict: a child with a durable key and no transaction-log
   * entry. The merge of a pair recompresses the parent, which resolves each surviving child's
   * reference again and asks {@code heightOf} for its height; a reference whose swizzle the cache
   * cleared meanwhile can no longer answer, and this method cannot recover from that because it has
   * no storage engine to resolve through. An assertion states the precondition where assertions are
   * enabled, which costs the production path nothing.</li>
   * </ul>
   *
   * <p>
   * The production caller satisfies it by construction, and not by accident:
   * {@code AbstractHOTIndexWriter.consolidateLeafParent} resolves every direct child through
   * {@code resolveHOTPageForTraversal} before calling this, which is the resolver that retains a
   * cache-backed leaf in the mutation's guard set -- as its own comment there says, resolution is
   * what holds such a leaf for the mutation. Those guards are released when the mutation ends, so
   * they span this whole call. Children the resolver does not guard are the ones that need no guard:
   * a leaf the transaction log serves, and a leaf the writer built and has not published.
   * </p>
   *
   * <p>
   * A standalone caller -- a test, or any future caller outside a mutation -- must do the same, and
   * it may not simply resolve them: it has to keep them held until this returns.
   * </p>
   *
   * @param droppedLeavesOut sink for every leaf reference this consolidation merged away
   * @return the consolidated node, or {@code node} itself when nothing was mergeable
   */
  public static HOTIndirectPage consolidateNodeLeaves(final HOTIndirectPage node, final int targetMaxEntries,
      final int revision, final IndexType indexType, final LongSupplier pageKeyAllocator,
      final List<PageReference> droppedLeavesOut) {
    return consolidateNodeLeaves(node, targetMaxEntries, revision, indexType, pageKeyAllocator, droppedLeavesOut,
        new HOTLeafPage[HOTIndirectPage.MAX_NODE_ENTRIES]);
  }

  /**
   * {@link #consolidateNodeLeaves(HOTIndirectPage, int, int, IndexType, LongSupplier, List)} on a
   * retained-leaf array the caller owns, for a caller that consolidates often enough to care: the
   * array is written within the call and every slot used for retention is cleared on success or
   * failure, so one instance serves every consolidation of a writer without allocating a retention
   * array per attempt. It must hold {@link HOTIndirectPage#MAX_NODE_ENTRIES} leaves.
   *
   * <p>
   * Only original leaf children enter retention. Unpublished replacements remain privately owned by
   * this call and are excluded at pair acquisition, so repeated merges cannot exhaust the
   * original-child bound or defer retirement of consumed replacements. Capacity is checked before
   * acquiring a guard, so an exhausted bound cannot leave a guard unrecorded.
   *
   * @param retentionScratch caller-owned space for the leaves this call holds; its contents are not
   *        read on entry, and slots used for retention are cleared on every exit
   */
  public static HOTIndirectPage consolidateNodeLeaves(final HOTIndirectPage node, final int targetMaxEntries,
      final int revision, final IndexType indexType, final LongSupplier pageKeyAllocator,
      final List<PageReference> droppedLeavesOut, final HOTLeafPage[] retentionScratch) {
    return consolidateNodeLeaves(node, targetMaxEntries, revision, indexType, pageKeyAllocator, droppedLeavesOut,
        retentionScratch, null);
  }

  /** Consolidation for a writer with an optional ordinary-slot byte limit. */
  static HOTIndirectPage consolidateNodeLeaves(final HOTIndirectPage node, final int targetMaxEntries,
      final int revision, final IndexType indexType, final LongSupplier pageKeyAllocator,
      final List<PageReference> droppedLeavesOut, final HOTLeafPage[] retentionScratch,
      final @Nullable LeafLimit leafLimit) {
    Objects.requireNonNull(node, "node");
    Objects.requireNonNull(retentionScratch, "retentionScratch");
    if (retentionScratch.length < HOTIndirectPage.MAX_NODE_ENTRIES) {
      throw new IllegalArgumentException(
          "retentionScratch holds " + retentionScratch.length + " leaves, needs " + HOTIndirectPage.MAX_NODE_ENTRIES);
    }
    Objects.requireNonNull(indexType, "indexType");
    Objects.requireNonNull(pageKeyAllocator, "pageKeyAllocator");
    Objects.requireNonNull(droppedLeavesOut, "droppedLeavesOut");
    HOTIndirectPage current = node;
    final HOTLeafPage[] retainedLeaves = retentionScratch;
    int retainedCount = 0;
    final PageReference[] ownedSpeculativeRefs = new PageReference[HOTIndirectPage.MAX_NODE_ENTRIES];
    final HOTLeafPage[] ownedSpeculativeLeaves = new HOTLeafPage[HOTIndirectPage.MAX_NODE_ENTRIES];
    int ownedSpeculativeCount = 0;
    final List<PageReference> droppedOriginalLeaves = new ArrayList<>(HOTIndirectPage.MAX_NODE_ENTRIES);
    HOTLeafPage pendingSpeculativeLeaf = null;
    try {
      Throwable consolidationFailure = null;
      try {
        if (node.getNumChildren() < 3) {
          return node;
        }
        boolean merged = true;
        while (merged && current.getNumChildren() >= 3) {
          merged = false;
          final boolean[] pairs = biNodePairs(current);
          for (int i = 0; i < pairs.length; i++) {
            final PageReference leftRef = current.getChildReference(i);
            final PageReference rightRef = current.getChildReference(i + 1);
            if (!pairs[i] || !(leftRef.getPage() instanceof HOTLeafPage left)
                || !(rightRef.getPage() instanceof HOTLeafPage right)) {
              continue;
            }
            // Hold the pair before anything reads it. The eligibility test below is already a read of
            // both leaves -- segmentRefCount throws once a frame is retired -- and the copy that
            // follows reads every entry. A leaf that cannot be held was evicted already, so the pair
            // is left for a later attempt.
            final int heldBeforePair = retainedCount;
            retainedCount = holdOriginalLeafOnce(retainedLeaves, retainedCount, left, ownedSpeculativeLeaves,
                ownedSpeculativeCount);
            if (retainedCount < 0) {
              retainedCount = heldBeforePair;
              continue;
            }
            final int afterLeft = retainedCount;
            retainedCount = holdOriginalLeafOnce(retainedLeaves, retainedCount, right, ownedSpeculativeLeaves,
                ownedSpeculativeCount);
            if (retainedCount < 0) {
              retainedCount = releaseConsolidationGuards(retainedLeaves, afterLeft, heldBeforePair, null);
              continue;
            }
            if (left.getEntryCount() + right.getEntryCount() > targetMaxEntries || left.segmentRefCount() != 0
                || right.segmentRefCount() != 0
                || (leafLimit != null && exceedsMergedLeafLimit(left, right, leafLimit))) {
              retainedCount = releaseConsolidationGuards(retainedLeaves, retainedCount, heldBeforePair, null);
              continue;
            }
            // The surviving children are the caller's to hold; see this method's contract. The
            // parent's recompression below resolves each of their references again, so a caller that
            // let one of them go leaves this with no height for a child that still exists. Stated as
            // an assertion rather than assumed: it costs the production path nothing, and a
            // standalone caller that breaks the contract learns where.
            assert survivingChildrenAreHeld(current, i) : "HOT consolidation requires its caller to hold every "
                + "direct leaf child of the node it consolidates; a cache-backed child of the node beside the "
                + "pair at slot " + i + " is unheld";
            final HOTLeafPage mergedLeaf = new HOTLeafPage(pageKeyAllocator.getAsLong(), revision, indexType);
            pendingSpeculativeLeaf = mergedLeaf;
            boolean fits = true;
            for (int e = 0; e < left.getEntryCount() && fits; e++) {
              fits = mergedLeaf.put(left.getKey(e), left.copyStoredValue(e));
            }
            for (int e = 0; e < right.getEntryCount() && fits; e++) {
              fits = mergedLeaf.put(right.getKey(e), right.copyStoredValue(e));
            }
            if (!fits) {
              mergedLeaf.close();
              pendingSpeculativeLeaf = null;
              retainedCount = releaseConsolidationGuards(retainedLeaves, retainedCount, heldBeforePair, null);
              CONSOLIDATION_PAIR_DID_NOT_FIT.incrementAndGet();
              continue;
            }

            final PageReference mergedNodeRef =
                mergeBiNodePairedLeaves(current, i, mergedLeaf, revision, indexType, pageKeyAllocator);
            final HOTIndirectPage next = (HOTIndirectPage) mergedNodeRef.getPage();
            final PageReference mergedLeafRef = next.getChildReference(i);
            if (mergedLeafRef == null || mergedLeafRef.getPage() != mergedLeaf) {
              final IllegalStateException failure = new IllegalStateException(
                  "HOT leaf consolidation lost ownership of its fresh replacement at slot " + i);
              throw failure;
            }

            // Record the new leaf before retiring its inputs. If a close unexpectedly fails, the
            // outer catch owns and retires every unpublished replacement, including this one.
            ownedSpeculativeRefs[ownedSpeculativeCount] = mergedLeafRef;
            ownedSpeculativeLeaves[ownedSpeculativeCount++] = mergedLeaf;
            pendingSpeculativeLeaf = null;
            retireConsolidationInput(leftRef, droppedOriginalLeaves, ownedSpeculativeRefs, ownedSpeculativeLeaves,
                ownedSpeculativeCount);
            retireConsolidationInput(rightRef, droppedOriginalLeaves, ownedSpeculativeRefs, ownedSpeculativeLeaves,
                ownedSpeculativeCount);
            current = next;
            merged = true;
            break;
          }
        }
      } catch (final RuntimeException | Error failure) {
        consolidationFailure = failure;
        throw failure;
      } finally {
        releaseConsolidationGuards(retainedLeaves, retainedCount, consolidationFailure);
      }
      droppedLeavesOut.addAll(droppedOriginalLeaves);
      return current;
    } catch (final RuntimeException | Error failure) {
      if (pendingSpeculativeLeaf != null) {
        closeConsolidationLeaf(pendingSpeculativeLeaf, failure);
      }
      for (int i = 0; i < ownedSpeculativeCount; i++) {
        final HOTLeafPage ownedLeaf = ownedSpeculativeLeaves[i];
        if (ownedLeaf != null) {
          closeConsolidationLeaf(ownedLeaf, failure);
        }
      }
      throw failure;
    }
  }

  /** The union is sorted, so its prefix is the prefix of its two extreme keys. */
  private static boolean exceedsMergedLeafLimit(final HOTLeafPage left, final HOTLeafPage right,
      final LeafLimit limit) {
    final byte[] first = (left.getEntryCount() == 0
        ? right
        : left).getFirstKey();
    final byte[] last = (right.getEntryCount() == 0
        ? left
        : right).getLastKey();
    final int mismatch = Arrays.mismatch(first, last);
    final int shared = mismatch < 0
        ? first.length
        : mismatch;
    return ordinarySizeWithPrefix(left, shared) + ordinarySizeWithPrefix(right, shared) > limit.bytes(first, shared);
  }

  /** Live ordinary slots only, with each suffix adjusted to the union's prefix. */
  private static long ordinarySizeWithPrefix(final HOTLeafPage leaf, final int shared) {
    final int count = leaf.getEntryCount();
    long size = (long) (leaf.getCommonPrefixLen() - shared) * count;
    for (int entry = 0; entry < count; entry++) {
      size += leaf.getSlotSize(entry);
    }
    return size;
  }

  private static void releaseConsolidationGuards(final HOTLeafPage[] leaves, final int count,
      final @Nullable Throwable failure) {
    releaseConsolidationGuards(leaves, count, 0, failure);
  }

  /**
   * Release and clear the guards this call holds above {@code floor}, and answer the count that is
   * left. A declined or ineligible attempt releases only the guards it added, with {@code floor}
   * marking where that attempt began. Guards retained by successful merges survive later attempts and
   * are released together at call exit, when {@code floor} is zero.
   */
  private static int releaseConsolidationGuards(final HOTLeafPage[] leaves, final int count, final int floor,
      final @Nullable Throwable failure) {
    Throwable primary = failure;
    for (int i = count - 1; i >= floor; i--) {
      final HOTLeafPage leaf = leaves[i];
      leaves[i] = null; // the array outlives the call; never leave it pointing at a released leaf
      try {
        leaf.releaseGuard();
      } catch (final RuntimeException | Error releaseFailure) {
        if (primary == null) {
          primary = releaseFailure;
        } else {
          addSuppressedSafely(primary, releaseFailure);
        }
      }
    }
    if (failure == null) {
      if (primary instanceof RuntimeException runtimeFailure) {
        throw runtimeFailure;
      }
      if (primary instanceof Error error) {
        throw error;
      }
    }
    return floor;
  }

  /**
   * Take one guard on an original {@code leaf} unless this call already holds it, and answer the new
   * held count, or {@code -1} when the leaf is already gone. Private replacements need no guard (see
   * {@link #consolidateNodeLeaves}). One guard per original leaf however often the passes meet it
   * again: a leaf held by an earlier merge of this same call must not be counted, or its guard would
   * be released while the walk still needs it. The held set is one node's children, so the scan is
   * short and goes newest first, where a repeat usually is.
   */
  private static int holdOriginalLeafOnce(final HOTLeafPage[] leaves, final int count, final HOTLeafPage leaf,
      final HOTLeafPage[] ownedSpeculativeLeaves, final int ownedSpeculativeCount) {
    for (int remaining = ownedSpeculativeCount; remaining > 0;) {
      if (ownedSpeculativeLeaves[--remaining] == leaf) {
        return count;
      }
    }
    for (int remaining = count; remaining > 0;) {
      if (leaves[--remaining] == leaf) {
        return count;
      }
    }
    Objects.checkIndex(count, leaves.length);
    if (!leaf.acquireGuard()) {
      return -1;
    }
    leaves[count] = leaf;
    return count + 1;
  }

  /**
   * Whether every surviving leaf child of {@code node} -- every one but the pair at {@code leftIndex}
   * -- is held by somebody: the assertion that states this method's precondition.
   *
   * <p>
   * Only a child the page cache can take away needs a guard. One the transaction log serves and one
   * that was never published cannot be evicted under the call, and are exactly the children
   * {@code AbstractHOTIndexWriter}'s resolver does not guard either, so they are exempt here as well.
   * A child with a durable key and no log entry is the cache's, and must be held.
   * </p>
   */
  private static boolean survivingChildrenAreHeld(final HOTIndirectPage node, final int leftIndex) {
    for (int i = 0; i < node.getNumChildren(); i++) {
      if (i == leftIndex || i == leftIndex + 1) {
        continue;
      }
      final PageReference childRef = node.getChildReference(i);
      if (childRef == null || !(childRef.getPage() instanceof HOTLeafPage leaf)) {
        continue;
      }
      if (childRef.getKey() >= 0 && childRef.getLogKey() < 0 && leaf.getGuardCount() == 0) {
        return false;
      }
    }
    return true;
  }

  private static void retireConsolidationInput(final PageReference inputRef,
      final List<PageReference> droppedOriginalLeaves, final PageReference[] ownedSpeculativeRefs,
      final HOTLeafPage[] ownedSpeculativeLeaves, final int ownedSpeculativeCount) {
    for (int i = 0; i < ownedSpeculativeCount; i++) {
      if (ownedSpeculativeRefs[i] == inputRef) {
        final HOTLeafPage leaf = ownedSpeculativeLeaves[i];
        if (leaf != null) {
          leaf.close();
          ownedSpeculativeRefs[i] = null;
          ownedSpeculativeLeaves[i] = null;
        }
        return;
      }
    }
    droppedOriginalLeaves.add(inputRef);
  }

  private static void closeConsolidationLeaf(final HOTLeafPage leaf, final Throwable failure) {
    try {
      leaf.close();
    } catch (final RuntimeException | Error cleanupFailure) {
      addSuppressedSafely(failure, cleanupFailure);
    }
  }

  /**
   * Integrate a {@link BiNode} into a not-full compound node — Binna's {@code addEntry}
   * ({@code HOTSingleThreadedNode.hpp:415}). The {@code biNode} is the split of {@code node}'s child
   * at {@code affectedChildIndex} (a leaf-page split, or a child compound-node split whose height
   * matches {@code node}'s level): that one child slot is replaced by the biNode's two children —
   * {@code biNode.left} into the old slot, {@code biNode.right} into a fresh slot right after it —
   * and {@code biNode.discriminativeBitIndex} is folded in as a new discriminative bit.
   *
   * <p>
   * {@code biNode.discriminativeBitIndex} is always genuinely new to {@code node}: every child of
   * {@code node} is a complete {@code R(S)}-subtree, so its keys are constant on every one of
   * {@code node}'s disc bits (I5); a split bit is by definition a bit on which that subtree's keys
   * <em>differ</em>, hence disjoint from {@code node}'s disc-bit set. Adding it keeps the trie
   * condition: it is less significant than {@code node.MSB} and more significant than the biNode's
   * two subtrees' bits.
   *
   * <p>
   * <b>Purity.</b> Returns a fresh compound node; never mutates {@code node} or the biNode.
   *
   * @param node the not-full compound node to integrate into (&lt; 32 children)
   * @param biNode the split result to fold in
   * @param affectedChildIndex the slot of {@code node} whose child {@code biNode} split
   * @param revision the revision stamped onto the created page
   * @param pageKeyAllocator supplier of a fresh persistent page key
   * @return a fresh compound node with one more child and one more discriminative bit
   */
  public static HOTIndirectPage addEntry(final HOTIndirectPage node, final BiNode biNode, final int affectedChildIndex,
      final int revision, final IndexType indexType, final LongSupplier pageKeyAllocator) {
    Objects.requireNonNull(node, "node");
    Objects.requireNonNull(biNode, "biNode");
    Objects.requireNonNull(pageKeyAllocator, "pageKeyAllocator");
    final int n = node.getNumChildren();
    Objects.checkIndex(affectedChildIndex, n);
    if (n >= HOTIndirectPage.MAX_NODE_ENTRIES) {
      throw new IllegalArgumentException("node is full (" + n + " children) — the caller must split it, not addEntry");
    }
    final int[] discBits = discriminativeBits(node);
    final int m = discBits.length;
    final int beta = biNode.discriminativeBitIndex();
    final int found = Arrays.binarySearch(discBits, beta);
    if (found >= 0) {
      throw new IllegalArgumentException(
          "split bit " + beta + " is already a discriminative bit of the node — not a valid integration");
    }
    final int betaColumn = -found - 1; // beta's index in the new (m+1)-bit disc-bit set
    final int[] newDiscBits = new int[m + 1];
    System.arraycopy(discBits, 0, newDiscBits, 0, betaColumn);
    newDiscBits[betaColumn] = beta;
    System.arraycopy(discBits, betaColumn, newDiscBits, betaColumn + 1, m - betaColumn);

    final int[] oldPartials = node.getPartialKeysRef();
    final PageReference[] newChildren = new PageReference[n + 1];
    final int[] newPartials = new int[n + 1];
    for (int j = 0; j < n + 1; j++) {
      final int oldIndex;
      final int betaValue;
      if (j < affectedChildIndex) {
        oldIndex = j;
        betaValue = 0;
      } else if (j == affectedChildIndex) {
        oldIndex = affectedChildIndex; // biNode.left — the beta = 0 side
        betaValue = 0;
        newChildren[j] = biNode.left();
      } else if (j == affectedChildIndex + 1) {
        oldIndex = affectedChildIndex; // biNode.right — the beta = 1 side
        betaValue = 1;
        newChildren[j] = biNode.right();
      } else {
        oldIndex = j - 1;
        betaValue = 0;
      }
      if (newChildren[j] == null) {
        newChildren[j] = node.getChildReference(oldIndex);
      }
      // The upper half leaves the slot's branches below beta; see upperHalfPartial.
      final int inherited = betaValue == 0
          ? oldPartials[oldIndex]
          : oldPartials[oldIndex] & -(1 << (m - betaColumn));
      newPartials[j] = reencodeWithNewBit(inherited, m, betaColumn, betaValue);
    }
    final int maxChildHeight = heightOfTallest(newChildren, node.getHeight());
    return HOTBulkBuilder.assembleIndirect(newDiscBits, newPartials, newChildren, maxChildHeight + 1, revision,
        indexType, pageKeyAllocator);
  }

  /**
   * Read-only predicate: would {@link #mergeBiNodeAtExistingDiscBit} (not-full case) or
   * {@link #splitIndirectWithSlotReplaceAndInsertion} (full case) succeed for a BiNode whose β is
   * already a discriminative bit of {@code node} at slot {@code affectedChildIndex}?
   *
   * <p>
   * Returns {@code false} for the three un-mergeable corners — (1) the affected slot's β-column is 1
   * (not the expected off-path-straddle orientation), (2) the flipped straddle partial
   * {@code oldPartial ^ β-bit} already occupies another slot (C2 collision), (3) a sibling's partial
   * sorts between the slot and that straddle partial, so the two halves of one key range would not be
   * neighbours ({@link #landsBesideSlot}). Callers use this to fall back *before* attempting the
   * fold, so the fold primitives never throw on these corners. Allocates nothing.
   *
   * @param node the compound node the BiNode folds into
   * @param beta the BiNode's discriminative bit (must be a disc bit of {@code node})
   * @param affectedChildIndex the slot whose child the BiNode split
   * @return {@code true} iff the fold would succeed
   */
  public static boolean canMergeBiNodeAtExistingDiscBit(final HOTIndirectPage node, final int beta,
      final int affectedChildIndex) {
    final int[] discBits = discriminativeBits(node);
    final int column = Arrays.binarySearch(discBits, beta);
    if (column < 0) {
      return false; // β not a disc bit — shouldn't be asked
    }
    final int m = discBits.length;
    final int columnBit = 1 << (m - 1 - column);
    final int[] partials = node.getPartialKeysRef();
    final int oldPartial = partials[affectedChildIndex];
    if ((oldPartial & columnBit) != 0) {
      return false; // v == 1: unexpected straddle orientation
    }
    final int straddlePartial = oldPartial ^ columnBit;
    final int n = node.getNumChildren();
    for (int i = 0; i < n; i++) {
      if (i != affectedChildIndex && partials[i] == straddlePartial) {
        return false; // C2 collision on the flipped partial
      }
    }
    if (!landsBesideSlot(partials, n, affectedChildIndex, straddlePartial)) {
      EXISTING_BIT_FOLD_NOT_ADJACENT.incrementAndGet();
      return false; // a sibling would sort between the two halves of one key range
    }
    return true;
  }

  /**
   * The partial of the upper half when the child under {@code slotPartial} is split at a bit the node
   * has already, whose column has the weight {@code betaWeight}.
   *
   * <p>
   * The slot can have one-bits below that column: the child's keys then differ at a bit more
   * significant than the branch which parts it from its neighbour in front. The writer's
   * keysInFrontHaveZeroAt guard proves that neighbour is below the split bit, as is the lower half
   * beside it. The upper half is not. It parts from both at the split bit and has no branch below it
   * yet, so it must not carry their bits. A bit left there routes a key which parts from the half
   * later to the half instead of to the key's own leaf.
   * </p>
   */
  static int upperHalfPartial(final int slotPartial, final int betaWeight) {
    return slotPartial & -(betaWeight << 1) | betaWeight;
  }

  /**
   * Whether folding a split of the child at {@code slot} on {@code beta}, a bit {@code node} does not
   * discriminate on yet, keeps the node's partials ascending. {@link #addEntry} gives every other
   * child a zero in the new column and the β=1 half the slot's own partial with that column set, so
   * the half sorts before the next sibling only if that sibling already differs from the slot at a
   * column more significant than β's. Where the block tells the two apart only by a bit below β — a
   * leaf whose keys span β next to a sibling that is all on β's one side — the fold would publish the
   * half past its sibling (I7, and the sibling's partial would then claim β=0 against its keys).
   *
   * @param node the node the split would be folded into
   * @param slot the child whose split is being folded
   * @param beta the split bit, not a discriminative bit of {@code node}
   * @return {@code true} iff the β=1 half lands immediately after {@code slot}
   */
  public static boolean freshBitLandsBesideSlot(final HOTIndirectPage node, final int slot, final int beta) {
    final int n = node.getNumChildren();
    if (slot + 1 >= n) {
      return true; // no sibling after the slot: the half becomes the node's last child
    }
    final int[] discBits = discriminativeBits(node);
    final int[] partials = node.getPartialKeysRef();
    final int differing = partials[slot] ^ partials[slot + 1];
    if (differing == 0) {
      return false; // duplicate partials are never canonical; let the frontier rebuild the block
    }
    final int highestDifferingColumn = discBits.length - 1 - (31 - Integer.numberOfLeadingZeros(differing));
    if (discBits[highestDifferingColumn] < beta) {
      return true; // the sibling already parts from the slot above beta
    }
    FRESH_BIT_FOLD_NOT_ADJACENT.incrementAndGet();
    return false;
  }

  /**
   * Whether a child inserted at {@code insertedPartial} becomes the immediate neighbour of
   * {@code slot} in ascending partial order (I7), i.e. no other child's partial lies strictly between
   * the two.
   *
   * <p>
   * This is the exact applicability condition of folding a split child at a bit the node's mask
   * already holds. Both halves come out of the one key range {@code slot} covered, and every later
   * sibling's keys sort after that whole range (I12). A sibling whose partial falls between the two
   * therefore ends up <em>between the halves</em>: the children are no longer ordered by first key
   * (I8), and every key of that sibling carrying the fold bit now subset-matches the inserted partial
   * at a higher slot and is routed away from its own leaf. Such a sibling exists because the fold bit
   * was off-path for it — its zero column says nothing about its keys. With no partial in between,
   * the inserted child takes the position right after (or before) the slot, where its keys belong,
   * and no existing key is routed elsewhere: a key routed to an earlier slot either equals that
   * slot's partial, which still wins, or did not match {@code slot}'s partial and so cannot match a
   * superset of it; a key routed to a later slot still finds that slot, which wins by index.
   */
  private static boolean landsBesideSlot(final int[] partials, final int n, final int slot, final int insertedPartial) {
    if (insertedPartial > partials[slot]) {
      return slot + 1 == n || partials[slot + 1] >= insertedPartial;
    }
    return slot == 0 || partials[slot - 1] <= insertedPartial;
  }

  /**
   * Integrate-time analog of {@link #addEntry} for the case where {@code biNode.β} is already a
   * discriminative bit of {@code node} — Sirix's multi-value-leaf adaptation produces this
   * cross-level mask overlap when ancestors accumulate disc bits via {@code addEntry}'s zero-fill
   * convention. In a canonical Binna HOT this cannot happen (Theorem II(d)); in Sirix it does, and is
   * the structural cost paid by adapting HOT to disk-page-sized leaves.
   *
   * <p>
   * Operation: {@code node}'s slot at {@code affectedChildIndex} encoded the original (pre-split)
   * child with β-value {@code v = bit-at-column-c(oldPartial)}. After splitting the original child at
   * β, one half ({@code canonicalHalf}) matches {@code v} and replaces the slot's child reference;
   * the other half ({@code straddleHalf}) was off-path-straddled at the slot — it now gets its own
   * slot at partial {@code oldPartial XOR β-column-bit}. Net effect: one slot replaced, one new slot
   * inserted. Mask unchanged.
   *
   * <p>
   * <b>Precondition.</b> {@code node.getNumChildren() + 1 ≤ MAX_NODE_ENTRIES} (= not full);
   * {@code β ∈ discriminativeBits(node)}; the flipped-column partial must not collide with any other
   * existing slot (C2 collision) and must land beside the affected slot ({@link #landsBesideSlot}).
   *
   * <p>
   * <b>Purity.</b> Returns a fresh compound node; never mutates {@code node} or the biNode.
   *
   * @param node the not-full compound node to integrate into
   * @param biNode the split result to fold in
   * @param affectedChildIndex the slot of {@code node} whose child {@code biNode} split
   * @param revision the revision stamped onto the created page
   * @param pageKeyAllocator supplier of a fresh persistent page key
   * @return a fresh compound node with one more child; mask unchanged
   * @throws IllegalArgumentException if β is not in {@code node}'s mask, or the flipped-column
   *         partial collides with an existing slot's partial or would not land beside the affected
   *         slot
   */
  public static HOTIndirectPage mergeBiNodeAtExistingDiscBit(final HOTIndirectPage node, final BiNode biNode,
      final int affectedChildIndex, final int revision, final IndexType indexType,
      final LongSupplier pageKeyAllocator) {
    Objects.requireNonNull(node, "node");
    Objects.requireNonNull(biNode, "biNode");
    Objects.requireNonNull(pageKeyAllocator, "pageKeyAllocator");
    final int n = node.getNumChildren();
    Objects.checkIndex(affectedChildIndex, n);
    if (n >= HOTIndirectPage.MAX_NODE_ENTRIES) {
      throw new IllegalArgumentException(
          "node is full (" + n + " children) — caller must split, not mergeBiNodeAtExistingDiscBit");
    }
    final int[] discBits = discriminativeBits(node);
    final int m = discBits.length;
    final int beta = biNode.discriminativeBitIndex();
    final int column = Arrays.binarySearch(discBits, beta);
    if (column < 0) {
      throw new IllegalArgumentException("split bit " + beta + " is NOT a discriminative bit of "
          + "the node — caller should use addEntry, not mergeBiNodeAtExistingDiscBit");
    }
    final int columnBit = 1 << (m - 1 - column);

    final int[] oldPartials = node.getPartialKeysRef();
    final int oldPartial = oldPartials[affectedChildIndex];

    // v is always 0 in the cross-level-overlap scenario: the overlap arises precisely because
    // β was added to node's mask by an addEntry whose zero-fill set the (then non-affected)
    // child's β-column to 0 even though its content straddles β. So node's slot at
    // affectedChildIndex encodes β=0 while the original child's content has both β values.
    // splitIndirect puts the β=0 keys (incl. the original child's firstKey, since β = child.MSB)
    // in biNode.left, so canonicalHalf=biNode.left keeps oldPartial (firstKey PEXT matches), and
    // the β=1 straddle half gets upperHalfPartial — exactly addChildAtCombination's comboPartial.
    // canMergeBiNodeAtExistingDiscBit declines v==1; the assertion documents the invariant.
    assert (oldPartial & columnBit) == 0
        : "cross-level-overlap merge expected β-column=0 at the straddled slot, got v=1 " + "(affectedChildIndex="
            + affectedChildIndex + " oldPartial=0x" + Integer.toHexString(oldPartial) + " beta=" + beta + ")";

    final PageReference canonicalHalf = biNode.left();
    final PageReference straddleHalf = biNode.right();
    final int straddlePartial = oldPartial ^ columnBit;

    // C2 pre-check: the straddle's flipped partial must not collide with any other slot's
    // partial (the affectedChildIndex slot itself keeps its partial, so we skip it).
    for (int i = 0; i < n; i++) {
      if (i == affectedChildIndex)
        continue;
      if (oldPartials[i] == straddlePartial) {
        throw new IllegalArgumentException("straddle partial 0x" + Integer.toHexString(straddlePartial)
            + " collides with existing slot " + i + " — C2 collision");
      }
    }
    if (!landsBesideSlot(oldPartials, n, affectedChildIndex, straddlePartial)) {
      throw new IllegalArgumentException("straddle partial 0x" + Integer.toHexString(straddlePartial)
          + " would not land beside slot " + affectedChildIndex + " (partial 0x" + Integer.toHexString(oldPartial)
          + ") — a sibling sorts between the two halves of the split child");
    }

    // No partial lies between the slot's and straddlePartial, which is the larger of the two, so the
    // upper half comes right behind the slot (I7).
    final int upperSlot = affectedChildIndex + 1;
    final int[] newPartials = new int[n + 1];
    System.arraycopy(oldPartials, 0, newPartials, 0, upperSlot);
    newPartials[upperSlot] = upperHalfPartial(oldPartial, columnBit);
    System.arraycopy(oldPartials, upperSlot, newPartials, upperSlot + 1, n - upperSlot);

    final PageReference[] newChildren = new PageReference[n + 1];
    for (int i = 0; i < n; i++) {
      newChildren[i < upperSlot
          ? i
          : i + 1] = node.getChildReference(i);
    }
    newChildren[affectedChildIndex] = canonicalHalf;
    newChildren[upperSlot] = straddleHalf;
    final int maxChildHeight = heightOfTallest(newChildren, node.getHeight());

    return HOTBulkBuilder.assembleIndirect(discBits, newPartials, newChildren, maxChildHeight + 1, revision, indexType,
        pageKeyAllocator);
  }

  /**
   * Re-encode a partial key when a new discriminative bit is inserted at column {@code betaColumn}.
   * The old key spans {@code m} columns; the result spans {@code m + 1}, with the old columns shifted
   * past {@code betaColumn} and the new column set to {@code betaValue}. Both encodings are MSB-first
   * (column 0 = most significant).
   */
  private static int reencodeWithNewBit(final int oldPartial, final int m, final int betaColumn, final int betaValue) {
    final int m2 = m + 1;
    int p = 0;
    for (int k = 0; k < m; k++) {
      if ((oldPartial & (1 << (m - 1 - k))) != 0) {
        final int newColumn = k < betaColumn
            ? k
            : k + 1;
        p |= 1 << (m2 - 1 - newColumn);
      }
    }
    if (betaValue != 0) {
      p |= 1 << (m2 - 1 - betaColumn);
    }
    return p;
  }

  /**
   * The post-analysis of HOT's approximate insert descent — Binna's {@code getInsertInformation}
   * ({@code HOTSingleThreadedNode.hpp:383}). For the node a branch insert stopped at, the child slot
   * {@code entryIndex} the descent took, and the mismatch bit {@code beta}, it reports whether
   * {@code beta} is already a discriminative bit of the node and the extent of the affected subtree.
   *
   * @param betaIsDiscBit {@code true} iff {@code beta} is already a discriminative bit of the node —
   *        the descent misrouted and the key must re-route, not branch
   * @param affectedCount number of the node's children {@code beta}'s new BiNode roots — the
   *        contiguous run sharing {@code entryIndex}'s above-{@code beta} prefix
   * @param firstAffected the lowest child index of that run
   * @param subtreePrefix {@code partials[entryIndex]} masked to the columns more significant than
   *        {@code beta} — the partial the new key's leaf inherits
   */
  public record InsertInfo(boolean betaIsDiscBit, int affectedCount, int firstAffected, int subtreePrefix) {
  }

  /**
   * Compute the {@link InsertInfo} for a branch insert — Binna's {@code getInsertInformation}.
   * {@code prefixBits} are the partial-key columns whose discriminative bit is more significant than
   * {@code beta} (Binna's {@code getPrefixBitsMask}); the affected subtree is the children whose
   * partial agrees with {@code entryIndex}'s on those columns (Binna's {@code getAffectedSubtreeMask}
   * = {@code (partial & prefixBits) == subtreePrefix}). Children are in ascending partial-key order
   * (I7) and share a prefix, so the affected set is a contiguous run.
   */
  static InsertInfo getInsertInformation(final HOTIndirectPage node, final int entryIndex, final int beta) {
    final int[] discBits = discriminativeBits(node);
    final int m = discBits.length;
    final int[] partials = node.getPartialKeysRef();
    int prefixBits = 0;
    boolean betaIsDiscBit = false;
    for (int k = 0; k < m; k++) {
      if (discBits[k] < beta) {
        prefixBits |= 1 << (m - 1 - k); // column k carries weight 1 << (m - 1 - k)
      } else if (discBits[k] == beta) {
        betaIsDiscBit = true;
      }
    }
    final int subtreePrefix = partials[entryIndex] & prefixBits;
    final int n = node.getNumChildren();
    int count = 0;
    int first = -1;
    for (int i = 0; i < n; i++) {
      if ((partials[i] & prefixBits) == subtreePrefix) {
        if (first < 0) {
          first = i;
        }
        count++;
      }
    }
    return new InsertInfo(betaIsDiscBit, count, first, subtreePrefix);
  }

  /**
   * Fold a new discriminative bit {@code beta} and a new child into a not-full compound node —
   * Binna's {@code insertNewValue} / {@code addEntry}-with-{@code InsertInformation}. The new BiNode
   * on {@code beta} roots the affected subtree {@code [firstAffected, firstAffected +
   * affectedCount)}: those children move to {@code beta}'s {@code 1 - newChildBetaValue} side
   * (keeping their full partials), and {@code newChildRef} becomes the lone child on {@code beta}'s
   * {@code newChildBetaValue} side.
   *
   * <p>
   * Unlike {@link #addEntry} (which splits one child slot — correct only when both halves inherit
   * that slot's full partial, e.g. a leaf-page overflow), the new child here inherits only
   * {@code subtreePrefix} — the affected subtree's prefix above {@code beta} — so its partial bits
   * <em>below</em> {@code beta} are zero. A branch key agrees with the affected subtree only above
   * {@code beta}; copying the slot's lower bits would misplace it.
   *
   * <p>
   * <b>Purity.</b> Returns a fresh compound node; never mutates {@code node}. Requires {@code node}
   * to be not full (its child count + 1 &le; {@link HOTIndirectPage#MAX_NODE_ENTRIES}) and
   * {@code beta} to not already be a discriminative bit of {@code node}.
   *
   * @param node the not-full compound node {@code beta} joins
   * @param beta the new discriminative bit (absolute, MSB-first)
   * @param newChildBetaValue the new key's value at {@code beta} (0 or 1)
   * @param firstAffected the affected subtree's first child index ({@link InsertInfo})
   * @param affectedCount the affected subtree's size ({@link InsertInfo})
   * @param subtreePrefix the affected subtree's above-{@code beta} prefix ({@link InsertInfo})
   * @param newChildRef the new child (the branch key's single-entry leaf)
   * @param height the assembled node's height ({@code node}'s height — adding a leaf child never
   *        raises it)
   * @param revision the revision stamped onto the created page
   * @param pageKeyAllocator supplier of a fresh persistent page key
   * @return a fresh compound node with one more child and {@code beta} as a new disc bit
   */
  public static HOTIndirectPage addEntryWithInsertInfo(final HOTIndirectPage node, final int beta,
      final int newChildBetaValue, final int firstAffected, final int affectedCount, final int subtreePrefix,
      final PageReference newChildRef, final int height, final int revision, final IndexType indexType,
      final LongSupplier pageKeyAllocator) {
    Objects.requireNonNull(node, "node");
    Objects.requireNonNull(newChildRef, "newChildRef");
    final int[] discBits = discriminativeBits(node);
    final int m = discBits.length;
    final int found = Arrays.binarySearch(discBits, beta);
    if (found >= 0) {
      throw new IllegalArgumentException("split bit " + beta + " is already a discriminative bit of the node");
    }
    final int betaColumn = -found - 1;
    final int[] newDiscBits = new int[m + 1];
    System.arraycopy(discBits, 0, newDiscBits, 0, betaColumn);
    newDiscBits[betaColumn] = beta;
    System.arraycopy(discBits, betaColumn, newDiscBits, betaColumn + 1, m - betaColumn);

    final int[] oldPartials = node.getPartialKeysRef();
    final int n = node.getNumChildren();
    final int affectedBetaValue = 1 - newChildBetaValue;

    final PageReference[] newChildren = new PageReference[n + 1];
    final int[] newPartials = new int[n + 1];
    // Children before the affected subtree — unchanged, beta column 0 (beta is not on their path).
    for (int i = 0; i < firstAffected; i++) {
      newChildren[i] = node.getChildReference(i);
      newPartials[i] = reencodeWithNewBit(oldPartials[i], m, betaColumn, 0);
    }
    // The group [firstAffected, firstAffected + affectedCount]: the affected subtree on beta's
    // 1 - newChildBetaValue side, the new child alone on the newChildBetaValue side. The beta = 0
    // side sorts first.
    final int newChildSlot = newChildBetaValue == 0
        ? firstAffected
        : firstAffected + affectedCount;
    final int affectedStart = newChildBetaValue == 0
        ? firstAffected + 1
        : firstAffected;
    newChildren[newChildSlot] = newChildRef;
    newPartials[newChildSlot] = reencodeWithNewBit(subtreePrefix, m, betaColumn, newChildBetaValue);
    for (int a = 0; a < affectedCount; a++) {
      newChildren[affectedStart + a] = node.getChildReference(firstAffected + a);
      newPartials[affectedStart + a] =
          reencodeWithNewBit(oldPartials[firstAffected + a], m, betaColumn, affectedBetaValue);
    }
    // Children after the affected subtree — unchanged, beta column 0.
    for (int i = firstAffected + affectedCount; i < n; i++) {
      newChildren[i + 1] = node.getChildReference(i);
      newPartials[i + 1] = reencodeWithNewBit(oldPartials[i], m, betaColumn, 0);
    }
    return HOTBulkBuilder.assembleIndirect(newDiscBits, newPartials, newChildren, height, revision, indexType,
        pageKeyAllocator);
  }

  /**
   * Add a child for a new combination of {@code node}'s <em>existing</em> discriminative bits —
   * Binna's {@code addEntry} for the case where the mismatch bit is already a discriminative bit
   * ({@code DiscriminativeBitsRepresentation.insert} is a no-op — no bit is added, only an entry).
   *
   * <p>
   * {@code sparsePartialKey} is the new child's sparse-path partial: the discriminative-bit pattern
   * on the path from {@code node}'s flattened binary trie root to the new child, with every off-path
   * (more specific) bit zero — a fresh single-entry leaf is its own subtree root. The discriminative
   * bits, the mask, and every other child's stored partial are unchanged; the new child slots in at
   * {@code sparsePartialKey}'s ascending position (I7).
   *
   * <p>
   * <b>Purity.</b> Returns a fresh compound node; never mutates {@code node}. Requires {@code node}
   * to be not full and {@code sparsePartialKey} to not already be a child partial.
   *
   * @param node the not-full compound node the key branches at
   * @param sparsePartialKey the new child's sparse-path partial key
   * @param newChildRef the new child (the branch key's single-entry leaf)
   * @param height the assembled node's height ({@code node}'s height — adding a leaf child never
   *        raises it)
   * @param revision the revision stamped onto the created page
   * @param pageKeyAllocator supplier of a fresh persistent page key
   * @return a fresh compound node with one more child, same discriminative bits
   */
  public static HOTIndirectPage addChildAtCombination(final HOTIndirectPage node, final int sparsePartialKey,
      final PageReference newChildRef, final int height, final int revision, final IndexType indexType,
      final LongSupplier pageKeyAllocator) {
    Objects.requireNonNull(node, "node");
    Objects.requireNonNull(newChildRef, "newChildRef");
    final int[] discBits = discriminativeBits(node);
    final int[] oldPartials = node.getPartialKeysRef();
    final PageReference[] oldChildren = childReferences(node);
    final int n = oldChildren.length;
    // Children are in ascending partial-key order (I7); find sparsePartialKey's insertion point.
    int pos = 0;
    while (pos < n && oldPartials[pos] < sparsePartialKey) {
      pos++;
    }
    if (pos < n && oldPartials[pos] == sparsePartialKey) {
      throw new IllegalArgumentException(
          "sparse partial key " + sparsePartialKey + " is already a child of the node — not a new combination");
    }
    final int[] newPartials = new int[n + 1];
    final PageReference[] newChildren = new PageReference[n + 1];
    System.arraycopy(oldPartials, 0, newPartials, 0, pos);
    System.arraycopy(oldChildren, 0, newChildren, 0, pos);
    newPartials[pos] = sparsePartialKey;
    newChildren[pos] = newChildRef;
    System.arraycopy(oldPartials, pos, newPartials, pos + 1, n - pos);
    System.arraycopy(oldChildren, pos, newChildren, pos + 1, n - pos);
    return HOTBulkBuilder.assembleIndirect(discBits, newPartials, newChildren, height, revision, indexType,
        pageKeyAllocator);
  }

  /**
   * The full-node analogue of the Issue B slot-replace + add-at-combination: split a full compound
   * node at its own {@link HOTIndirectPage#getMostSignificantBitIndex MSB} while simultaneously
   * replacing one of its children and inserting another at a combination of its existing
   * discriminative bits. Returns the resulting {@link BiNode} at {@code node.MSB} — two halves, each
   * built via {@link #compressHalf} (dropping disc bits that become constant in the half).
   *
   * <p>
   * Use case: {@code mergeIntoLeaf}'s off-path-overflow (plan §4.3) when {@code β = splitLeafPage}'s
   * split bit is in {@code D(N)} AND N is full. The not-full path slot-replaces {@code L → L₀} and
   * calls {@link #addChildAtCombination} for {@code L₁} at {@code comboPartial = lPartial | β-bit}.
   * That can't apply when N is full; the alternative was {@link #splitIndirect} then-apply-in-half,
   * but the half's coordinate space has fewer disc bits (constants dropped) so the
   * {@code comboPartial-in-half} mapping is fragile and iter-16/17 attempts produced I1 corruption.
   *
   * <p>
   * This primitive sidesteps the half-space mapping by operating in {@code node}'s coordinate space
   * throughout: build the virtual (n+1)-wide partials/children arrays (replacing
   * {@code slotToReplace} with {@code newL0Ref}, inserting {@code (comboPartial, newL1Ref)} at the I7
   * position), then split at {@code node.MSB} via the same {@link #compressHalf} the regular
   * {@link #splitIndirect} uses. The half containing the modified slot retains β as a disc bit
   * because L₀ has β=0 and L₁ has β=1 — varying across the half ⟹ live ⟹ kept by
   * {@link #compressHalf}. No coordinate-space conversion needed.
   *
   * <p>
   * <b>Precondition.</b> {@code node} has &ge; 2 children and &ge; 1 disc bit, {@code node.MSB} still
   * discriminates after the modification (it does — the inserted {@code comboPartial} shares the MSB
   * column with {@code lPartial}, and we don't change which other children have MSB set).
   * {@code comboPartial} must not collide with any existing child's partial (other than
   * {@code slotToReplace}'s — which is replaced anyway); a C2 collision throws. It must also land
   * beside {@code slotToReplace} ({@link #landsBesideSlot}) — the two children are the halves of one
   * key range — and an insertion that a sibling's partial would separate throws likewise.
   *
   * <p>
   * <b>Purity.</b> Allocates only new pages; never mutates {@code node} or any input reference.
   *
   * @param node the full compound node to split
   * @param slotToReplace the slot whose child is replaced (L's slot — L's partial keeps its value
   *        since β-column = 0)
   * @param newL0Ref the replacement child (L₀ — the β=0 half of the leaf split)
   * @param comboPartial the partial of the inserted child (L's partial with β-column flipped to 1)
   * @param newL1Ref the inserted child (L₁ — the β=1 half of the leaf split)
   * @param revision the revision stamped onto every created page
   * @param pageKeyAllocator supplier of fresh persistent page keys
   * @return a {@link BiNode} on {@code node.MSB} whose halves are the post-modification compressed
   *         halves
   */
  public static BiNode splitIndirectWithSlotReplaceAndInsertion(final HOTIndirectPage node, final int slotToReplace,
      final PageReference newL0Ref, final int comboPartial, final PageReference newL1Ref, final int revision,
      final IndexType indexType, final LongSupplier pageKeyAllocator) {
    Objects.requireNonNull(node, "node");
    Objects.requireNonNull(newL0Ref, "newL0Ref");
    Objects.requireNonNull(newL1Ref, "newL1Ref");
    Objects.requireNonNull(pageKeyAllocator, "pageKeyAllocator");
    final int n = node.getNumChildren();
    Objects.checkIndex(slotToReplace, n);
    final int[] discBits = discriminativeBits(node);
    final int m = discBits.length;
    if (m == 0 || n < 2) {
      throw new IllegalArgumentException(
          "an indirect split needs >= 2 children and >= 1 disc bit, got n=" + n + " m=" + m);
    }
    final int[] oldPartials = node.getPartialKeysRef();

    // C2 pre-check: comboPartial must not equal any existing partial (except slotToReplace's --
    // that slot is being replaced; its partial stays unchanged since β-column was 0).
    for (int i = 0; i < n; i++) {
      if (i == slotToReplace) {
        continue;
      }
      if (oldPartials[i] == comboPartial) {
        throw new IllegalArgumentException(
            "sparse partial key " + comboPartial + " is already a child of the node (slot " + i + ") — C2 collision");
      }
    }
    if (!landsBesideSlot(oldPartials, n, slotToReplace, comboPartial)) {
      throw new IllegalArgumentException(
          "sparse partial key " + comboPartial + " would not land beside slot " + slotToReplace + " (partial "
              + oldPartials[slotToReplace] + ") — a sibling sorts between the two halves of the replaced child");
    }

    // Build the virtual-wide (n+1) partials/children arrays sorted ascending by partial. The
    // inserted (comboPartial, newL1Ref) lands at the I7 position; slotToReplace's child is
    // replaced by newL0Ref but its partial stays.
    final int wideN = n + 1;
    final int[] widePartials = new int[wideN];
    final PageReference[] wideChildren = new PageReference[wideN];
    int insertPos = 0;
    while (insertPos < n && oldPartials[insertPos] < comboPartial) {
      insertPos++;
    }
    int srcIdx = 0;
    for (int dst = 0; dst < wideN; dst++) {
      if (dst == insertPos) {
        widePartials[dst] = comboPartial;
        wideChildren[dst] = newL1Ref;
        continue;
      }
      widePartials[dst] = oldPartials[srcIdx];
      wideChildren[dst] = (srcIdx == slotToReplace)
          ? newL0Ref
          : node.getChildReference(srcIdx);
      srcIdx++;
    }

    // Split at node.MSB = discBits[0] = topweight column.
    final int topWeight = 1 << (m - 1);
    int s = 0;
    while (s < wideN && (widePartials[s] & topWeight) == 0) {
      s++;
    }
    if (s == 0 || s == wideN) {
      throw new IllegalStateException(
          "node.MSB does not discriminate the wide children — invariant violated by the insertion");
    }

    final int sourceHeight = node.getHeight();
    final PageReference leftHalf =
        compressHalf(Arrays.copyOfRange(wideChildren, 0, s), Arrays.copyOfRange(widePartials, 0, s), discBits,
            sourceHeight, newL0Ref, newL1Ref, revision, indexType, pageKeyAllocator);
    final PageReference rightHalf =
        compressHalf(Arrays.copyOfRange(wideChildren, s, wideN), Arrays.copyOfRange(widePartials, s, wideN), discBits,
            sourceHeight, newL0Ref, newL1Ref, revision, indexType, pageKeyAllocator);
    final int height = 1 + Math.max(heightOf(leftHalf, sourceHeight), heightOf(rightHalf, sourceHeight));
    return new BiNode(discBits[0], height, leftHalf, rightHalf);
  }

  /**
   * The structural outcome of an insert descent — Binna's {@code searchForInsert} +
   * {@code executeForDiffingKeys} + insert-depth ({@code HOTSingleThreaded.hpp:227-269}), adapted for
   * SirixDB's multi-value leaf pages. Produced by {@link #analyzeDescent} and consumed by the
   * integration step to decide merge-vs-branch and where to attach a new {@link BiNode}.
   *
   * @param leaf the leaf page the key routed to
   * @param residentKey the leaf key the new key was diffed against — the one sharing the longest
   *        prefix with it; {@code null} when the leaf is empty
   * @param mismatchBit β — the most significant bit on which the new key differs from
   *        {@code residentKey}; {@code -1} when the key is already present or the leaf is empty
   * @param insertDepth d* — the index in the path of the compound node whose block β belongs in;
   *        {@code -1} when the path has no compound node, or the key is already present
   * @param affectedChildIndex the child slot taken at {@code insertDepth} — the subtree a
   *        {@code BiNode} on β attaches beside; {@code -1} when d* is -1
   * @param keyAlreadyPresent {@code true} iff the key is already an entry of {@code leaf}
   */
  public record DescentAnalysis(HOTLeafPage leaf, byte[] residentKey, int mismatchBit, int insertDepth,
      int affectedChildIndex, boolean keyAlreadyPresent) {
  }

  /**
   * Writer-confined mutable carrier for the foreground mutation path. The public analysis API above
   * deliberately remains an immutable value, while a HOT writer reuses one of these carriers for
   * every operation so a new-key insert does not allocate a result object before it knows whether a
   * structural split is required.
   */
  static final class DescentScratch {
    private int residentIndex;
    private int mismatchBit;
    private int insertDepth;
    private int affectedChildIndex;
    private int position;

    private void set(final int position, final int residentIndex, final int mismatchBit, final int insertDepth,
        final int affectedChildIndex) {
      this.position = position;
      this.residentIndex = residentIndex;
      this.mismatchBit = mismatchBit;
      this.insertDepth = insertDepth;
      this.affectedChildIndex = affectedChildIndex;
    }

    /** The slot of the key itself if present, else of the resident it diverged from; -1 if none. */
    int residentIndex() {
      return residentIndex;
    }

    /**
     * What {@link HOTLeafPage#findEntry(byte[], int)} answers for the key: its slot, or
     * {@code -(slot + 1)}.
     */
    int position() {
      return position;
    }

    int mismatchBit() {
      return mismatchBit;
    }

    int insertDepth() {
      return insertDepth;
    }

    int affectedChildIndex() {
      return affectedChildIndex;
    }

    boolean keyAlreadyPresent() {
      return position >= 0;
    }
  }

  /**
   * Analyze an already-walked insert descent — the post-processing of Binna's
   * {@code searchForInsert}: pick the resident key the new key diverged from, compute the mismatch
   * bit β, and walk the parent stack to the insert depth d*. Pure — reads the pages, allocates only
   * the result.
   *
   * <p>
   * <b>Resident key.</b> Binna's single-entry leaf yields the resident trivially; a Sirix leaf page
   * holds up to 512 sorted keys, so the resident is the leaf key sharing the longest common prefix
   * with {@code key} — equivalently the key {@code r} maximizing {@code index(msdb(key, r))}. The
   * leaf is a sorted contiguous range, so that key is a neighbor of {@code key}'s insertion point and
   * only the two neighbors need be examined.
   *
   * <p>
   * <b>Insert depth.</b> {@code while (pathNodes[d+1].MSB more significant than β) ++d} — the
   * reference's {@code HOTSingleThreaded.hpp:265-269}. With the trie condition (I11) the path MSBs
   * strictly increase down the tree, so d* is the count of path compound nodes below the root whose
   * MSB is more significant than β.
   *
   * @param pathNodes the compound nodes on the descent path, root first
   * @param pathChildIndices the child slot chosen at each path node (parallel to pathNodes)
   * @param pathDepth the number of compound nodes on the path (0 ⇒ the index is a leaf)
   * @param leaf the leaf page the key routed to
   * @param key the full key being inserted
   * @return the descent analysis
   */
  public static DescentAnalysis analyzeDescent(final HOTIndirectPage[] pathNodes, final int[] pathChildIndices,
      final int pathDepth, final HOTLeafPage leaf, final byte[] key) {
    return analyzeDescent(pathNodes, pathChildIndices, pathDepth, leaf, key, key.length);
  }

  /**
   * {@link #analyzeDescent(HOTIndirectPage[], int[], int, HOTLeafPage, byte[])} over the valid prefix
   * of an oversized serialization buffer.
   */
  public static DescentAnalysis analyzeDescent(final HOTIndirectPage[] pathNodes, final int[] pathChildIndices,
      final int pathDepth, final HOTLeafPage leaf, final byte[] key, final int keyLen) {
    final DescentScratch scratch = new DescentScratch();
    analyzeDescentInto(pathNodes, pathChildIndices, pathDepth, leaf, key, keyLen, scratch);
    final byte[] resident = scratch.keyAlreadyPresent()
        ? keyLen == key.length
            ? key
            : Arrays.copyOf(key, keyLen)
        : scratch.residentIndex() < 0
            ? null
            : leaf.getKey(scratch.residentIndex());
    return new DescentAnalysis(leaf, resident, scratch.mismatchBit(), scratch.insertDepth(),
        scratch.affectedChildIndex(), scratch.keyAlreadyPresent());
  }

  /**
   * Allocation-free form used by one transaction-confined writer. All result fields are replaced on
   * every invocation; callers must copy the primitive fields they need before recursively inserting.
   */
  static void analyzeDescentInto(final HOTIndirectPage[] pathNodes, final int[] pathChildIndices, final int pathDepth,
      final HOTLeafPage leaf, final byte[] key, final int keyLen, final DescentScratch scratch) {
    Objects.requireNonNull(pathNodes, "pathNodes");
    Objects.requireNonNull(pathChildIndices, "pathChildIndices");
    Objects.requireNonNull(leaf, "leaf");
    Objects.requireNonNull(key, "key");
    Objects.requireNonNull(scratch, "scratch");
    Objects.checkFromIndexSize(0, keyLen, key.length);
    if (pathDepth < 0 || pathDepth > pathNodes.length || pathDepth > pathChildIndices.length) {
      throw new IllegalArgumentException("pathDepth " + pathDepth + " exceeds supplied path buffers");
    }

    // Locate the key's insertion point among the leaf's sorted entries (I2). This is the only search of
    // the leaf an insert makes: the entry goes to the position it finds.
    final int entryCount = leaf.getEntryCount();
    final int position = leaf.findEntry(key, keyLen);
    if (position >= 0 || entryCount == 0) {
      scratch.set(position, position, -1, -1, -1);
      return;
    }

    // The resident key is the insertion-point neighbor sharing the longest prefix with key —
    // the one with the larger (more specific) msdb. Only the two neighbors can be the longest:
    // any leaf key sorts outside (key's predecessor, key's successor], so a longer shared
    // prefix than a neighbor's is impossible.
    // Score both insertion-point neighbors with the zero-alloc in-place MSDB, then materialize only
    // the winning resident (it is returned in the DescentAnalysis); the loser's key is never
    // allocated. Avoids two getKey() byte[] allocations per branch insert.
    final int insertionPoint = -(position + 1);
    int beta = -1;
    int residentIndex = -1;
    if (insertionPoint > 0) {
      beta = leaf.msdbWith(insertionPoint - 1, key, keyLen);
      residentIndex = insertionPoint - 1;
    }
    if (insertionPoint < entryCount) {
      final int successorBeta = leaf.msdbWith(insertionPoint, key, keyLen);
      if (successorBeta > beta) { // larger absolute index ⇒ more specific ⇒ longer prefix
        beta = successorBeta;
        residentIndex = insertionPoint;
      }
    }
    // Insert depth d* — descend the parent stack while the next compound node's MSB is more
    // significant (smaller absolute index) than β. The leaf has no MSB, so the loop's upper
    // bound is the stack's last compound node (Binna's UINT16_MAX leaf sentinel).
    int insertDepth = pathDepth == 0
        ? -1
        : 0;
    while (insertDepth + 1 < pathDepth && pathNodes[insertDepth + 1].getMostSignificantBitIndex() < beta) {
      insertDepth++;
    }
    final int affectedChildIndex = insertDepth < 0
        ? -1
        : pathChildIndices[insertDepth];
    scratch.set(position, residentIndex, beta, insertDepth, affectedChildIndex);
  }

  /**
   * The outcome of {@link #integrate}: the (possibly new) index-root reference and the single spine
   * reference whose page {@code integrate} re-pointed via {@link PageReference#setPage}.
   *
   * <p>
   * {@code integrate} re-points exactly one spine reference (the capacity cascade recurses, but only
   * the level where it stops does a {@code setPage}). Every page the integration freshly created
   * hangs at or below {@code touchedRef}; the caller registers that subtree in the transaction-intent
   * log by walking down from {@code touchedRef}, stopping at shared subtrees.
   *
   * @param rootRef the index-root reference — {@code spineRefs[0]}, re-pointed if the root grew
   * @param touchedRef the spine reference {@code integrate} re-pointed; root of the fresh subtree
   */
  public record IntegrationResult(PageReference rootRef, PageReference touchedRef) {
  }

  /**
   * Integrate a {@link BiNode} into the descent spine — Binna's {@code integrateBiNodeIntoTree}
   * ({@code HOTSingleThreaded.hpp:496-547}), adapted for SirixDB's persistent pages.
   *
   * <p>
   * {@code biNode} is the split result that must take the position of the spine node at
   * {@code currentDepth} (the leaf when {@code currentDepth == spineNodes.length}). The four cases
   * mirror the reference:
   * <ul>
   * <li><b>new root</b> ({@code currentDepth == 0}) — materialize {@code biNode} as a 2-entry
   * compound node; it becomes the new index root, growing the height by one.</li>
   * <li><b>intermediate node</b> ({@code parent.height > biNode.height}) — materialize {@code biNode}
   * as a 2-entry node and slot it where the old node was; the parent's block is untouched.</li>
   * <li><b>addEntry</b> (parent not full) — fold {@code biNode}'s bit and children into the parent's
   * block via {@link #addEntry}.</li>
   * <li><b>capacity cascade</b> (parent full) — {@link #splitIndirect} the parent, fold
   * {@code biNode} into the half that owns the affected child, and recurse one level shallower with
   * the parent's own split {@code BiNode}.</li>
   * </ul>
   *
   * <p>
   * <b>Spine.</b> {@code spineNodes[0..D-1]} are the descent path's compound nodes (root first);
   * {@code spineRefs[i]} is the reference {@code spineNodes[i]} resides under, and
   * {@code spineRefs[D]} is the leaf's reference; {@code childSlots[i]} is the slot the descent took
   * at {@code spineNodes[i]}. The descent has already copy-on-written the spine, so re-pointing a
   * {@code spineRefs[d]} (here via {@link PageReference#setPage}) is observed by every ancestor
   * without rebuilding it. Every page {@code integrate} creates is swizzled into its reference; the
   * caller registers the new pages in the transaction-intent log.
   *
   * <p>
   * <b>Precondition.</b> Neither child of {@code biNode} may be {@code spineRefs[currentDepth]}
   * itself — the new-root and intermediate-node cases re-point that slot to a node built from the
   * BiNode's children, so aliasing it would make the node its own descendant (a page cycle). A caller
   * wrapping an existing spine subtree must pass a fresh {@link PageReference} to it.
   *
   * @param spineNodes the descent path's compound nodes, root first
   * @param spineRefs the spine's references — {@code spineNodes.length + 1} of them, the last being
   *        the leaf's reference
   * @param childSlots the child slot taken at each spine node
   * @param currentDepth the depth whose subtree {@code biNode} replaces
   * @param biNode the split result to integrate
   * @param revision the revision stamped onto every created page
   * @param pageKeyAllocator supplier of fresh persistent page keys
   * @return the integration result — the (possibly new) root reference and the touched reference
   */
  public static IntegrationResult integrate(final HOTIndirectPage[] spineNodes, final PageReference[] spineRefs,
      final int[] childSlots, final int currentDepth, final BiNode biNode, final int revision,
      final IndexType indexType, final LongSupplier pageKeyAllocator) {
    Objects.requireNonNull(biNode, "biNode");
    Objects.requireNonNull(pageKeyAllocator, "pageKeyAllocator");

    if (currentDepth == 0) {
      final HOTIndirectPage materialized = materialize(biNode, revision, pageKeyAllocator);
      final IntegrationResult result = new IntegrationResult(spineRefs[0], spineRefs[0]);
      // Literal publication boundary: every allocation, validation and result construction is
      // complete before this non-allocating reference store. Callers may therefore mark the graph
      // published immediately after integrate returns without an OOME gap after setPage.
      spineRefs[0].setPage(materialized);
      return result;
    }
    final int parentDepth = currentDepth - 1;
    final HOTIndirectPage parent = spineNodes[parentDepth];

    if (parent.getHeight() > biNode.height()) {
      // Intermediate node: biNode's subtree is shorter than the parent's level — give it its
      // own 2-entry compound node in the slot the old node occupied; the parent is untouched.
      final HOTIndirectPage materialized = materialize(biNode, revision, pageKeyAllocator);
      final IntegrationResult result = new IntegrationResult(spineRefs[0], spineRefs[currentDepth]);
      spineRefs[currentDepth].setPage(materialized);
      return result;
    }

    final int affectedChildIndex = childSlots[parentDepth];
    final int beta = biNode.discriminativeBitIndex();
    // Zero-alloc membership test on the common path; the rare overlap branch materializes the
    // disc-bit array only when it actually needs the column index.
    final boolean betaInParentMask = parent.isDiscriminativeBit(beta);

    if (parent.getNumChildren() < HOTIndirectPage.MAX_NODE_ENTRIES) {
      // Not full. Two cases:
      // - β is fresh to parent's mask: the canonical addEntry fold.
      // - β is already in parent's mask (cross-level overlap from multi-value-leaf
      // accumulation): use mergeBiNodeAtExistingDiscBit to fold the two halves into
      // parent's existing β-aligned slots without extending the mask.
      final HOTIndirectPage folded = betaInParentMask
          ? mergeBiNodeAtExistingDiscBit(parent, biNode, affectedChildIndex, revision, indexType, pageKeyAllocator)
          : addEntry(parent, biNode, affectedChildIndex, revision, indexType, pageKeyAllocator);
      final IntegrationResult result = new IntegrationResult(spineRefs[0], spineRefs[parentDepth]);
      spineRefs[parentDepth].setPage(folded);
      return result;
    }

    // Capacity cascade: the parent is full. Its MSB must be more significant than β when β is
    // fresh to parent's mask (Binna's trie condition, Theorem II(d)). When β is in parent's mask
    // (cross-level overlap), the trie condition is already violated upstream; the
    // splitIndirectWithSlotReplaceAndInsertion path handles the cascade by operating in parent's
    // own coordinate space.
    final BiNode cascaded;
    if (betaInParentMask) {
      final int[] parentDiscBits = discriminativeBits(parent);
      final int column = Arrays.binarySearch(parentDiscBits, beta);
      final int m = parentDiscBits.length;
      final int columnBit = 1 << (m - 1 - column);
      final int oldPartial = parent.getPartialKeys()[affectedChildIndex];
      // canMergeBiNodeAtExistingDiscBit has declined a slot with a one at beta before.
      assert (oldPartial & columnBit) == 0 : "the split child is on the one-side of its split bit";
      cascaded = splitIndirectWithSlotReplaceAndInsertion(parent, affectedChildIndex, biNode.left(),
          upperHalfPartial(oldPartial, columnBit), biNode.right(), revision, indexType, pageKeyAllocator);
    } else {
      if (parent.getMostSignificantBitIndex() >= biNode.discriminativeBitIndex()) {
        throw new IllegalStateException("trie condition violated at depth " + parentDepth + ": parent.MSB="
            + parent.getMostSignificantBitIndex() + " >= beta=" + biNode.discriminativeBitIndex());
      }
      final int splitPoint = indirectSplitPoint(parent);
      final BiNode parentSplit = splitIndirect(parent, revision, indexType, pageKeyAllocator);
      cascaded = foldIntoHalf(parentSplit, splitPoint, parent.getNumChildren(), parent.getHeight(), affectedChildIndex,
          biNode, revision, indexType, pageKeyAllocator);
    }
    return integrate(spineNodes, spineRefs, childSlots, parentDepth, cascaded, revision, indexType, pageKeyAllocator);
  }

  /**
   * Fold {@code biNode} into the half of {@code parentSplit} that owns the affected child and return
   * the parent's split {@code BiNode} with that half rebuilt. The capacity cascade uses it: when a
   * full parent splits at {@code splitPoint}, the affected child lands in exactly one half, which is
   * therefore not full and can absorb {@code biNode} via {@link #addEntry}. The 1:31 caveat: a half
   * of a single child is a bare reference (no compound wrapper), and {@code biNode} — the split of
   * exactly that child — replaces it directly.
   */
  private static BiNode foldIntoHalf(final BiNode parentSplit, final int splitPoint, final int parentChildCount,
      final int parentHeight, final int affectedChildIndex, final BiNode biNode, final int revision,
      final IndexType indexType, final LongSupplier pageKeyAllocator) {
    final boolean inLeftHalf = affectedChildIndex < splitPoint;
    final int halfChildCount = inLeftHalf
        ? splitPoint
        : parentChildCount - splitPoint;
    final PageReference targetRef = inLeftHalf
        ? parentSplit.left()
        : parentSplit.right();
    final PageReference otherRef = inLeftHalf
        ? parentSplit.right()
        : parentSplit.left();

    final PageReference rebuiltRef;
    if (halfChildCount == 1) {
      // 1:31 — the half is the lone affected child; biNode (its split) replaces it.
      rebuiltRef = swizzle(materialize(biNode, revision, pageKeyAllocator));
    } else {
      final HOTIndirectPage half = (HOTIndirectPage) targetRef.getPage();
      final int indexInHalf = inLeftHalf
          ? affectedChildIndex
          : affectedChildIndex - splitPoint;
      rebuiltRef = swizzle(addEntry(half, biNode, indexInHalf, revision, indexType, pageKeyAllocator));
    }
    final PageReference left = inLeftHalf
        ? rebuiltRef
        : otherRef;
    final PageReference right = inLeftHalf
        ? otherRef
        : rebuiltRef;
    // The other half can be a lone child of the parent, pulled up bare and never read.
    final int height = 1 + Math.max(heightOf(left, parentHeight), heightOf(right, parentHeight));
    return new BiNode(parentSplit.discriminativeBitIndex(), height, left, right);
  }

  /** Materialize a virtual {@link BiNode} as a standalone 2-entry compound node. */
  private static HOTIndirectPage materialize(final BiNode biNode, final int revision,
      final LongSupplier pageKeyAllocator) {
    return HOTIndirectPage.createBiNode(pageKeyAllocator.getAsLong(), revision, biNode.discriminativeBitIndex(),
        biNode.left(), biNode.right(), biNode.height());
  }

  /**
   * The split point of an indirect compound node — the index of the first child whose stored partial
   * has {@code node.MSB} set. {@link #splitIndirect} partitions the children there; the capacity
   * cascade needs the same point to locate the affected child's half.
   */
  static int indirectSplitPoint(final HOTIndirectPage node) {
    final int[] discBits = discriminativeBits(node);
    final int[] partials = node.getPartialKeysRef();
    final int topWeight = 1 << (discBits.length - 1);
    final int n = node.getNumChildren();
    int s = 0;
    while (s < n && (partials[s] & topWeight) == 0) {
      s++;
    }
    return s;
  }

  /**
   * Recover a compound node's discriminative bits as sorted ascending absolute (MSB-first) bit
   * positions — {@code result[0]} is the node's MSB. Delegates to
   * {@link HOTIndirectPage#getDiscriminativeBits()}, which caches the result (the mask is immutable
   * per node instance) to avoid re-deriving the {@code int[]} on every branch insert. The returned
   * array is shared read-only — do not mutate it.
   */
  static int[] discriminativeBits(final HOTIndirectPage node) {
    return node.getDiscriminativeBits();
  }

  /** Snapshot a compound node's child references into a fresh array (the node is not mutated). */
  private static PageReference[] childReferences(final HOTIndirectPage node) {
    final PageReference[] children = new PageReference[node.getNumChildren()];
    for (int i = 0; i < children.length; i++) {
      children[i] = node.getChildReference(i);
    }
    return children;
  }

  /**
   * Build a fresh child-reference slice {@code [from, from + count)} without going through an
   * intermediate full-node snapshot — saves one {@code PageReference[node.getNumChildren()]}
   * allocation per indirect-split call. The output must be a real array (not a view) because
   * {@link HOTBulkBuilder#assembleIndirect} arraycopies it into the new page's slot table.
   */
  private static PageReference[] sliceChildren(final HOTIndirectPage node, final int from, final int count) {
    final PageReference[] out = new PageReference[count];
    for (int i = 0; i < count; i++) {
      out[i] = node.getChildReference(from + i);
    }
    return out;
  }

  /**
   * Merge a HOT secondary-index value into an existing one. Index values are chunked-bitmap
   * {@link NodeReferences}; merging two fragments of the same key is the bitwise OR of their chunk
   * bitmaps. A tombstone carries no live bits, so a reinsert over a tombstone yields the incoming
   * value.
   */
  static byte[] mergeIndexValues(final byte[] existing, final byte[] incoming) {
    if (NodeReferencesSerializer.isTombstone(incoming, 0, incoming.length)) {
      return incoming;
    }
    if (NodeReferencesSerializer.isTombstone(existing, 0, existing.length)) {
      NodeReferencesSerializer.requireValidChunkPayload(incoming, 0, incoming.length);
      return incoming;
    }
    final NodeReferences merged = NodeReferencesSerializer.deserializeChunk(existing);
    merged.getNodeKeys().or(NodeReferencesSerializer.deserializeChunk(incoming).getNodeKeys());
    final byte[] out = new byte[NodeReferencesSerializer.computeSerializedSize(merged)];
    NodeReferencesSerializer.serialize(merged, out, 0);
    return out;
  }

  /**
   * Exact structural height of a resolved HOT page.
   *
   * <p>
   * A null swizzle is not a leaf. Treating it as height zero publishes a stale-low parent when a
   * durable/TIL-only child is the unique tallest child of a split half. The orchestration layer must
   * resolve the direct children of a node of height above 1 before it has that node split; this
   * method enforces that contract fail-closed. The children of a node of height 1 are leaves and are
   * not read for their height ({@link #heightOf(PageReference, int)}), and a fold into a parent needs
   * the pages of what it folds in only ({@link #heightOfTallest}).
   * </p>
   */
  static int heightOf(final @Nullable Page page) {
    if (page == null) {
      throw new IllegalStateException(UNRESOLVED_CHILD);
    }
    if (page instanceof HOTIndirectPage indirect) {
      return indirect.getHeight();
    }
    if (page instanceof HOTLeafPage) {
      return 0;
    }
    throw new IllegalStateException("Unexpected HOT child page type: " + page.getClass().getName());
  }

  private static final String UNRESOLVED_CHILD = "HOT structural height requires a resolved child page";

  /**
   * Exact height of a child which a node of height {@code sourceHeight} held or gets. A node of
   * height 1 holds leaves only (FMT-306), so its child needs no page to be known as one; the page of
   * a child a taller node held has to be in memory.
   */
  static int heightOf(final PageReference child, final int sourceHeight) {
    final Page page = child.getPage();
    return page == null && sourceHeight == 1
        ? 0
        : heightOf(page);
  }

  /**
   * Exact height of a child which is one half of a split below. Such a half comes without its page only
   * if the split node had the height 1 and the half is a lone leaf of it: every other half is a new
   * page or had to be in memory when its split was accounted for.
   */
  private static int heightOfSplitHalf(final PageReference half) {
    final Page page = half.getPage();
    return page == null
        ? 0
        : heightOf(page);
  }

  /**
   * The height of the tallest of {@code children}: those a node of height {@code sourceHeight} held,
   * all but one of them, and what replaces that one. A child it held is at most
   * {@code sourceHeight - 1} high. Where the pages in memory already reach that, the others cannot
   * change the answer and are not read; that is the case whenever a split is folded into its parent,
   * which {@link #integrate} does only for a split at least as high as the parent. Otherwise every
   * page has to be in memory, as {@link #heightOf(Page)} demands.
   */
  static int heightOfTallest(final PageReference[] children, final int sourceHeight) {
    int tallest = 0;
    boolean unread = false;
    for (final PageReference child : children) {
      final Page page = child.getPage();
      if (page == null) {
        unread = true;
      } else {
        tallest = Math.max(tallest, heightOf(page));
      }
    }
    if (unread && sourceHeight > 1 && tallest < sourceHeight - 1) {
      throw new IllegalStateException(UNRESOLVED_CHILD);
    }
    return tallest;
  }

  private static PageReference swizzle(final Page page) {
    final PageReference reference = new PageReference();
    reference.setPage(page);
    return reference;
  }
}
