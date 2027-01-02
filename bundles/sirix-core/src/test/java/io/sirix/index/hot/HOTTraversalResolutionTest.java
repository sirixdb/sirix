/*
 * Copyright (c) 2026, SirixDB
 *
 * All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.ResourceConfiguration;
import io.sirix.api.StorageEngineWriter;
import io.sirix.cache.BufferManager;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.PageContainer;
import io.sirix.cache.ShardedPageCache;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.PathPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.SerializationType;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.same;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Which page the HOT write-path descent may be handed for a reference.
 *
 * <p>
 * A HOT leaf that an incremental merge folded into a sibling is released — its off-heap frame is
 * freed — while references naming it survive: every indirect-page copy-on-write deep-copies its
 * child references, so copies of the reference outlive the merge. The transaction-intent log
 * already refuses to resolve such an entry, but that alone only closes one of three doors. The
 * reference itself still swizzles the freed instance, and behind that sits the page's durable image
 * from an earlier async-flush epoch: the leaf's PRE-MERGE bytes, whose keys have since been copied
 * into the merge target.
 * </p>
 *
 * <p>
 * Descending into either one is not a crash but something worse — a structurally plausible leaf
 * holding keys that also live elsewhere. {@code analyzeDescent} then reports a mismatch bit at or
 * above an ancestor's discriminative bit, the insert dispatch takes its branch-escape arm, and the
 * branch cannot be placed incrementally. On PROJECTION, which refuses subtree rebuilds outright,
 * that ends the transaction with "requires a subtree rebuild; refusing the transaction before
 * publication" — the {@code windows-latest / query} lane's failure, reachable exactly when the
 * earlier epoch had already given the leaf a durable offset.
 * </p>
 */
final class HOTTraversalResolutionTest {

  /** A durable offset the reference carries from an earlier async-flush epoch. */
  private static final long DURABLE_OFFSET = 4096L;

  /** The page key of the leaf an incremental merge folded into its sibling. */
  private static final long MERGED_AWAY_PAGE_KEY = 17L;

  /** The durable offset a pinned-trie spill publishes for the merge target mid-transaction. */
  private static final long REPLACEMENT_OFFSET = 8192L;

  /**
   * The page key the writer's allocator issues in
   * {@link #aLeafCreatedForAnEmptySlotTakesAnAllocatedPageKey()}.
   */
  private static final long ALLOCATED_PAGE_KEY = 23L;

  /** The page-key namespace {@link TestIndexWriter} owns. */
  private static final long INDEX_SCOPE = TransactionIntentLog.indexScope(IndexType.PATH, 0);

  /**
   * The regression: a released entry must not fall back to storage. Its durable image is the leaf's
   * pre-merge content, so serving it duplicates every merged key.
   */
  @Test
  void aReleasedLeafEntryDoesNotResurrectItsPreMergeDurableImage() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage mergedAwayLeaf = newReleasableLeaf();
      final PageReference reference = new PageReference();
      log.put(reference, PageContainer.getInstance(mergedAwayLeaf, mergedAwayLeaf));
      // The earlier epoch flushed this leaf, so the reference can still address it on disk.
      reference.setKey(DURABLE_OFFSET);

      log.releaseOrphanedHOTLeaves(INDEX_SCOPE, null, List.of(reference), TransactionIntentLog.RELEASE_SITE_UNKNOWN);

      final HOTLeafPage preMergeImage = mock(HOTLeafPage.class);
      final StorageEngineWriter storageEngineWriter = storageEngineWriter(log);
      when(storageEngineWriter.loadHOTPage(any(PageReference.class))).thenReturn(preMergeImage);

      assertNull(resolveForTraversal(storageEngineWriter, reference),
          "a released entry must resolve to nothing, not to the leaf's pre-merge durable image");
      verify(storageEngineWriter, never()).loadHOTPage(any(PageReference.class));
    } finally {
      log.close();
    }
  }

  /**
   * The second door: the freed instance is still swizzled on the reference. {@code close()} orphans a
   * HOT leaf at once but defers the teardown to the last {@code releaseGuard()}, so through that
   * whole window {@code isClosed()} reads false while the page already refuses every guard — which is
   * precisely why {@code isClosed()} alone is the wrong test here.
   */
  @Test
  void anOrphanedLeafSwizzledOnTheReferenceIsNotHandedToTheDescent() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage orphanedLeaf = mock(HOTLeafPage.class);
      when(orphanedLeaf.isClosed()).thenReturn(false);
      when(orphanedLeaf.isOrphaned()).thenReturn(true);

      final PageReference reference = new PageReference();
      reference.setPage(orphanedLeaf);

      final StorageEngineWriter storageEngineWriter = storageEngineWriter(log);

      assertNull(resolveForTraversal(storageEngineWriter, reference),
          "an orphaned-but-not-yet-torn-down leaf must not be handed to the descent");
    } finally {
      log.close();
    }
  }

  /** The live direction: a usable swizzled leaf is still served without touching storage. */
  @Test
  void aLiveSwizzledLeafStillResolvesWithoutReachingStorage() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage liveLeaf = mock(HOTLeafPage.class);
      when(liveLeaf.isClosed()).thenReturn(false);
      when(liveLeaf.isOrphaned()).thenReturn(false);

      final PageReference reference = new PageReference();
      reference.setPage(liveLeaf);

      final StorageEngineWriter storageEngineWriter = storageEngineWriter(log);

      assertSame(liveLeaf, resolveForTraversal(storageEngineWriter, reference));
      verify(storageEngineWriter, never()).loadHOTPage(any(PageReference.class));
    } finally {
      log.close();
    }
  }

  /**
   * The door behind the two above, and the one the {@code windows-latest / query} lane actually walks
   * through. A reference does not keep its log identity for the whole transaction: the pinned trie
   * spill publishes a durable offset through the handle every copy of a reference shares, and
   * {@code refreshTransactionLogReference()} then drops the log key. A copy taken before that point
   * also holds no swizzle — the copy constructor refuses to duplicate one for a reference that has a
   * resolution path — so by the time the descent asks about it, NOTHING about the reference says the
   * leaf it names was merged away. Only the reloaded page does: it carries the page key
   * {@code releaseOrphanedHOTLeaves} recorded.
   */
  @Test
  void aReleasedLeafIsStillRefusedAfterItsReferenceLostBothIdentityAndSwizzle() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage mergedAwayLeaf = newReleasableLeaf();
      when(mergedAwayLeaf.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final PageReference reference = new PageReference();
      log.put(reference, PageContainer.getInstance(mergedAwayLeaf, mergedAwayLeaf));

      // Every indirect-page copy-on-write deep-copies its child references; this is one of those
      // copies, sharing the original's resolution handle and carrying no swizzle of its own.
      final PageReference copy = new PageReference(reference);
      assertNull(copy.getPage(), "a copy of a logged reference must not duplicate the swizzle");

      log.releaseOrphanedHOTLeaves(INDEX_SCOPE, null, List.of(reference), TransactionIntentLog.RELEASE_SITE_UNKNOWN);

      // The earlier epoch's spill completes: the shared handle publishes a durable offset, so both
      // the original and the copy stop naming a log entry at all.
      PageReference.completeTransactionLogReference(copy.transactionLogReference(), DURABLE_OFFSET);
      copy.refreshTransactionLogReference();
      assertEquals(DURABLE_OFFSET, copy.getKey());

      // What that offset addresses is the leaf's PRE-MERGE image: same logical page, same page key,
      // holding the entries the merge has since copied into the sibling.
      final HOTLeafPage preMergeImage = mock(HOTLeafPage.class);
      when(preMergeImage.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final StorageEngineWriter storageEngineWriter = storageEngineWriter(log);
      when(storageEngineWriter.loadHOTPage(any(PageReference.class))).thenReturn(preMergeImage);

      assertNull(resolveForTraversal(storageEngineWriter, copy),
          "a reference that lost its log identity must still not seed the descent with a merged-away leaf");
    } finally {
      log.close();
    }
  }

  /**
   * The same erasure one step earlier: {@code get()} itself performs it. The reference still names
   * its released entry on the way in, and the resolution rewrites it into a pure durable reference
   * before returning — so the classification has to be made against the identity the reference
   * carried BEFORE the lookup.
   */
  @Test
  void aReleasedEntryIsRecognisedFromTheIdentityHeldBeforeTheLookupErasedIt() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage mergedAwayLeaf = newReleasableLeaf();
      when(mergedAwayLeaf.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final PageReference reference = new PageReference();
      log.put(reference, PageContainer.getInstance(mergedAwayLeaf, mergedAwayLeaf));

      log.releaseOrphanedHOTLeaves(INDEX_SCOPE, null, List.of(reference), TransactionIntentLog.RELEASE_SITE_UNKNOWN);

      // Published but NOT yet refreshed: the reference still reads as a log entry until the very
      // resolution that is about to answer for it.
      PageReference.completeTransactionLogReference(reference.transactionLogReference(), DURABLE_OFFSET);

      final StorageEngineWriter storageEngineWriter = storageEngineWriter(log);
      when(storageEngineWriter.loadHOTPage(any(PageReference.class))).thenReturn(mock(HOTLeafPage.class));

      assertNull(resolveForTraversal(storageEngineWriter, reference),
          "the released entry must be recognised from the pre-lookup identity");
      verify(storageEngineWriter, never()).loadHOTPage(any(PageReference.class));
    } finally {
      log.close();
    }
  }

  /**
   * A leaf the descent creates for an unoccupied slot must take its page key from the writer's
   * allocator. It used to take {@code reference.getKey()} — a durable BYTE OFFSET, the only creation
   * site in the whole HOT machinery that bypassed the allocator. Offsets and allocated page keys
   * share no numbering, so that stamped a second page with an already-issued key, and page keys are
   * identity here: the released-leaf test above, and {@code strandConfinedToLeaf}, both decide by
   * page key.
   */
  @Test
  void aLeafCreatedForAnEmptySlotTakesAnAllocatedPageKey() {
    final TransactionIntentLog log = newLog();
    try {
      final StorageEngineWriter storageEngineWriter = mock(StorageEngineWriter.class, RETURNS_DEEP_STUBS);
      when(storageEngineWriter.getLog()).thenReturn(log);
      when(storageEngineWriter.getRevisionNumber()).thenReturn(1);
      when(storageEngineWriter.getActualRevisionRootPage()).thenReturn(mock(RevisionRootPage.class));
      stubPathPageKeyAllocator(storageEngineWriter);

      final TestIndexWriter writer = new TestIndexWriter(storageEngineWriter);
      // An empty slot that nevertheless carries a durable offset: exactly the state the offset-as-
      // page-key code turned into a page key.
      final PageReference emptySlot = new PageReference().setKey(DURABLE_OFFSET);

      final AbstractHOTIndexWriter.LeafNavigationResult navigation =
          writer.prepareLeafOfTreeForTest(emptySlot, new byte[Long.BYTES], Long.BYTES);

      assertEquals(ALLOCATED_PAGE_KEY, navigation.leaf().getPageKey(),
          "a fresh leaf must carry an allocator-issued page key");
      assertNotEquals(DURABLE_OFFSET, navigation.leaf().getPageKey(), "a durable byte offset is not a page key");
    } finally {
      log.close();
    }
  }

  /**
   * A leaf in an empty slot gives its parent's child reference a new key, so the parent takes part in
   * the commit as well (TXN-313); without it no reader would ever find the leaf.
   */
  @Test
  void aLeafCreatedForAnEmptySlotBringsTheNodeAboveItIntoTheLog() {
    final TransactionIntentLog log = newLog();
    try {
      final StorageEngineWriter storageEngineWriter = mock(StorageEngineWriter.class, RETURNS_DEEP_STUBS);
      when(storageEngineWriter.getLog()).thenReturn(log);
      when(storageEngineWriter.getRevisionNumber()).thenReturn(2);
      when(storageEngineWriter.getActualRevisionRootPage()).thenReturn(mock(RevisionRootPage.class));
      stubPathPageKeyAllocator(storageEngineWriter);

      final PageReference sibling = new PageReference().setKey(DURABLE_OFFSET + 1);
      final HOTIndirectPage stored = HOTIndirectPage.createBiNode(1, 1, 0, new PageReference(), sibling, 1);
      final PageReference root = new PageReference().setKey(DURABLE_OFFSET);
      root.setPage(stored);

      final AbstractHOTIndexWriter.LeafNavigationResult navigation =
          new TestIndexWriter(storageEngineWriter).prepareLeafOfTreeForTest(root, new byte[Long.BYTES], Long.BYTES);

      final HOTIndirectPage logged = assertInstanceOf(HOTIndirectPage.class, log.get(root).getModified());
      assertNotSame(stored, logged, "the stored node belongs to the older revision");
      assertSame(navigation.leaf(), log.get(logged.getChildReference(0)).getModified());
      assertEquals(DURABLE_OFFSET + 1, logged.getChildReference(1).getKey(), "the other child keeps its place");
    } finally {
      log.close();
    }
  }

  @Test
  void repeatedTopLevelDescentsReuseTheWriterOwnedNavigationCarrierAndPathBuffers() {
    final TransactionIntentLog log = newLog();
    try {
      final StorageEngineWriter storageEngineWriter = mock(StorageEngineWriter.class, RETURNS_DEEP_STUBS);
      when(storageEngineWriter.getLog()).thenReturn(log);
      when(storageEngineWriter.getRevisionNumber()).thenReturn(1);
      when(storageEngineWriter.getActualRevisionRootPage()).thenReturn(mock(RevisionRootPage.class));
      stubPathPageKeyAllocator(storageEngineWriter);

      final TestIndexWriter writer = new TestIndexWriter(storageEngineWriter);
      final PageReference emptySlot = new PageReference();
      final byte[] oversizedKey = new byte[64];
      oversizedKey[Long.BYTES] = (byte) 0xFF; // poison outside the valid key prefix

      final AbstractHOTIndexWriter.LeafNavigationResult first =
          writer.prepareLeafOfTreeForTest(emptySlot, oversizedKey, Long.BYTES);
      final HOTIndirectPage[] pathNodes = first.pathNodes();
      final PageReference[] pathRefs = first.pathRefs();
      final int[] pathChildIndices = first.pathChildIndices();

      final AbstractHOTIndexWriter.LeafNavigationResult second =
          writer.prepareLeafOfTreeForTest(emptySlot, oversizedKey, Long.BYTES);

      assertSame(first, second, "a transaction writer must not allocate a result carrier per descent");
      assertSame(pathNodes, second.pathNodes(), "path-node scratch must remain writer-owned");
      assertSame(pathRefs, second.pathRefs(), "path-reference scratch must remain writer-owned");
      assertSame(pathChildIndices, second.pathChildIndices(), "child-slot scratch must remain writer-owned");
    } finally {
      log.close();
    }
  }

  @Test
  void emptySlotRegistrationFailurePoisonsAndReleasesTheFreshLeaf() {
    final TransactionIntentLog log = mock(TransactionIntentLog.class);
    final StorageEngineWriter storageEngineWriter = mock(StorageEngineWriter.class, RETURNS_DEEP_STUBS);
    final IllegalStateException sentinel = new IllegalStateException("injected empty-slot registration failure");
    when(storageEngineWriter.getLog()).thenReturn(log);
    when(storageEngineWriter.getRevisionNumber()).thenReturn(1);
    when(storageEngineWriter.getActualRevisionRootPage()).thenReturn(mock(RevisionRootPage.class));
    stubPathPageKeyAllocator(storageEngineWriter);
    doThrow(sentinel).when(log).put(any(PageReference.class), any(PageContainer.class));
    final HOTLeafPage initializationProbe = new HOTLeafPage(0, 1, IndexType.PATH);
    initializationProbe.close();
    final FrameSlotAllocator frameAllocator = FrameSlotAllocator.getInstance();
    final int frameClass = FrameSlotAllocator.indexForSize(HOTLeafPage.DEFAULT_SIZE);
    final int liveBefore = frameAllocator.liveSlotCount(frameClass);
    final TestIndexWriter writer = new TestIndexWriter(storageEngineWriter);

    final IllegalStateException failure = assertThrows(IllegalStateException.class,
        () -> writer.prepareLeafOfTreeForTest(new PageReference(), new byte[Long.BYTES], Long.BYTES));

    assertSame(sentinel, failure);
    verify(storageEngineWriter).markTransactionRollbackOnly(same(sentinel));
    assertEquals(liveBefore, frameAllocator.liveSlotCount(frameClass),
        "the unregistered empty-tree leaf must return its off-heap frame");
  }

  /**
   * The filter must not over-reach: a reference this transaction never logged is simply not resident,
   * and reloading it is the whole point of the durable fallback.
   */
  @Test
  void aReferenceWithNoLogEntryStillReloadsFromStorage() {
    final TransactionIntentLog log = newLog();
    try {
      final PageReference reference = new PageReference();
      reference.setKey(DURABLE_OFFSET);

      final HOTLeafPage durableLeaf = mock(HOTLeafPage.class);
      final StorageEngineWriter storageEngineWriter = storageEngineWriter(log);
      when(storageEngineWriter.loadHOTPage(any(PageReference.class))).thenReturn(durableLeaf);

      assertSame(durableLeaf, resolveForTraversal(storageEngineWriter, reference),
          "a merely non-resident reference must still reload");
    } finally {
      log.close();
    }
  }

  /**
   * Page keys are unique per index, not per transaction: each {@code (indexType, indexNumber)} pair
   * has its own {@code maxHotPageKey} counter while one log serves all of a transaction's indexes. A
   * merge in one index must therefore never refuse a live leaf in another that happens to carry the
   * same number — refusing a live leaf is a worse failure than the resurrection this refusal exists
   * to stop.
   */
  @Test
  void aMergeInOneIndexDoesNotRefuseALiveLeafOfAnotherWithTheSamePageKey() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage mergedAwayLeaf = newReleasableLeaf();
      when(mergedAwayLeaf.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final PageReference casReference = new PageReference();
      log.put(casReference, PageContainer.getInstance(mergedAwayLeaf, mergedAwayLeaf));
      log.releaseOrphanedHOTLeaves(TransactionIntentLog.indexScope(IndexType.CAS, 0), null, List.of(casReference),
          TransactionIntentLog.RELEASE_SITE_UNKNOWN);

      // A PATH leaf that is perfectly alive and shares the number, because its index counts its own.
      final HOTLeafPage livePathLeaf = mock(HOTLeafPage.class);
      when(livePathLeaf.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final PageReference pathReference = new PageReference().setKey(DURABLE_OFFSET);
      final StorageEngineWriter storageEngineWriter = storageEngineWriter(log);
      when(storageEngineWriter.loadHOTPage(any(PageReference.class))).thenReturn(livePathLeaf);

      assertSame(livePathLeaf, resolveForTraversal(storageEngineWriter, pathReference),
          "a release in another index's page-key namespace must not refuse this leaf");
    } finally {
      log.close();
    }
  }

  /**
   * Refusing the pre-merge image is only half of the answer. The descent that reached the released
   * reference still has to continue somewhere, and the write path reads "nowhere" as "unoccupied
   * slot": it fabricates a fresh empty leaf over the reference, which keeps the slot's routing
   * partial while losing every key of it — the entries are in the merge target, and the stale slot
   * now answers them absent. The release therefore forwards the orphan's identity to the page that
   * absorbed it, and the descent continues THERE.
   */
  @Test
  void aReleasedLeafResolvesToThePageThatAbsorbedItsEntries() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage mergedAwayLeaf = newReleasableLeaf();
      when(mergedAwayLeaf.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final PageReference orphan = new PageReference();
      log.put(orphan, PageContainer.getInstance(mergedAwayLeaf, mergedAwayLeaf));

      // A copy taken by an indirect-page copy-on-write before the merge: it keeps naming the orphan.
      final PageReference staleCopy = new PageReference(orphan);

      final HOTLeafPage mergeTarget = mock(HOTLeafPage.class);
      final PageReference replacement = new PageReference();
      log.put(replacement, PageContainer.getInstance(mergeTarget, mergeTarget));

      log.releaseOrphanedHOTLeaves(INDEX_SCOPE, replacement, List.of(orphan),
          TransactionIntentLog.RELEASE_SITE_UNKNOWN);

      final StorageEngineWriter storageEngineWriter = storageEngineWriter(log);
      assertSame(mergeTarget, resolveForTraversal(storageEngineWriter, staleCopy),
          "a stale reference to a merged-away leaf must resolve to the leaf that absorbed its entries");
      verify(storageEngineWriter, never()).loadHOTPage(any(PageReference.class));
    } finally {
      log.close();
    }
  }

  /**
   * An insert whose way leads over a merged-away leaf goes on in the page that absorbed it. The
   * transaction owns that page already; only the node above the slot joins the commit (TXN-313).
   */
  @Test
  void anInsertOverAMergedAwayLeafChangesThePageThatAbsorbedIt() {
    final byte[] key = new byte[Long.BYTES];
    final TransactionIntentLog log = newLog();
    try (HOTLeafPage mergeTarget = leafWith(key)) {
      final StorageEngineWriter engine = insertingStorageEngineWriter(log);
      final PageReference root = nodeAboveAMergedAwayLeaf(log, mergeTarget, false, engine);

      final AbstractHOTIndexWriter.LeafNavigationResult navigation =
          new TestIndexWriter(engine).prepareLeafOfTreeForTest(root, key, Long.BYTES);

      final HOTIndirectPage logged = assertInstanceOf(HOTIndirectPage.class, log.get(root).getModified());
      assertSame(navigation.leafRef(), logged.getChildReference(0));
      assertSame(mergeTarget, navigation.leaf());
    } finally {
      log.close();
    }
  }

  /**
   * The page that absorbed the leaf was stored in the meantime: the insert changes a copy of it,
   * which the log holds under the slot the insert came by.
   */
  @Test
  void anInsertOverAMergedAwayLeafOwnsACopyOfTheStoredPageThatAbsorbedIt() {
    final byte[] key = new byte[Long.BYTES];
    final TransactionIntentLog log = newLog();
    try (HOTLeafPage mergeTarget = leafWith(key)) {
      final StorageEngineWriter engine = insertingStorageEngineWriter(log);
      final PageReference root = nodeAboveAMergedAwayLeaf(log, mergeTarget, true, engine);

      final AbstractHOTIndexWriter.LeafNavigationResult navigation =
          new TestIndexWriter(engine).prepareLeafOfTreeForTest(root, key, Long.BYTES);

      final HOTIndirectPage logged = assertInstanceOf(HOTIndirectPage.class, log.get(root).getModified());
      assertSame(navigation.leafRef(), logged.getChildReference(0));
      assertSame(navigation.leaf(), log.get(logged.getChildReference(0)).getModified());
      assertNotSame(mergeTarget, navigation.leaf());
      assertEquals(1, navigation.leaf().getEntryCount(), "the entries of the page that absorbed the leaf");
    } finally {
      log.close();
    }
  }

  /**
   * That copy has no older fragments under its new slot. The commit therefore stores all its entries,
   * also when the insert changed one of them or none: a posting that is there already must not make
   * the commit fail, and the entries nobody touched must not get lost. The leaf that was merged away
   * and the page that absorbed it each had older fragments; the copy names none and lists no checksum
   * of them (FMT-249).
   */
  @ParameterizedTest
  @CsvSource({"DIFFERENTIAL, 7", "DIFFERENTIAL, 9", "INCREMENTAL, 7", "INCREMENTAL, 9", "SLIDING_SNAPSHOT, 7",
      "SLIDING_SNAPSHOT, 9", "FULL, 7", "FULL, 9"})
  void aLeafThatTookTheSlotOfAMergedAwayOneIsStoredWhole(final VersioningType versioning, final long posting) {
    final byte[] key = new byte[Long.BYTES];
    final byte[] neighbour = {0, 0, 0, 0, 0, 0, 0, 1};
    final TransactionIntentLog log = newLog();
    try (HOTLeafPage mergeTarget = new HOTLeafPage(5L, 1, IndexType.PATH);
        BytesOut<?> sink = Bytes.elasticHeapByteBuffer()) {
      assertTrue(mergeTarget.put(key, posting(7)));
      assertTrue(mergeTarget.put(neighbour, posting(8)));
      final StorageEngineWriter engine = insertingStorageEngineWriter(log, versioning);
      final PageReference root = nodeAboveAMergedAwayLeaf(log, mergeTarget, true, engine);
      if (versioning != VersioningType.FULL) {
        mergeTarget.setOlderFragmentChecksums(new long[] {3});
        ((HOTIndirectPage) root.getPage()).getChildReference(0).addPageFragment(new PageFragmentKeyImpl(1, 512));
      }

      new TestIndexWriter(engine).insertForTest(root, key, posting(posting));

      final HOTIndirectPage logged = assertInstanceOf(HOTIndirectPage.class, log.get(root).getModified());
      final PageReference slot = logged.getChildReference(0);
      assertEquals(List.of(), slot.getPageFragments());
      final ResourceConfiguration configuration = engine.getResourceSession().getResourceConfig();
      PageKind.HOT_LEAF_PAGE.serializePage(configuration, sink, log.get(slot).getModified(), SerializationType.DATA);
      final ByteArrayBytesIn image = new ByteArrayBytesIn(sink.toByteArray());
      image.position(1);
      try (HOTLeafPage stored =
          (HOTLeafPage) PageKind.HOT_LEAF_PAGE.deserializePage(configuration, image, SerializationType.DATA)) {
        assertEquals(2, stored.getEntryCount());
        assertArrayEquals(posting(8), stored.getValue(stored.findEntry(neighbour)));
        assertNull(stored.getOlderFragmentChecksums());
      }
    } finally {
      log.close();
    }
  }

  /**
   * Eviction runs beside a writer and takes what it finds in the page cache. A stored leaf that the
   * writer is about to log has left the cache before it is asked whether it is still alive, so an
   * eviction after that question does not find it. The log would keep a released page otherwise.
   */
  @Test
  void evictionDoesNotFindTheStoredLeafThatTheLogTakesOver() {
    final byte[] key = new byte[Long.BYTES];
    final HOTLeafPage stored = leafWith(key, posting(5));
    final PageReference root = new PageReference().setKey(DURABLE_OFFSET);
    final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1L << 20);
    cache.put(root, stored);
    final BufferManager buffers = mock(BufferManager.class, RETURNS_DEEP_STUBS);
    final TransactionIntentLog log = new TransactionIntentLog(buffers, 64);
    when(buffers.getHOTLeafPageCache()).thenAnswer(evictionWhileTheLogTakesThePage -> {
      if (cache.containsPage(stored)) {
        cache.removePage(stored);
        stored.retire();
      }
      return cache;
    });
    try {
      final StorageEngineWriter engine = insertingStorageEngineWriter(log);
      when(engine.getBufferManager().getHOTLeafPageCache()).thenReturn(cache);
      when(engine.loadHOTPage(any(PageReference.class))).thenReturn(stored);

      new TestIndexWriter(engine).insertForTest(root, key, posting(7));

      final PageContainer logged = log.get(root);
      assertSame(stored, logged.getComplete());
      assertFalse(stored.isOrphaned(), "the log owns a live page");
      assertArrayEquals(key, stored.getFirstKey());
    } finally {
      log.close();
    }
  }

  /**
   * MEM-205. Before the log frees the frame of a leaf it asks the leaf cache whether the cache still
   * holds that leaf. The halves of a split were made in the transaction and were never cached; the
   * cache walked all of its entries for each of them. A leaf that was cached once and taken out is
   * still searched for, and a leaf the cache holds keeps its frame.
   */
  @Test
  @Verifies("MEM-205")
  void aLeafMadeInTheTransactionIsReleasedWithoutAWalkOfTheCache() {
    final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1L << 20);
    final HOTLeafPage bystander = leafWith(new byte[] {1});
    cache.put(new PageReference().setKey(DURABLE_OFFSET), bystander);
    final BufferManager buffers = mock(BufferManager.class, RETURNS_DEEP_STUBS);
    when(buffers.getHOTLeafPageCache()).thenReturn(cache);
    final TransactionIntentLog log = new TransactionIntentLog(buffers, 64);
    try {
      // Retired by a split: releaseOrphanedHOTLeaves.
      final HOTLeafPage half = leafWith(new byte[] {2});
      final PageReference halfReference = new PageReference();
      log.put(halfReference, PageContainer.getInstance(half, half));
      log.releaseOrphanedHOTLeaves(INDEX_SCOPE, null, List.of(halfReference),
          TransactionIntentLog.RELEASE_SITE_UNKNOWN);
      assertTrue(half.isClosed(), "a leaf that only the log owned is released");
      assertEquals(0, cache.membershipWalks(), "the cache is not walked for a leaf it never held");

      // Replaced in its log entry: the leaf of the old container that the new one does not use.
      final HOTLeafPage before = leafWith(new byte[] {3});
      final HOTLeafPage after = leafWith(new byte[] {4});
      final PageReference reference = new PageReference();
      log.put(reference, PageContainer.getInstance(before, before));
      log.put(reference, PageContainer.getInstance(after, after));
      assertTrue(before.isClosed(), "the leaf that lost its entry is released");
      assertFalse(after.isClosed());
      assertEquals(0, cache.membershipWalks(), "the cache is not walked for a leaf it never held");

      // A leaf that the cache held once and gave to the log is searched for, and released.
      final HOTLeafPage taken = leafWith(new byte[] {5});
      final PageReference takenKey = new PageReference().setKey(REPLACEMENT_OFFSET);
      cache.put(takenKey, taken);
      cache.removePage(taken);
      final PageReference takenReference = new PageReference();
      log.put(takenReference, PageContainer.getInstance(taken, taken));
      log.releaseOrphanedHOTLeaves(INDEX_SCOPE, null, List.of(takenReference),
          TransactionIntentLog.RELEASE_SITE_UNKNOWN);
      assertTrue(taken.isClosed());
      assertEquals(1, cache.membershipWalks(), "a leaf that was cached once gets the exact answer");

      // A leaf that the cache holds keeps its frame: the cache hands it to readers. The log takes a
      // leaf out of the cache when it logs it, so this is a leaf that was cached again afterwards.
      final PageReference sharedReference = new PageReference();
      log.put(sharedReference, PageContainer.getInstance(bystander, bystander));
      assertFalse(cache.containsPage(bystander), "the log took the leaf out of the cache");
      final long walks = cache.membershipWalks();
      cache.put(new PageReference().setKey(DURABLE_OFFSET), bystander);
      log.releaseOrphanedHOTLeaves(INDEX_SCOPE, null, List.of(sharedReference),
          TransactionIntentLog.RELEASE_SITE_UNKNOWN);
      assertFalse(bystander.isClosed(), "a leaf in the cache is not released by the log");
      assertEquals(walks, cache.membershipWalks(), "a cached leaf is found under its remembered key");
    } finally {
      log.close();
      cache.clear();
    }
  }

  /** The log refuses a changed leaf: neither page has an owner then, and no commit may follow. */
  @Test
  void aLeafThatTheLogRefusesIsReleasedAndLeavesRollbackAlone() {
    final byte[] key = new byte[Long.BYTES];
    final IllegalStateException refusal = new IllegalStateException("injected log failure");
    final TransactionIntentLog log = mock(TransactionIntentLog.class);
    doThrow(refusal).when(log).put(any(PageReference.class), any(PageContainer.class));
    final StorageEngineWriter engine = insertingStorageEngineWriter(log);
    new HOTLeafPage(0, 1, IndexType.PATH).close(); // the allocator has set itself up
    final FrameSlotAllocator frames = FrameSlotAllocator.getInstance();
    final int frameClass = FrameSlotAllocator.indexForSize(HOTLeafPage.DEFAULT_SIZE);
    final int liveBefore = frames.liveSlotCount(frameClass);
    final HOTLeafPage stored = leafWith(key, posting(5));
    when(engine.loadHOTPage(any(PageReference.class))).thenReturn(stored);
    final TestIndexWriter writer = new TestIndexWriter(engine);

    final IllegalStateException failure = assertThrows(IllegalStateException.class,
        () -> writer.insertForTest(new PageReference().setKey(DURABLE_OFFSET), key, posting(7)));

    assertSame(refusal, failure);
    verify(engine, atLeastOnce()).markTransactionRollbackOnly(same(refusal));
    assertEquals(liveBefore, frames.liveSlotCount(frameClass), "the frames of the leaf and of its copy");
  }

  /** The way of a descent is recorded in arrays of a fixed length; a deeper trie is refused. */
  @ParameterizedTest
  @CsvSource({"64, true", "65, false"})
  void aDescentTakesSixtyFourNodes(final int nodes, final boolean reachesTheLeaf) {
    final byte[] key = new byte[16];
    final TransactionIntentLog log = newLog();
    try (HOTLeafPage leaf = leafWith(key, posting(5))) {
      PageReference reference = new PageReference().setKey(DURABLE_OFFSET);
      reference.setPage(leaf);
      for (int bit = nodes - 1; bit >= 0; bit--) {
        final HOTIndirectPage node =
            HOTIndirectPage.createBiNode(100 + bit, 1, bit, reference, new PageReference().setKey(1L), nodes - bit);
        reference = new PageReference().setKey(DURABLE_OFFSET + 1 + bit);
        reference.setPage(node);
      }
      final PageReference root = reference;
      final StorageEngineWriter engine = insertingStorageEngineWriter(log);
      when(engine.loadHOTPage(any(PageReference.class))).thenReturn(leaf);
      final TestIndexWriter writer = new TestIndexWriter(engine);

      if (reachesTheLeaf) {
        writer.insertForTest(root, key, posting(5));
        assertNull(log.get(root), "nothing changed");
      } else {
        final IllegalStateException refusal =
            assertThrows(IllegalStateException.class, () -> writer.insertForTest(root, key, posting(5)));
        assertTrue(refusal.getMessage().contains("MAX_PATH_DEPTH"), refusal.getMessage());
      }
    } finally {
      log.close();
    }
  }

  /**
   * A damaged node may have no child for a key. An entry that has to be found goes to the first one;
   * an insert below another node declines, so that the key is spliced in instead.
   */
  @Test
  void aNodeWithoutAChildForTheKeySendsItToTheFirstOneOrDeclines() {
    final byte[] key = new byte[Long.BYTES];
    final TransactionIntentLog log = newLog();
    try (HOTLeafPage leaf = leafWith(key, posting(5))) {
      final PageReference first = new PageReference().setKey(DURABLE_OFFSET + 1);
      final HOTIndirectPage damaged = spy(HOTIndirectPage.createBiNode(1, 1, 0, first, new PageReference(), 1));
      doReturn(HOTIndirectPage.NOT_FOUND).when(damaged).findChildIndex(any(), anyInt());
      final PageReference root = new PageReference().setKey(DURABLE_OFFSET);
      root.setPage(damaged);
      final StorageEngineWriter engine = insertingStorageEngineWriter(log);
      when(engine.loadHOTPage(any(PageReference.class))).thenReturn(leaf);
      final TestIndexWriter writer = new TestIndexWriter(engine);

      assertFalse(writer.subInsertForTest(root, key, posting(7)));
      assertNull(log.get(root), "a declined insert leaves nothing in the log");

      final AbstractHOTIndexWriter.LeafNavigationResult route = writer.prepareLeafOfTreeForTest(root, key, Long.BYTES);
      assertEquals(0, route.pathChildIndices()[0]);
      assertArrayEquals(key, route.leaf().getFirstKey());
    } finally {
      log.close();
    }
  }

  /** The same when that page was split before it was stored, and is a node now. */
  @Test
  void anInsertOverAMergedAwayLeafOwnsACopyOfTheStoredNodeThatTookItsPlace() {
    final byte[] key = new byte[Long.BYTES];
    final TransactionIntentLog log = newLog();
    try (HOTLeafPage half = leafWith(key)) {
      final StorageEngineWriter engine = insertingStorageEngineWriter(log);
      final PageReference halfReference = new PageReference();
      log.put(halfReference, PageContainer.getInstance(half, half));
      final HOTIndirectPage split =
          HOTIndirectPage.createBiNode(6L, 1, 1, halfReference, new PageReference().setKey(DURABLE_OFFSET + 2), 1);
      final PageReference root = nodeAboveAMergedAwayLeaf(log, split, true, engine);

      final AbstractHOTIndexWriter.LeafNavigationResult navigation =
          new TestIndexWriter(engine).prepareLeafOfTreeForTest(root, key, Long.BYTES);

      final HOTIndirectPage logged = assertInstanceOf(HOTIndirectPage.class, log.get(root).getModified());
      final HOTIndirectPage owned =
          assertInstanceOf(HOTIndirectPage.class, log.get(logged.getChildReference(0)).getModified());
      assertNotSame(split, owned);
      assertSame(navigation.leafRef(), owned.getChildReference(0));
      assertSame(half, navigation.leaf());
    } finally {
      log.close();
    }
  }

  /**
   * The same forwarding, one identity erasure later. Once the shared handle has published a durable
   * offset the reference names no entry at all, so only the reloaded page's own key still says the
   * leaf was merged away — and that key is what names the replacement.
   */
  @Test
  void aReleasedLeafResolvesToItsReplacementAfterItsReferenceLostItsLogIdentity() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage mergedAwayLeaf = newReleasableLeaf();
      when(mergedAwayLeaf.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final PageReference orphan = new PageReference();
      log.put(orphan, PageContainer.getInstance(mergedAwayLeaf, mergedAwayLeaf));
      final PageReference staleCopy = new PageReference(orphan);

      final HOTLeafPage mergeTarget = mock(HOTLeafPage.class);
      final PageReference replacement = new PageReference();
      log.put(replacement, PageContainer.getInstance(mergeTarget, mergeTarget));

      log.releaseOrphanedHOTLeaves(INDEX_SCOPE, replacement, List.of(orphan),
          TransactionIntentLog.RELEASE_SITE_UNKNOWN);

      PageReference.completeTransactionLogReference(staleCopy.transactionLogReference(), DURABLE_OFFSET);
      staleCopy.refreshTransactionLogReference();
      assertEquals(DURABLE_OFFSET, staleCopy.getKey());

      final HOTLeafPage preMergeImage = mock(HOTLeafPage.class);
      when(preMergeImage.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final StorageEngineWriter storageEngineWriter = storageEngineWriter(log);
      when(storageEngineWriter.loadHOTPage(any(PageReference.class))).thenReturn(preMergeImage);

      assertSame(mergeTarget, resolveForTraversal(storageEngineWriter, staleCopy),
          "the durable pre-merge image must be replaced by the page that absorbed its entries");
    } finally {
      log.close();
    }
  }

  /**
   * The forwarding has to outlive the replacement's own log identity, which is as perishable as the
   * orphan's. The pinned trie spills HOT leaves mid-transaction: the merge target's shared handle
   * publishes a durable offset and {@code refreshTransactionLogReference()} drops its log key on the
   * spot, so a merge running afterwards can name no {@code (generation, logKey)} for it at all. A
   * forwarding recorded as that identity is then no forwarding — the descent dead-ends exactly as if
   * the merge had named nothing, and the empty-slot arm refuses. Whether the spill has happened yet
   * is pure IO timing, which is why this only ever surfaced on the {@code windows-latest / query}
   * lane, as {@code "descent reached a released leaf with no replacement to forward to"}.
   */
  @Test
  void aReleasedLeafResolvesToAReplacementThatAlreadySpilledToADurableOffset() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage mergedAwayLeaf = newReleasableLeaf();
      when(mergedAwayLeaf.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final PageReference orphan = new PageReference();
      log.put(orphan, PageContainer.getInstance(mergedAwayLeaf, mergedAwayLeaf));
      final PageReference staleCopy = new PageReference(orphan);

      final HOTLeafPage mergeTarget = mock(HOTLeafPage.class);
      final PageReference replacement = new PageReference();
      log.put(replacement, PageContainer.getInstance(mergeTarget, mergeTarget));
      // The spill, before the merge: from here the merge target names no log entry, only a disk offset.
      PageReference.completeTransactionLogReference(replacement.transactionLogReference(), REPLACEMENT_OFFSET);
      assertTrue(replacement.refreshTransactionLogReference(), "the merge target must now be a disk reference");
      assertEquals(Constants.NULL_ID_INT, replacement.getLogKey());

      log.releaseOrphanedHOTLeaves(INDEX_SCOPE, replacement, List.of(orphan),
          TransactionIntentLog.RELEASE_SITE_UNKNOWN);

      final StorageEngineWriter storageEngineWriter = storageEngineWriter(log);
      when(storageEngineWriter.loadHOTPage(
          argThat(loaded -> loaded != null && loaded.getKey() == REPLACEMENT_OFFSET))).thenReturn(mergeTarget);

      assertSame(mergeTarget, resolveForTraversal(storageEngineWriter, staleCopy),
          "a replacement that spilled to a durable offset before the merge must still be forwarded to");
    } finally {
      log.close();
    }
  }

  /**
   * And when the descent still ends on a released leaf — a merge that named no replacement — the
   * empty-slot arm must NOT answer with a fresh leaf. Doing so is what turns a recoverable stale
   * reference into a silently truncated trie: the slot keeps routing its partial and answers every
   * key of it absent, and the first later insert whose mismatch bit reaches an ancestor's
   * discriminative bit fails as an unplaceable branch.
   */
  @Test
  void aDescentEndingOnAReleasedLeafRefusesToFabricateAnEmptyLeaf() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage mergedAwayLeaf = newReleasableLeaf();
      when(mergedAwayLeaf.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final PageReference orphan = new PageReference();
      log.put(orphan, PageContainer.getInstance(mergedAwayLeaf, mergedAwayLeaf));

      log.releaseOrphanedHOTLeaves(INDEX_SCOPE, null, List.of(orphan), TransactionIntentLog.RELEASE_SITE_UNKNOWN);

      final StorageEngineWriter storageEngineWriter = mock(StorageEngineWriter.class, RETURNS_DEEP_STUBS);
      when(storageEngineWriter.getLog()).thenReturn(log);
      when(storageEngineWriter.getRevisionNumber()).thenReturn(1);
      when(storageEngineWriter.getActualRevisionRootPage()).thenReturn(mock(RevisionRootPage.class));
      stubPathPageKeyAllocator(storageEngineWriter);

      final TestIndexWriter writer = new TestIndexWriter(storageEngineWriter);
      final IllegalStateException failure = assertThrows(IllegalStateException.class,
          () -> writer.prepareLeafOfTreeForTest(orphan, new byte[Long.BYTES], Long.BYTES),
          "a released leaf must not be answered with a fabricated empty leaf");
      assertTrue(failure.getMessage().contains("released leaf"), failure.getMessage());
    } finally {
      log.close();
    }
  }

  /**
   * The regression this test exists for: an unresolvable log entry is NOT proof that a merge released
   * its leaf, and treating it as one dead-ends a descent that had somewhere perfectly good to go.
   *
   * <p>
   * {@code publishPinnedSpillCandidate} closes the exact container it has just written out to a
   * durable offset — that is how the pinned-trie spill hands a HOT leaf to storage mid-transaction —
   * and it merges nothing away, so it records no forwarding link and blacklists no page key. An entry
   * still holding that closed leaf therefore looks byte-identical to a merged-away one from the
   * reference's side, while its durable image is the leaf's CURRENT content, not a pre-merge one.
   * Refusing it ended the {@code windows-latest / query} lane's transaction with
   * {@code "descent reached a released leaf with no replacement to forward to"} — the same message a
   * genuine merge dead end produces, which is why successive fixes to the FORWARDING never moved it.
   * </p>
   */
  @Test
  void aLeafClosedWithoutAMergeStillReloadsItsDurableImage() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage spilledLeaf = newReleasableLeaf();
      when(spilledLeaf.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final PageReference reference = new PageReference();
      log.put(reference, PageContainer.getInstance(spilledLeaf, spilledLeaf));
      // The spill: the bytes are on disk under this offset, and the container it wrote out is closed.
      reference.setKey(DURABLE_OFFSET);
      spilledLeaf.close();
      assertTrue(log.namesReleasedHOTLeafEntry(reference), "the entry must now be unresolvable");

      // What the offset addresses is the leaf's LIVE content — the spill is what put it there.
      final HOTLeafPage durableImage = mock(HOTLeafPage.class);
      when(durableImage.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final StorageEngineWriter storageEngineWriter = storageEngineWriter(log);
      when(storageEngineWriter.loadHOTPage(any(PageReference.class))).thenReturn(durableImage);

      assertSame(durableImage, resolveForTraversal(storageEngineWriter, reference),
          "a leaf closed without an incremental merge must still reload its durable image");
    } finally {
      log.close();
    }
  }

  /**
   * The same page key, once a merge really has released it: the blacklist — not the entry's
   * resolvability — is what decides, so the durable image is still refused here.
   */
  @Test
  void theSamePageKeyIsStillRefusedOnceAMergeHasReleasedIt() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage mergedAwayLeaf = newReleasableLeaf();
      when(mergedAwayLeaf.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final PageReference reference = new PageReference();
      log.put(reference, PageContainer.getInstance(mergedAwayLeaf, mergedAwayLeaf));
      reference.setKey(DURABLE_OFFSET);

      log.releaseOrphanedHOTLeaves(INDEX_SCOPE, null, List.of(reference), TransactionIntentLog.RELEASE_SITE_UNKNOWN);

      final StorageEngineWriter storageEngineWriter = storageEngineWriter(log);
      when(storageEngineWriter.loadHOTPage(any(PageReference.class))).thenReturn(mock(HOTLeafPage.class));

      assertNull(resolveForTraversal(storageEngineWriter, reference),
          "a merge-released page key must still refuse its pre-merge durable image");
      verify(storageEngineWriter, never()).loadHOTPage(any(PageReference.class));
    } finally {
      log.close();
    }
  }

  /**
   * A copy of a spilled entry's reference must reload through the reference the LOG owns.
   *
   * <p>
   * The {@code windows-latest / query} lane's remaining dead end, and the one no fix to the merge
   * FORWARDING could move — which is why the failure message stayed byte-identical across three
   * rounds that each closed a different forwarding door. A pinned-trie spill writes a HOT leaf out
   * mid-transaction, applies the durable offset to the reference the log holds for that entry, and
   * closes the exact container it wrote. Every indirect-page copy-on-write deep-copies its child
   * references, so the reference the trie routes through can be a copy taken before that publication:
   * it names the now-unresolvable entry, carries no offset of its own, and
   * {@code refreshTransactionLogReference()} has no completed handle to follow. Nothing MOVED — the
   * page is exactly where the spill put it — so the descent has to reach it through the owning
   * reference rather than dead-end on the copy.
   * </p>
   */
  @Test
  void aCopyOfASpilledEntrysReferenceReloadsThroughTheReferenceTheLogOwns() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage spilledLeaf = newReleasableLeaf();
      when(spilledLeaf.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final PageReference owningReference = new PageReference();
      log.put(owningReference, PageContainer.getInstance(spilledLeaf, spilledLeaf));

      // What the trie routes through: an independent copy taken before the spill published anything.
      final PageReference copyHeldByTheTrie = new PageReference(owningReference);

      // The spill: the bytes are on disk under an offset applied to the OWNING reference, and the
      // container it wrote out is closed. The copy learns neither.
      owningReference.setKey(DURABLE_OFFSET);
      spilledLeaf.close();
      assertTrue(log.namesReleasedHOTLeafEntry(copyHeldByTheTrie), "the copy still names the closed entry");
      assertEquals(Constants.NULL_ID_LONG, copyHeldByTheTrie.getKey(),
          "the copy is what this test is about: it never received the spill's durable offset");

      // What the offset addresses is the leaf's LIVE content — the spill is what put it there.
      final HOTLeafPage durableImage = mock(HOTLeafPage.class);
      when(durableImage.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final StorageEngineWriter storageEngineWriter = storageEngineWriter(log);
      when(storageEngineWriter.loadHOTPage(any(PageReference.class))).thenReturn(durableImage);

      assertSame(durableImage, resolveForTraversal(storageEngineWriter, copyHeldByTheTrie),
          "a copy that never received the spill's offset must resolve through the reference the log owns");
    } finally {
      log.close();
    }
  }

  /**
   * The refusal itself is unchanged where it belongs: a MERGE that named no replacement really did
   * move this slot's keys into a sibling, so answering {@code null} would hand the empty-slot arm the
   * one value it reads as permission to fabricate a leaf over a slot that still routes for them.
   */
  @Test
  void aMergedAwayEntryWithNoReplacementIsStillRefusedRatherThanFabricated() {
    final TransactionIntentLog log = newLog();
    try {
      final HOTLeafPage closedLeaf = newReleasableLeaf();
      when(closedLeaf.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
      final PageReference reference = new PageReference();
      log.put(reference, PageContainer.getInstance(closedLeaf, closedLeaf));
      log.releaseOrphanedHOTLeaves(INDEX_SCOPE, null, List.of(reference), TransactionIntentLog.RELEASE_SITE_UNKNOWN);

      final StorageEngineWriter storageEngineWriter = mock(StorageEngineWriter.class, RETURNS_DEEP_STUBS);
      when(storageEngineWriter.getLog()).thenReturn(log);
      when(storageEngineWriter.getRevisionNumber()).thenReturn(1);
      when(storageEngineWriter.getActualRevisionRootPage()).thenReturn(mock(RevisionRootPage.class));
      stubPathPageKeyAllocator(storageEngineWriter);

      final TestIndexWriter writer = new TestIndexWriter(storageEngineWriter);
      final IllegalStateException failure = assertThrows(IllegalStateException.class,
          () -> writer.prepareLeafOfTreeForTest(reference, new byte[Long.BYTES], Long.BYTES),
          "a merged-away entry with no replacement must not be answered with a fabricated leaf");
      assertTrue(failure.getMessage().contains("released leaf"), failure.getMessage());
    } finally {
      log.close();
    }
  }

  private static @Nullable Page resolveForTraversal(final StorageEngineWriter storageEngineWriter,
      final PageReference reference) {
    final TestIndexWriter writer = new TestIndexWriter(storageEngineWriter);
    try {
      final Method method =
          AbstractHOTIndexWriter.class.getDeclaredMethod("resolveHOTPageForTraversal", PageReference.class);
      method.setAccessible(true);
      return (Page) method.invoke(writer, reference);
    } catch (final InvocationTargetException invocationFailure) {
      final Throwable cause = invocationFailure.getCause();
      if (cause instanceof RuntimeException runtimeFailure) {
        throw runtimeFailure;
      }
      if (cause instanceof Error error) {
        throw error;
      }
      throw new AssertionError(cause);
    } catch (final ReflectiveOperationException reflectionFailure) {
      throw new AssertionError(reflectionFailure);
    }
  }

  /** A mock whose {@code close()} reports through {@code isClosed()}/{@code isOrphaned()}. */
  private static HOTLeafPage newReleasableLeaf() {
    final HOTLeafPage leaf = mock(HOTLeafPage.class);
    final AtomicBoolean released = new AtomicBoolean();
    doAnswer(invocation -> {
      released.set(true);
      return null;
    }).when(leaf).close();
    when(leaf.isClosed()).thenAnswer(invocation -> released.get());
    when(leaf.isOrphaned()).thenAnswer(invocation -> released.get());
    return leaf;
  }

  private static HOTLeafPage leafWith(final byte[] key) {
    return leafWith(key, new byte[] {42});
  }

  private static HOTLeafPage leafWith(final byte[] key, final byte[] value) {
    final HOTLeafPage leaf = new HOTLeafPage(5L, 1, IndexType.PATH);
    assertTrue(leaf.put(key, value));
    return leaf;
  }

  /**
   * A stored node whose first child is a leaf that was merged into {@code replacement}.
   *
   * @param stored whether the log has stored the replacement already
   */
  private static PageReference nodeAboveAMergedAwayLeaf(final TransactionIntentLog log, final Page replacement,
      final boolean stored, final StorageEngineWriter storageEngineWriter) {
    final HOTLeafPage mergedAwayLeaf = newReleasableLeaf();
    when(mergedAwayLeaf.getPageKey()).thenReturn(MERGED_AWAY_PAGE_KEY);
    final PageReference orphan = new PageReference();
    log.put(orphan, PageContainer.getInstance(mergedAwayLeaf, mergedAwayLeaf));
    final PageReference sibling = new PageReference().setKey(DURABLE_OFFSET + 1);
    final HOTIndirectPage node = HOTIndirectPage.createBiNode(1, 1, 0, new PageReference(orphan), sibling, 2);
    final PageReference replacementReference = new PageReference();
    log.put(replacementReference, PageContainer.getInstance(replacement, replacement));
    if (stored) {
      PageReference.completeTransactionLogReference(replacementReference.transactionLogReference(), REPLACEMENT_OFFSET);
      assertTrue(replacementReference.refreshTransactionLogReference());
      when(storageEngineWriter.loadHOTPage(
          argThat(loaded -> loaded != null && loaded.getKey() == REPLACEMENT_OFFSET))).thenReturn(replacement);
    }
    log.releaseOrphanedHOTLeaves(INDEX_SCOPE, replacementReference, List.of(orphan),
        TransactionIntentLog.RELEASE_SITE_UNKNOWN);
    final PageReference root = new PageReference().setKey(DURABLE_OFFSET);
    root.setPage(node);
    return root;
  }

  private static byte[] posting(final long nodeKey) {
    final NodeReferences references = new NodeReferences();
    references.addNodeKey(nodeKey);
    return NodeReferencesSerializer.serialize(references);
  }

  private static StorageEngineWriter insertingStorageEngineWriter(final TransactionIntentLog log) {
    return insertingStorageEngineWriter(log, VersioningType.FULL);
  }

  private static StorageEngineWriter insertingStorageEngineWriter(final TransactionIntentLog log,
      final VersioningType versioning) {
    final StorageEngineWriter storageEngineWriter = mock(StorageEngineWriter.class, RETURNS_DEEP_STUBS);
    when(storageEngineWriter.getLog()).thenReturn(log);
    when(storageEngineWriter.getRevisionNumber()).thenReturn(2);
    when(storageEngineWriter.getActualRevisionRootPage()).thenReturn(mock(RevisionRootPage.class));
    final ResourceConfiguration configuration =
        ResourceConfiguration.newBuilder("resource").versioningApproach(versioning).build();
    when(storageEngineWriter.getResourceSession().getResourceConfig()).thenReturn(configuration);
    return storageEngineWriter;
  }

  private static TransactionIntentLog newLog() {
    return new TransactionIntentLog(mock(BufferManager.class, RETURNS_DEEP_STUBS), 64);
  }

  private static void stubPathPageKeyAllocator(final StorageEngineWriter storageEngineWriter) {
    final PathPage pathPage = mock(PathPage.class);
    // doReturn/when, not when(...).thenReturn: the writer mocks here use RETURNS_DEEP_STUBS, and
    // prepareSecondaryIndexPage's return type erases to Page — so inside when(...) the deep-stub
    // answer hands back a Page mock that javac's inserted checkcast to PathPage rejects before the
    // stubbing exists. The doReturn form invokes the method in statement position, where no cast is
    // inserted, and installs the answer without consulting the deep-stub default.
    doReturn(pathPage).when(storageEngineWriter).prepareSecondaryIndexPage(IndexType.PATH);
    when(pathPage.incrementAndGetMaxHotPageKey(0)).thenReturn(ALLOCATED_PAGE_KEY);
  }

  private static StorageEngineWriter storageEngineWriter(final TransactionIntentLog log) {
    final StorageEngineWriter storageEngineWriter = mock(StorageEngineWriter.class);
    when(storageEngineWriter.getLog()).thenReturn(log);
    return storageEngineWriter;
  }

  private static final class TestIndexWriter extends AbstractHOTIndexWriter<Long> {
    private byte[] keyBuffer = new byte[Long.BYTES];

    private TestIndexWriter(final StorageEngineWriter storageEngineWriter) {
      super(storageEngineWriter, IndexType.PATH, 0);
    }

    @Override
    protected byte[] getKeyBuffer() {
      return keyBuffer;
    }

    @Override
    protected void setKeyBuffer(final byte[] newBuffer) {
      keyBuffer = newBuffer;
    }

    @Override
    protected int serializeKey(final Long key, final byte[] buffer, final int offset) {
      return 0;
    }

    /** The index page has no bearing on which page key a fresh leaf gets; skip its copy-on-write. */
    @Override
    protected void prepareIndexPage() {
      // no-op
    }

    LeafNavigationResult prepareLeafOfTreeForTest(final PageReference rootRef, final byte[] keyBuf, final int keyLen) {
      return prepareLeafOfTree(rootRef, keyBuf, keyLen);
    }

    boolean subInsertForTest(final PageReference subtree, final byte[] key, final byte[] value) {
      try {
        final Method method = AbstractHOTIndexWriter.class.getDeclaredMethod("subInsertAt", PageReference.class,
            byte[].class, int.class, byte[].class, int.class);
        method.setAccessible(true);
        return (boolean) method.invoke(this, subtree, key, key.length, value, value.length);
      } catch (final ReflectiveOperationException failure) {
        throw new AssertionError(failure);
      }
    }

    void insertForTest(final PageReference rootRef, final byte[] key, final byte[] value) {
      rootReference = rootRef;
      doIndex(key, key.length, value, value.length);
    }
  }
}
