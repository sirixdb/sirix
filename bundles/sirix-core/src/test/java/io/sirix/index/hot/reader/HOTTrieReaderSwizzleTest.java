/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.reader;

import io.sirix.api.StorageEngineReader;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * MEM-303 item 5: a read-only transaction points a reference at a parent page only where a page
 * that was evicted meanwhile is reported, which is the storage engine reader.
 */
final class HOTTrieReaderSwizzleTest {

  private final StorageEngineReader storage = mock(StorageEngineReader.class);

  private final HOTIndirectPage indirect = HOTIndirectPage.createBiNode(7L, 1, 0, stored(1L), stored(2L), 1);

  @AfterEach
  void restorePrefetching() {
    HOTTrieReader.setPrefetchParallelismForTest(0);
  }

  @Test
  @Verifies("MEM-303")
  void aParentPageEvictedWhileItIsHandedOverIsNotPutBackOnItsReference() {
    final PageReference reference = stored(3L);
    evictionReleasesThePageBeforeTheLoadReturns();
    try (HOTTrieReader reader = new HOTTrieReader(storage)) {
      assertSame(indirect, reader.resolvePage(reference), "the reader goes on with the page");
    }
    assertNull(reference.getPage());
  }

  @Test
  @Verifies("MEM-303")
  void aPrefetchedParentPageEvictedMeanwhileIsNotPutBackOnItsReference() throws Exception {
    HOTTrieReader.setPrefetchParallelismForTest(1);
    final PageReference sibling = stored(3L);
    evictionReleasesThePageBeforeTheLoadReturns();
    prefetchWhileReadingTheLeafBeside(sibling);
    assertNull(sibling.getPage());
  }

  /** That is what the prefetch is for: the traversal goes on to the sibling without a second load. */
  @Test
  void aPrefetchedLeafIsNotLoadedAgain() throws Exception {
    HOTTrieReader.setPrefetchParallelismForTest(1);
    final PageReference sibling = stored(3L);
    try (HOTLeafPage prefetched = new HOTLeafPage(3L, 1, IndexType.CAS)) {
      when(storage.loadHOTPage(sibling)).thenReturn(prefetched);
      prefetchWhileReadingTheLeafBeside(sibling);
      try (HOTTrieReader reader = new HOTTrieReader(storage)) {
        assertSame(prefetched, reader.resolvePage(sibling));
      }
      verify(storage, times(1)).loadHOTPage(sibling);
    }
  }

  /** The pages of a writer are not shared, so nobody else points its references at them. */
  @Test
  void aWriterKeepsTheParentPageItLoaded() {
    final PageReference reference = stored(3L);
    when(storage.hasTrxIntentLog()).thenReturn(true);
    when(storage.loadHOTPage(any())).thenReturn(indirect);
    try (HOTTrieReader reader = new HOTTrieReader(storage)) {
      assertSame(indirect, reader.resolvePage(reference));
    }
    assertSame(indirect, reference.getPage());
  }

  /** Returns when the prefetch of the sibling has ended. */
  private void prefetchWhileReadingTheLeafBeside(final PageReference sibling) throws Exception {
    try (HOTLeafPage leaf = new HOTLeafPage(9L, 1, IndexType.CAS); HOTTrieReader reader = new HOTTrieReader(storage)) {
      final PageReference first = stored(4L);
      first.setPage(leaf);
      final PageReference root = new PageReference();
      root.setPage(HOTIndirectPage.createBiNode(8L, 1, 0, first, sibling, 2));
      assertSame(leaf, reader.navigateToLeftmostLeaf(root));
      verify(storage, timeout(60_000)).loadHOTPage(sibling);
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
      while (HOTTrieReader.getPrefetchAvailablePermitsForTest() == 0) {
        assertTrue(System.nanoTime() < deadline, "the prefetch must end");
        Thread.onSpinWait();
      }
    }
  }

  /**
   * What the storage engine reader does, and another thread's sweep of the page cache right after.
   */
  private void evictionReleasesThePageBeforeTheLoadReturns() {
    when(storage.loadHOTPage(any())).thenAnswer(call -> {
      final PageReference reference = call.getArgument(0);
      reference.setPage(indirect);
      reference.clearPageIfSame(indirect);
      return indirect;
    });
  }

  private static PageReference stored(final long offset) {
    return new PageReference().setKey(offset);
  }
}
