/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.RevisionEpochTracker;
import io.sirix.access.trx.RevisionEpochTracker.Ticket;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.access.trx.page.RevisionRootPageReader;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.io.Reader;
import io.sirix.page.IndirectPage;
import io.sirix.page.PageReference;
import io.sirix.page.UberPage;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** MEM-303: who keeps an indirect page of a HOT trie that a transaction loads. */
final class SharedIndirectPageTest {

  private final Reader storage = mock(Reader.class);
  private final HOTIndirectPage stored = ParentPages.hotIndirectPage(32, 31);

  @BeforeEach
  void storageHoldsOneIndirectPage() {
    when(storage.read(any(PageReference.class), any(ResourceConfiguration.class))).thenReturn(stored);
  }

  @Test
  @Verifies("MEM-303")
  void readersShareOnePageThroughTheCacheAndReadItOnce() {
    final PageCache cache = new PageCache(100, 4_000_000L);
    try (NodeStorageEngineReader reader = reader(cache, null)) {
      final PageReference first = new PageReference().setKey(4096L);
      final PageReference second = new PageReference().setKey(4096L);
      assertSame(stored, reader.loadHOTPage(first));
      assertSame(stored, first.getPage());
      assertSame(stored, reader.loadHOTPage(second));
      assertSame(stored, second.getPage(), "a later read goes through the reference");
      assertEquals(1, cache.asMap().size());
      assertTrue(cache.asMap().containsValue(stored));
    }
    verify(storage, times(1)).read(any(PageReference.class), any(ResourceConfiguration.class));
  }

  @Test
  @Verifies("MEM-303")
  void aWriterKeepsThePageToItself() {
    final PageCache cache = new PageCache(100, 4_000_000L);
    try (NodeStorageEngineReader reader = reader(cache, mock(TransactionIntentLog.class))) {
      final PageReference reference = new PageReference().setKey(4096L);
      assertSame(stored, reader.loadHOTPage(reference));
      assertSame(stored, reference.getPage());
      assertEquals(0, cache.asMap().size());
    }
  }

  /**
   * Item 1: the page did not fit, so only the cached parent keeps it, until the next page is put in.
   */
  @Test
  @Verifies("MEM-303")
  void aPageTheCacheGaveUpIsReleasedByTheCachedParentThatPointsAtIt() {
    final PageCache cache = new PageCache(100, stored.retainedHeapBytes());
    final IndirectPage parent = ParentPages.indirectPage(1, 0);
    final PageReference reference = parent.getOrCreateReference(0);
    cache.put(new PageReference().setKey(1L), parent);
    try (NodeStorageEngineReader reader = reader(cache, null)) {
      assertSame(stored, reader.loadHOTPage(reference));
      assertSame(stored, reference.getPage(), "the reader can go on through the reference");
    }
    cache.put(new PageReference().setKey(2L), new IndirectPage());
    assertNull(reference.getPage());
    assertTrue(RetainedHeapCounter.retainedByParentPages(cache) <= cache.maxBytes());
  }

  private NodeStorageEngineReader reader(final PageCache cache, final @Nullable TransactionIntentLog log) {
    final InternalResourceSession<?, ?> session = mock(InternalResourceSession.class);
    final RevisionEpochTracker tracker = mock(RevisionEpochTracker.class);
    when(tracker.register(anyInt())).thenReturn(mock(Ticket.class));
    when(session.getRevisionEpochTracker()).thenReturn(tracker);
    when(session.getResourceConfig()).thenReturn(new ResourceConfiguration.Builder("shared").build());
    final BufferManager buffers = mock(BufferManager.class);
    when(buffers.getPageCache()).thenReturn(cache);
    when(buffers.getHOTLeafPageCache()).thenReturn(new EmptyCache<>());
    when(buffers.getHOTLeafFragmentCache()).thenReturn(new EmptyCache<>());
    return new NodeStorageEngineReader(1, session, new UberPage(), 1, storage, buffers,
        mock(RevisionRootPageReader.class), log);
  }
}
