package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.cache.BufferManager;
import io.sirix.cache.EmptyCache;
import io.sirix.cache.ShardedPageCache;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.io.Reader;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.PageReference;
import io.sirix.page.ProjectionIndexPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.UberPage;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.lang.foreign.Arena;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.when;

public final class NodeStorageEngineReaderTest {

  private enum FragmentRoute {
    FULL, SINGLE, CHAIN_HEAD, CHAIN_OLDER
  }

  /** MEM-202: a fragment load transfers its guards only when it returns usable pages. */
  @Test
  public void completeFragmentRefusalReturnsTheGuardToItsCache() {
    for (final FragmentRoute route : FragmentRoute.values()) {
      final VersioningType versioning = route == FragmentRoute.FULL
          ? VersioningType.FULL
          : VersioningType.INCREMENTAL;
      final boolean chain = route == FragmentRoute.CHAIN_HEAD || route == FragmentRoute.CHAIN_OLDER;
      final ResourceConfiguration config =
          new ResourceConfiguration.Builder("fragment-refusal").versioningApproach(versioning).build();
      final InternalResourceSession<?, ?> session = createResourceManagerMock();
      when(session.getResourceConfig()).thenReturn(config);
      final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(0);
      final BufferManager buffer = mock(BufferManager.class);
      when(buffer.getRecordPageCache()).thenReturn(cache);
      when(buffer.getRecordPageFragmentCache()).thenReturn(cache);
      final Reader storage = mock(Reader.class);
      final RevisionRootPageReader roots = mock(RevisionRootPageReader.class);
      final RevisionRootPage root = mock(RevisionRootPage.class);
      when(root.getRevision()).thenReturn(2);
      when(roots.loadRevisionRootPage(any(StorageEngineReader.class), eq(2))).thenReturn(root);
      try (Arena arena = Arena.ofConfined();
          KeyValueLeafPage page =
              spy(new KeyValueLeafPage(1L, IndexType.DOCUMENT, config, 2, arena.allocate(65536), null));
          KeyValueLeafPage older = new KeyValueLeafPage(1L, IndexType.DOCUMENT, config, 1, arena.allocate(65536), null);
          var reader = new NodeStorageEngineReader(1, session, new UberPage(), 2, storage, buffer, roots,
              mock(TransactionIntentLog.class))) {
        // The decoder's public marker says that the selected page still owes dictionary resolution.
        page.setHasGlobalStringTags(route != FragmentRoute.CHAIN_OLDER);
        older.setHasGlobalStringTags(route == FragmentRoute.CHAIN_OLDER);
        if (chain) {
          page.setOlderFragmentChecksums(new long[] {0x88L});
        }
        final AssertionError releaseFailure = new AssertionError("release after returning the pin");
        doAnswer(invocation -> {
          invocation.callRealMethod();
          throw releaseFailure;
        }).when(page).releaseGuard();
        when(storage.read(any(PageReference.class), eq(config))).thenAnswer(
            invocation -> ((PageReference) invocation.getArgument(0)).getKey() == 8192
                ? older
                : page);
        when(storage.read(any(PageReference[].class), eq(config))).thenReturn(new KeyValueLeafPage[] {older});
        final PageReference reference = new PageReference().setKey(4096);
        if (chain) {
          reference.setPageFragments(List.of(new PageFragmentKeyImpl(1, 8192)));
        }
        try {
          final IllegalStateException failure =
              assertThrows(IllegalStateException.class, () -> reader.getPageFragments(reference));
          assertEquals("a refused load must transfer no guard to a caller", 0, page.getGuardCount());
          assertEquals("failure after loading older fragments must release their guards too", 0, older.getGuardCount());
          assertSame(releaseFailure, failure.getSuppressed()[0]);

          // A normal load transfers one guard per returned page, including a cached retry.
          doCallRealMethod().when(page).releaseGuard();
          page.setHasGlobalStringTags(false);
          older.setHasGlobalStringTags(false);
          final var result = reader.getPageFragments(reference);
          assertEquals(chain
              ? 2
              : 1, result.pages().size());
          assertSame(page, result.pages().getFirst());
          assertEquals(1, page.getGuardCount());
          assertEquals(chain
              ? 1
              : 0, older.getGuardCount());
          page.releaseGuard();
          if (chain) {
            older.releaseGuard();
          }
        } finally {
          doCallRealMethod().when(page).releaseGuard();
          while (page.getGuardCount() > 0) {
            page.releaseGuard();
          }
          while (older.getGuardCount() > 0) {
            older.releaseGuard();
          }
          cache.clear();
        }
      }
    }
  }

  /**
   * JAPI-103: a reader that is closed while it opens the reader of its derived indexes closes that
   * one, too.
   */
  @Test
  public void aReaderClosedWhileItOpensItsDerivedReaderKeepsNone() {
    for (final StorageEngineReader derived : new StorageEngineReader[] {mock(StorageEngineReader.class), null}) {
      final InternalResourceSession<?, ?> session = createResourceManagerMock();
      final NodeStorageEngineReader reader = new NodeStorageEngineReader(1, session, new UberPage(), 0,
          mock(Reader.class), mock(BufferManager.class), mock(RevisionRootPageReader.class), null);
      when(session.openDerivedIndexReader(reader)).thenAnswer(invocation -> {
        reader.close();
        return derived;
      });
      assertThrows(IllegalStateException.class, reader::getDerivedIndexReader);
      if (derived != null) {
        verify(derived).close();
      }
    }
  }

  /** The reader of the derived indexes is opened once and closed with its owner. */
  @Test
  public void theDerivedReaderIsOpenedOnceAndClosedWithItsOwner() {
    final InternalResourceSession<?, ?> session = createResourceManagerMock();
    final StorageEngineReader derived = mock(StorageEngineReader.class);
    try (final var reader = new NodeStorageEngineReader(1, session, new UberPage(), 0, mock(Reader.class),
        mock(BufferManager.class), mock(RevisionRootPageReader.class), null)) {
      when(session.openDerivedIndexReader(reader)).thenReturn(derived);
      assertSame(derived, reader.getDerivedIndexReader());
      assertSame(derived, reader.getDerivedIndexReader());
      verify(session).openDerivedIndexReader(reader);
    }
    verify(derived).close();
  }

  @Test
  public void testPageKey() {
    final InternalResourceSession<?, ?> resourceManagerMock = createResourceManagerMock();

    try (final var trx = new NodeStorageEngineReader(1, resourceManagerMock, new UberPage(), 0, mock(Reader.class),
        mock(BufferManager.class), mock(RevisionRootPageReader.class), mock(TransactionIntentLog.class))) {
      assertEquals(0, trx.pageKey(1, IndexType.DOCUMENT));
      assertEquals(1023 / Constants.NDP_NODE_COUNT, trx.pageKey(1023, IndexType.DOCUMENT));
      assertEquals(1024 / Constants.NDP_NODE_COUNT, trx.pageKey(1024, IndexType.DOCUMENT));
    }
  }

  @Test
  public void testRecordPageOffset() {
    Assert.assertEquals(1, StorageEngineReader.recordPageOffset(1));
    assertEquals(Constants.NDP_NODE_COUNT - 1, StorageEngineReader.recordPageOffset(1023));
  }

  @Test
  public void genericRecordRouteRejectsProjectionIndexesWithoutMaterializingAReference() {
    final InternalResourceSession<?, ?> resourceManagerMock = createResourceManagerMock();
    final RevisionRootPage revisionRootPage = new RevisionRootPage();
    final ProjectionIndexPage projectionIndexPage =
        (ProjectionIndexPage) revisionRootPage.getProjectionIndexPageReference().getPage();
    for (int index = 0; index < 4; index++) {
      projectionIndexPage.getIndirectPageReference(index);
    }
    final RevisionRootPageReader revisionRootPageReader = mock(RevisionRootPageReader.class);
    when(revisionRootPageReader.loadRevisionRootPage(any(StorageEngineReader.class), eq(0))).thenReturn(
        revisionRootPage);

    try (final var trx = new NodeStorageEngineReader(1, resourceManagerMock, new UberPage(), 0, mock(Reader.class),
        mock(BufferManager.class), revisionRootPageReader, mock(TransactionIntentLog.class))) {
      assertThrows(IllegalArgumentException.class,
          () -> trx.getPageReference(revisionRootPage, IndexType.PROJECTION, 4));
      assertThrows(IllegalArgumentException.class, () -> trx.getLeafPageReference(0L, 4, IndexType.PROJECTION));
      assertNull(projectionIndexPage.getIndexReference(4));
      assertEquals(4, projectionIndexPage.getReferencesCount());
    }
  }

  @Test
  public void hotFragmentRevisionMismatchFailsClosedAndReleasesTheLoadedWindow() {
    final long headOffset = 4_096L;
    final long fragmentOffset = 8_192L;
    final HOTLeafPage head = new HOTLeafPage(1L, 3, IndexType.PATH);
    final HOTLeafPage fragment = new HOTLeafPage(1L, 2, IndexType.PATH);
    head.setOlderFragmentChecksums(new long[] {0x88L});
    try {
      final InternalResourceSession<?, ?> resourceManagerMock = createResourceManagerMock();
      final Reader pageReader = mock(Reader.class);
      final BufferManager bufferManager = mock(BufferManager.class);
      final EmptyCache<PageReference, HOTLeafPage> fragmentCache = new EmptyCache<>();
      when(bufferManager.getHOTLeafFragmentCache()).thenReturn(fragmentCache);
      when(pageReader.read(any(PageReference.class), any(ResourceConfiguration.class))).thenAnswer(invocation -> {
        final PageReference reference = invocation.getArgument(0);
        if (reference.getKey() == headOffset) {
          return head;
        }
        if (reference.getKey() == fragmentOffset) {
          return fragment;
        }
        return null;
      });

      final PageReference chainReference =
          new PageReference().setKey(headOffset).setPageFragments(List.of(new PageFragmentKeyImpl(1, fragmentOffset)));
      try (final var trx = new NodeStorageEngineReader(1, resourceManagerMock, new UberPage(), 3, pageReader,
          bufferManager, mock(RevisionRootPageReader.class), mock(TransactionIntentLog.class))) {
        final SirixIOException failure =
            assertThrows(SirixIOException.class, () -> trx.loadHOTLeafFragments(chainReference));
        assertTrue(failure.getMessage().contains("metadata revision=1, physical header revision=2"));
      }

      assertTrue("the caller-owned head must be retired when the window fails", head.isClosed());
      assertTrue("the mismatched guarded fragment must be released when validation fails", fragment.isClosed());
    } finally {
      if (!head.isClosed()) {
        head.close();
      }
      if (!fragment.isClosed()) {
        fragment.close();
      }
    }
  }

  private InternalResourceSession<?, ?> createResourceManagerMock() {
    final var resourceManagerMock = mock(InternalResourceSession.class);
    when(resourceManagerMock.getResourceConfig()).thenReturn(new ResourceConfiguration.Builder("foobar").build());

    // Mock RevisionEpochTracker to prevent NullPointerException
    final var epochTrackerMock = mock(io.sirix.access.trx.RevisionEpochTracker.class);
    final var ticketMock = mock(io.sirix.access.trx.RevisionEpochTracker.Ticket.class);
    when(epochTrackerMock.register(org.mockito.ArgumentMatchers.anyInt())).thenReturn(ticketMock);
    when(resourceManagerMock.getRevisionEpochTracker()).thenReturn(epochTrackerMock);

    return resourceManagerMock;
  }
}
