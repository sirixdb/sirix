/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot.reader;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.RevisionEpochTracker;
import io.sirix.access.trx.RevisionEpochTracker.Ticket;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.access.trx.page.RevisionRootPageReader;
import io.sirix.cache.BufferManager;
import io.sirix.cache.Cache;
import io.sirix.cache.ProjectionBlobCache;
import io.sirix.cache.ShardedPageCache;
import io.sirix.index.IndexType;
import io.sirix.index.hot.cache.HOTMiniPageCache;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafEntry;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.page.HOTProjectionRead;
import io.sirix.io.Reader;
import io.sirix.page.PageFragments;
import io.sirix.page.PageReference;
import io.sirix.page.UberPage;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * MEM-303 item 6: another thread makes the page cache release an indirect page right after a
 * projection read has put it on its reference. The entry below the page must still be found.
 */
final class HOTProjectionReadUnderEvictionTest {

  private static final byte[] KEY = {7, 11};
  private static final byte[] ABSENT_KEY = {7, 12};
  private static final byte[] VALUE = {13, 17};
  private static final long SIDE_KEY = 42;
  private static final long INDIRECT_OFFSET = 64;

  private final HOTLeafPage leaf = new HOTLeafPage(1, 1, IndexType.PROJECTION);
  private final HOTLeafPage sibling = new HOTLeafPage(2, 1, IndexType.PROJECTION);
  private final HOTMiniPageCache miniPages = new HOTMiniPageCache(1L << 20);
  private final ShardedPageCache<HOTLeafPage> leaves = new ShardedPageCache<>(1L << 20);
  private final ShardedPageCache<HOTLeafPage> fragments = new ShardedPageCache<>(1L << 20);
  private final Reader disk = mock(Reader.class);
  private final PageReference reference = new PageReference().setKey(INDIRECT_OFFSET);

  /** How many of the next swizzles are undone by another thread. */
  private int evictions;

  static Stream<Arguments> reads() {
    final List<Arguments> reads = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final HOTReadIntent intent : HOTReadIntent.values()) {
        for (final int olderFragments : new int[] {0, 1, 2}) {
          reads.add(Arguments.of(versioning, intent, olderFragments));
        }
      }
    }
    return reads.stream();
  }

  @BeforeEach
  void storageHoldsAnIndirectPageAboveTwoLeaves() {
    assertTrue(leaf.put(KEY, VALUE));
    assertTrue(sibling.put(new byte[] {(byte) 0x87}, VALUE));
    final PageReference left = new PageReference().setKey(1);
    final PageReference right = new PageReference().setKey(2);
    left.setPage(leaf);
    right.setPage(sibling);
    final HOTIndirectPage indirect = HOTIndirectPage.createBiNode(INDIRECT_OFFSET, 3, 0, left, right, 1);
    when(disk.committedDataExtent()).thenReturn(4096L);
    when(disk.read(any(PageReference.class), any(ResourceConfiguration.class))).thenReturn(indirect);
    when(disk.readHOTLeafFragment(any(PageReference.class), any(ResourceConfiguration.class), anyLong())).thenReturn(
        indirect);
    when(disk.readHOTProjectionEntry(any(PageReference.class), any(ResourceConfiguration.class), any(byte[].class),
        anyLong(), anyBoolean())).thenReturn(new HOTProjectionRead(null, indirect, null));
  }

  @AfterEach
  void releaseLeaves() {
    leaves.clear();
    fragments.clear();
    miniPages.clear();
    leaf.close();
    sibling.close();
  }

  @ParameterizedTest
  @MethodSource("reads")
  @Verifies("MEM-303")
  void anEntryBelowAnEvictedPageIsFound(final VersioningType versioning, final HOTReadIntent intent,
      final int olderFragments) {
    // A split leaves the fragments of the former leaf on the reference that names the indirect page.
    PageFragments chain = PageFragments.EMPTY;
    for (int i = 0; i < olderFragments; i++) {
      chain = chain.append(2 - i, 32L - i);
    }
    reference.setPageFragments(chain);
    try (NodeStorageEngineReader storage = reader(versioning); HOTTrieReader trie = new HOTTrieReader(storage)) {
      for (final int evicted : new int[] {Integer.MAX_VALUE, 0, 1, 0}) {
        evictions = evicted;
        reference.setPage(null);
        final HOTLeafEntry entry = trie.readProjectionEntry(reference, KEY, SIDE_KEY, intent);
        assertNotNull(entry, () -> "the entry is stored, " + evicted + " evictions");
        assertArrayEquals(VALUE, entry.value());
        assertNull(trie.readProjectionEntry(reference, ABSENT_KEY, SIDE_KEY, intent));
      }
    }
    assertEquals(0, leaf.getGuardCount());
  }

  /** The answer for the reference itself: "absent" would end the descent above the stored entry. */
  @ParameterizedTest
  @MethodSource("reads")
  @Verifies("MEM-303")
  void aReferenceThatNamesAnIndirectPageIsNeverReportedAsAbsent(final VersioningType versioning,
      final HOTReadIntent intent, final int olderFragments) {
    PageFragments chain = PageFragments.EMPTY;
    for (int i = 0; i < olderFragments; i++) {
      chain = chain.append(2 - i, 32L - i);
    }
    reference.setPageFragments(chain);
    try (NodeStorageEngineReader storage = reader(versioning)) {
      assertSame(HOTLeafEntry.BELOW_INDIRECT_PAGE, storage.readHOTProjectionEntry(reference, KEY, SIDE_KEY, intent));
      assertNotNull(reference.getPage(), "nothing was evicted");
      assertSame(HOTLeafEntry.BELOW_INDIRECT_PAGE, storage.readHOTProjectionEntry(reference, KEY, SIDE_KEY, intent),
          "with the page on its reference");
    }
  }

  private NodeStorageEngineReader reader(final VersioningType versioning) {
    final InternalResourceSession<?, ?> session = mock(InternalResourceSession.class);
    final RevisionEpochTracker tracker = mock(RevisionEpochTracker.class);
    final Ticket ticket = mock(Ticket.class);
    when(tracker.register(anyInt())).thenReturn(ticket);
    when(session.getRevisionEpochTracker()).thenReturn(tracker);
    when(session.getResourceConfig()).thenReturn(
        ResourceConfiguration.newBuilder("evicted").versioningApproach(versioning).build());
    final BufferManager buffers = mock(BufferManager.class);
    final Cache<PageReference, Page> pages = pageCacheThatReleasesWhatWasJustSwizzled();
    when(buffers.getPageCache()).thenReturn(pages);
    when(buffers.getHOTLeafPageCache()).thenReturn(leaves);
    when(buffers.getHOTLeafFragmentCache()).thenReturn(fragments);
    when(buffers.getHOTMiniPageCache()).thenReturn(miniPages);
    when(buffers.getProjectionBlobCache()).thenReturn(ProjectionBlobCache.disabled());
    return new NodeStorageEngineReader(1, session, new UberPage(), 3, disk, buffers, mock(RevisionRootPageReader.class),
        null);
  }

  /** The reader reports each swizzle, so this is the first moment at which a sweep can undo it. */
  @SuppressWarnings("unchecked")
  private Cache<PageReference, Page> pageCacheThatReleasesWhatWasJustSwizzled() {
    final Cache<PageReference, Page> pages = mock(Cache.class);
    when(pages.get(any(PageReference.class), any())).thenAnswer(
        call -> call.<BiFunction<PageReference, Page, Page>>getArgument(1).apply(call.getArgument(0), null));
    doAnswer(call -> {
      if (evictions > 0) {
        evictions--;
        reference.clearPageIfSame(call.getArgument(1));
      }
      return null;
    }).when(pages).swizzled(any(), any());
    return pages;
  }
}
