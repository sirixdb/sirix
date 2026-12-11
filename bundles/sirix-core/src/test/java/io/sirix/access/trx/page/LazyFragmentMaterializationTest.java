/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.RevisionEpochTracker;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.cache.Allocators;
import io.sirix.cache.BufferManager;
import io.sirix.cache.ShardedPageCache;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.index.IndexType;
import io.sirix.io.Reader;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.page.ChunkedBodyConfig;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.SerializationType;
import io.sirix.page.UberPage;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.LinkedHashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * What a record-page fragment load hands to the versioning combine when the page on disk was framed
 * into chunks and decoded lazily.
 *
 * <p>
 * A lazily decoded page keeps its records compressed and expands the chunk a slot falls in when
 * that slot is read. The combine reads every slot of every fragment, and the load policy promises
 * it pages that already hold their records: {@code VersioningType}'s own
 * {@code assert noFragmentIsLazy(pages)} states that promise and fails the build when a fragment
 * reaches a combine with chunks still unexpanded — "the load policy handed a lazily loaded page to
 * a consumer that reads all of it". That assertion is this test's oracle; it is the specification
 * of the postcondition, written independently of the load path asserted here.
 * </p>
 *
 * <p>
 * Both of {@code getPageFragments}' single-page routes have to keep it — the FULL-versioning fast
 * path and the single-fragment early return of a versioned chain — because each hands its page
 * straight back to that consumer without passing the chain through {@code materializeFragments}.
 * The wrong behaviour this rejects is either route returning the page as it came off the device:
 * correct records still, since every accessor expands for itself, but one chunk at a time
 * underneath a consumer that was promised otherwise, and underneath the record-page cache's load
 * lock.
 * </p>
 */
@DisplayName("Lazy fragment materialization")
final class LazyFragmentMaterializationTest {

  /** The route through {@code getPageFragments} that returns one page and no chain. */
  private enum Route {
    /** FULL versioning: the page on disk IS the complete page. */
    FULL(VersioningType.FULL),
    /** A versioned resource whose reference carries no older fragment yet. */
    SINGLE_FRAGMENT(VersioningType.INCREMENTAL);

    private final VersioningType versioning;

    Route(final VersioningType versioning) {
      this.versioning = versioning;
    }
  }

  private static final long PAGE_KEY = 0L;
  private static final long STORAGE_KEY = 4096L;
  private static final int REVISION = 2;
  private static final int RECORDS = 65;
  private static final int RECORD_BYTES = 24;
  /** Chunk target at which {@link #RECORDS} small records are framed into more than one chunk. */
  private static final int TARGET_CHUNK_BYTES = 64;
  private static final long NO_CAP = 0L;

  private boolean previouslyEnabled;
  private int previousTarget;

  @BeforeEach
  void setUp() {
    Allocators.getInstance().init(2L * 1024 * 1024 * 1024);
    previouslyEnabled = ChunkedBodyConfig.setEnabledForTesting(false);
    previousTarget = ChunkedBodyConfig.targetChunkBytes();
    ChunkedBodyConfig.setTargetChunkBytesForTesting(TARGET_CHUNK_BYTES);
  }

  @AfterEach
  void tearDown() {
    ChunkedBodyConfig.setEnabledForTesting(previouslyEnabled);
    ChunkedBodyConfig.setTargetChunkBytesForTesting(previousTarget);
  }

  @ParameterizedTest
  @EnumSource(Route.class)
  @DisplayName("a single-page fragment load expands every chunk before it hands the page over")
  void aSinglePageFragmentLoadHandsOutNoUnexpandedChunk(final Route route) {
    final ResourceConfiguration config =
        new ResourceConfiguration.Builder("lazy-fragment-load").versioningApproach(route.versioning).build();
    final MemorySegment wire = serializeChunked(config);
    final KeyValueLeafPage lazy = deserializeLazily(config, wire);
    final ShardedPageCache<KeyValueLeafPage> cache = new ShardedPageCache<>(NO_CAP);
    try {
      assertTrue(lazy.chunkCount() > 1, "the fixture must frame the body into more than one chunk");
      assertTrue(lazy.pendingChunkBytes() > 0, "a lazily decoded page holds its records compressed");
      assertFalse(lazy.isFullyMaterialized(), "and so reaches the load with chunks unexpanded");

      final NodeStorageEngineReader.PageFragmentsResult result;
      try (var reader = readerOver(config, cache, lazy)) {
        result = reader.getPageFragments(new PageReference().setKey(STORAGE_KEY));
      }

      assertEquals(1, result.pages().size(), "neither route composes a chain");
      assertSame(lazy, result.pages().getFirst());
      assertTrue(lazy.isFullyMaterialized(), "a fragment handed to the combine must hold its records, not its chunks");
      assertEquals(0, lazy.pendingChunkBytes(), "with nothing left for a per-slot expansion to do");
    } finally {
      while (lazy.getGuardCount() > 0) {
        lazy.releaseGuard();
      }
      cache.clear();
      lazy.close();
    }
  }

  /** A reader whose device returns {@code page} for every record-page read. */
  private NodeStorageEngineReader readerOver(final ResourceConfiguration config,
      final ShardedPageCache<KeyValueLeafPage> cache, final KeyValueLeafPage page) {
    final InternalResourceSession<?, ?> session = mock(InternalResourceSession.class);
    when(session.getResourceConfig()).thenReturn(config);
    final RevisionEpochTracker epochTracker = mock(RevisionEpochTracker.class);
    when(epochTracker.register(anyInt())).thenReturn(mock(RevisionEpochTracker.Ticket.class));
    when(session.getRevisionEpochTracker()).thenReturn(epochTracker);

    final BufferManager buffer = mock(BufferManager.class);
    when(buffer.getRecordPageCache()).thenReturn(cache);
    when(buffer.getRecordPageFragmentCache()).thenReturn(cache);

    final Reader storage = mock(Reader.class);
    when(storage.read(any(PageReference.class), eq(config))).thenReturn(page);

    final RevisionRootPageReader roots = mock(RevisionRootPageReader.class);
    final RevisionRootPage root = mock(RevisionRootPage.class);
    when(root.getRevision()).thenReturn(REVISION);
    when(roots.loadRevisionRootPage(any(StorageEngineReader.class), eq(REVISION))).thenReturn(root);

    return new NodeStorageEngineReader(1, session, new UberPage(), REVISION, storage, buffer, roots,
        mock(TransactionIntentLog.class));
  }

  /** The bytes a page of {@link #RECORDS} small records reaches the device as, framed into chunks. */
  private static MemorySegment serializeChunked(final ResourceConfiguration config) {
    final KeyValueLeafPage page = new KeyValueLeafPage(PAGE_KEY, REVISION, IndexType.DOCUMENT, config, false, null,
        new LinkedHashMap<>(), Allocators.getInstance().allocate(4096), null, -1);
    final boolean previous = ChunkedBodyConfig.setEnabledForTesting(true);
    try {
      for (int slot = 0; slot < RECORDS; slot++) {
        final byte[] record = new byte[RECORD_BYTES];
        Arrays.fill(record, (byte) (slot + 1));
        page.setSlot(record, slot);
      }
      PageKind.resetStickyCodecElectionForCurrentThread();
      final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
      PageKind.KEYVALUELEAFPAGE.serializePage(config, sink, page, SerializationType.DATA);
      final long length = sink.writePosition();
      final BytesIn<?> read = sink.bytesForRead();
      final MemorySegment copy = Arena.ofAuto().allocate(length);
      MemorySegment.copy(((MemorySegmentBytesIn) read).getSource(), 0, copy, 0, length);
      return copy;
    } finally {
      ChunkedBodyConfig.setEnabledForTesting(previous);
      page.close();
    }
  }

  /** Decode without expanding the records, the way a point lookup asks for a page. */
  private static KeyValueLeafPage deserializeLazily(final ResourceConfiguration config, final MemorySegment wire) {
    final MemorySegmentBytesIn in = new MemorySegmentBytesIn(wire);
    in.readByte(); // page-kind id, consumed by the caller in production too
    return (KeyValueLeafPage) PageKind.KEYVALUELEAFPAGE.deserializePageLazily(config, in, SerializationType.DATA, null);
  }
}
