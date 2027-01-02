/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.PageContainer;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.FaultyFileSystem;
import io.sirix.io.fault.FaultyFileSystem.Fault;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A log that grew far beyond one window of the flush before a mutation could rotate it. */
@Isolated("counts the page frames of the process")
@Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = ThreadMode.SEPARATE_THREAD)
final class FlushOfManyWindowsTest {

  private static final int PAGES = 2_100;

  @TempDir
  Path root;

  @Test
  @Verifies("TXN-708")
  void everyPageIsWritten() throws Exception {
    withStore(new FaultyFileSystem(), session -> {
      try (final JsonNodeTrx writer = session.beginNodeTrx(Integer.MAX_VALUE, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        final List<PageReference> references = fillLog(session, writer);
        rotate(writer);
        engine(writer).awaitPendingAsyncFlush();
        final Set<Long> places = new HashSet<>();
        for (final PageReference reference : references) {
          final long place = reference.getKey();
          if (place != Constants.NULL_ID_LONG) {
            assertTrue(places.add(place), "two pages at one place");
          }
        }
        // TXN-314: a flush holds back a few of the pages that still change.
        assertTrue(places.size() >= PAGES - TransactionIntentLog.MAX_HELD_RECORD_PAGES,
            () -> "written: " + places.size());
        writer.rollback();
      }
    });
  }

  /** The pages that were encoded in advance and never appended give their memory back. */
  @Test
  @Verifies("TXN-504")
  @Verifies("TXN-708")
  void aFlushThatFailsHalfwayKeepsNoPage() throws Exception {
    final FaultyFileSystem files = new FaultyFileSystem();
    withStore(files, session -> {
      Databases.clearGlobalCaches();
      final long frames = liveFrames();
      final JsonNodeTrx writer = session.beginNodeTrx(Integer.MAX_VALUE, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
      fillLog(session, writer);
      files.arm(1, Fault.REFUSED);
      assertThrows(RuntimeException.class, () -> {
        rotate(writer);
        engine(writer).awaitPendingAsyncFlush();
      });
      assertNotNull(files.fired());
      files.free();
      writer.rollback();
      writer.close();
      Databases.clearGlobalCaches();
      assertEquals(frames, liveFrames());
      try (final JsonNodeTrx next = session.beginNodeTrx()) {
        rotate(next);
        next.commit();
      }
      assertEquals(2, session.getMostRecentRevisionNumber());
    });
  }

  private interface Work {
    void on(JsonResourceSession session) throws Exception;
  }

  private void withStore(final FaultyFileSystem files, final Work work) throws Exception {
    final Path store = files.path(root.toRealPath().resolve("db"));
    FaultedStore.create(store, Flavor.JSON,
        ResourceConfiguration.newBuilder(FaultedStore.RESOURCE).storageType(StorageType.FILE_CHANNEL));
    try (final var database = FaultedStore.open(store, Flavor.JSON);
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
      work.on(session);
    }
  }

  private static NodeStorageEngineWriter engine(final JsonNodeTrx writer) {
    return (NodeStorageEngineWriter) writer.getStorageEngineWriter();
  }

  /** Puts record pages into the log that no tree of the store holds. */
  private static List<PageReference> fillLog(final JsonResourceSession session, final JsonNodeTrx writer) {
    final ResourceConfiguration config = session.getResourceConfig();
    final NodeStorageEngineWriter engine = engine(writer);
    final List<PageReference> references = new ArrayList<>(PAGES);
    for (int page = 0; page < PAGES; page++) {
      final KeyValueLeafPage leaf = new KeyValueLeafPage(1_000_000L + page, IndexType.DOCUMENT, config,
          engine.getRevisionNumber(), null, null, false);
      final PageReference reference =
          new PageReference().setDatabaseId(config.getDatabaseId()).setResourceId(config.getID());
      engine.getLog().put(reference, PageContainer.getInstance(leaf, leaf));
      references.add(reference);
    }
    return references;
  }

  /** One mutation; the log is full and is rotated before it. */
  private static void rotate(final JsonNodeTrx writer) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.insertNumberValueAsFirstChild(1);
  }

  private static long liveFrames() {
    final FrameSlotAllocator allocator = (FrameSlotAllocator) Allocators.getInstance();
    long live = 0L;
    for (int sizeClass = 0; sizeClass < FrameSlotAllocator.SIZE_CLASSES.length; sizeClass++) {
      live += allocator.liveSlotCount(sizeClass);
    }
    return live;
  }
}
