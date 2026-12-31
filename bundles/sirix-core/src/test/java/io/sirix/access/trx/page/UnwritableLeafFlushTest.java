/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.PageContainer;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.OverflowPage;
import io.sirix.page.PageReference;
import io.sirix.page.SnapshotPageCounts;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Record pages that a flush cannot write, because one of their long values has no place in the
 * file.
 */
@Isolated("counts what the flushes of the process do")
@Verifies("TXN-702")
@Timeout(value = 1, unit = TimeUnit.MINUTES, threadMode = ThreadMode.SEPARATE_THREAD)
final class UnwritableLeafFlushTest {

  /** No flush holds a page of this type back because the transaction goes on filling it. */
  private static final IndexType TYPE = IndexType.CHANGE_LOG;

  private static final long LEAF = 1_000_000L;

  @TempDir
  Path root;

  private final boolean staging = NodeStorageEngineWriter.STAGE_ADOPTED_OVERFLOW_CARRIERS;

  private long nextPage = LEAF + 1;

  @AfterEach
  void restore() {
    NodeStorageEngineWriter.STAGE_ADOPTED_OVERFLOW_CARRIERS = staging;
  }

  /** The value is announced and never written: the page is left to the commit after a few flushes. */
  @Test
  void aLeafWaitsForItsLongValueABoundedNumberOfFlushes() throws Exception {
    withWriter((session, writer) -> {
      final PageReference value = new PageReference();
      final OverflowPage content = new OverflowPage(new byte[] {1, 2, 3});
      value.setPage(content);
      value.bindPendingPageWrite(content);
      putLeaf(session, writer, LEAF, value);
      final long pinned = BulkAdoptionDiagnostics.kvlPagesPinnedAfterDeferralCap();
      for (int flush = 1; flush <= NodeStorageEngineWriter.MAX_KVL_FLUSH_DEFERRALS; flush++) {
        assertEquals(new SnapshotPageCounts(1L, 0L, 0L), flush(session, writer), "flush " + flush);
      }
      assertEquals(pinned, BulkAdoptionDiagnostics.kvlPagesPinnedAfterDeferralCap());
      assertEquals(new SnapshotPageCounts(0L, 1L, 0L), flush(session, writer));
      assertEquals(pinned + 1, BulkAdoptionDiagnostics.kvlPagesPinnedAfterDeferralCap());
      // The commit has it now; no flush touches it any more.
      assertEquals(new SnapshotPageCounts(0L, 0L, 0L), flush(session, writer));
    });
  }

  /** The encoding of a page is thrown away once, not in every flush. */
  @Test
  void aLeafThatWasRefusedIsNotEncodedAgain() throws Exception {
    // The storage takes no long value before the commit.
    NodeStorageEngineWriter.STAGE_ADOPTED_OVERFLOW_CARRIERS = false;
    withWriter((session, writer) -> {
      putLeaf(session, writer, LEAF, valueWithoutPlace());
      final long skipped = BulkAdoptionDiagnostics.kvlEncodesSkippedForUnresolvedCarriers();
      final long discarded = BulkAdoptionDiagnostics.kvlEncodesDiscardedForUnresolvedCarriers();
      assertEquals(new SnapshotPageCounts(0L, 1L, 1L), flush(session, writer));
      assertEquals(discarded + 1, BulkAdoptionDiagnostics.kvlEncodesDiscardedForUnresolvedCarriers());

      putLeaf(session, writer, LEAF, valueWithoutPlace());
      assertEquals(new SnapshotPageCounts(0L, 1L, 0L), flush(session, writer));
      assertEquals(skipped + 1, BulkAdoptionDiagnostics.kvlEncodesSkippedForUnresolvedCarriers());
      assertEquals(discarded + 1, BulkAdoptionDiagnostics.kvlEncodesDiscardedForUnresolvedCarriers());
    });
  }

  private static PageReference valueWithoutPlace() {
    final PageReference value = new PageReference();
    value.setPage(new OverflowPage(new byte[] {1, 2, 3}));
    return value;
  }

  private interface Work {
    void on(JsonResourceSession session, JsonNodeTrx writer);
  }

  private void withWriter(final Work work) throws Exception {
    final Path store = root.toRealPath().resolve("db");
    FaultedStore.create(store, Flavor.JSON,
        ResourceConfiguration.newBuilder(FaultedStore.RESOURCE).storageType(StorageType.FILE_CHANNEL));
    try (final var database = FaultedStore.open(store, Flavor.JSON);
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx(Integer.MAX_VALUE, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      work.on(session, writer);
      writer.rollback();
    }
  }

  private static void putLeaf(final JsonResourceSession session, final JsonNodeTrx writer, final long pageKey,
      final PageReference longValue) {
    final ResourceConfiguration config = session.getResourceConfig();
    final NodeStorageEngineWriter engine = (NodeStorageEngineWriter) writer.getStorageEngineWriter();
    final KeyValueLeafPage leaf =
        new KeyValueLeafPage(pageKey, TYPE, config, engine.getRevisionNumber(), null, null, false);
    if (longValue != null) {
      leaf.setPageReference(pageKey << 10, longValue);
    }
    engine.getLog()
          .put(new PageReference().setDatabaseId(config.getDatabaseId()).setResourceId(config.getID()),
              PageContainer.getInstance(leaf, leaf));
  }

  /**
   * Fills the log with writable pages until a mutation flushes it, and says what that flush left out.
   */
  private SnapshotPageCounts flush(final JsonResourceSession session, final JsonNodeTrx writer) {
    final NodeStorageEngineWriter engine = (NodeStorageEngineWriter) writer.getStorageEngineWriter();
    while (engine.getLog().liveEntryCount() < NodeStorageEngineWriter.MAX_ASYNC_FLUSH_LOG_ENTRY_COUNT) {
      putLeaf(session, writer, nextPage++, null);
    }
    final SnapshotPageCounts before = SnapshotPageCounts.now(TYPE);
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.insertNumberValueAsFirstChild(1);
    engine.awaitPendingAsyncFlush();
    return SnapshotPageCounts.now(TYPE).since(before);
  }
}
