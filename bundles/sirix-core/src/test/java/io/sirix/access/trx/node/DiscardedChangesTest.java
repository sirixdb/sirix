/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.exception.SirixIOException;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.metrics.TransactionMetrics;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a writer that gives up its changes leaves behind: for its owner after a rollback, and for
 * the resource after the close of its session (TXN-505, TXN-506 clause 8).
 */
@Isolated
@Timeout(60)
@Verifies("TXN-505")
@Verifies("TXN-506")
final class DiscardedChangesTest {

  /**
   * The step of a recovery at which the discarded writer is closed and its successor not yet made.
   */
  private static final String BETWEEN_TWO_WRITERS = "truncation";

  @TempDir
  private Path directory;

  @AfterEach
  void clearHook() {
    AbstractResourceSession.recoveryTestHook = null;
  }

  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aRollbackReturnsTheWriterItWasCalledOn(final Flavor flavor) throws Exception {
    try (Database<? extends ResourceSession<?, ?>> db = open(flavor);
        ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        NodeTrx writer = changed(session)) {
      assertSame(writer, writer.rollback());
    }
  }

  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aFailedRollbackHandsOutNothingOfTheDiscardedWriter(final Flavor flavor) throws Exception {
    try (Database<? extends ResourceSession<?, ?>> db = open(flavor);
        ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final NodeTrx writer = changed(session);
      final StorageEngineWriter discarded = writer.getStorageEngineWriter();
      final IllegalStateException fault = new IllegalStateException("no successor");
      AbstractResourceSession.recoveryTestHook = stage -> {
        if (stage.equals(BETWEEN_TWO_WRITERS)) {
          throw fault;
        }
      };

      assertSame(fault, assertThrows(SirixIOException.class, writer::rollback).getCause());

      assertTrue(discarded.isClosed());
      assertNotSame(discarded, writer.getStorageEngineWriter());
      AbstractResourceSession.recoveryTestHook = null;
      writer.rollback();
      FaultedStore.insert(writer, 3);
      writer.commit();
      writer.close();
    }
  }

  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aSessionThatClosesItsWriterLeavesNoRecoveryAndNoOpenWriter(final Flavor flavor) throws Exception {
    try (Database<? extends ResourceSession<?, ?>> db = open(flavor)) {
      final long writers = TransactionMetrics.activeReadWriteTrx();
      final long readers = TransactionMetrics.activeReadOnlyTrx();
      final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
      final Path marker = ((InternalResourceSession<?, ?>) session).getCommitFile();
      final NodeCursor cursor = (NodeCursor) changed(session);
      final int newest = session.getMostRecentRevisionNumber();
      final AtomicReference<Throwable> refused = new AtomicReference<>();
      AbstractResourceSession.recoveryTestHook = stage -> {
        if (stage.equals(BETWEEN_TWO_WRITERS)) {
          refused.set(assertThrows(Throwable.class, cursor::moveToDocumentRoot));
        }
      };

      session.close();

      assertNotNull(refused.get(), "the close has discarded the pages of the writer");
      assertTrue(String.valueOf(refused.get().getMessage()).contains("already closed"),
          () -> "a move beside the close fails as on a closed transaction, not with " + refused.get());
      assertTrue(Files.notExists(marker), "the next open has nothing to recover");
      assertEquals(writers, TransactionMetrics.activeReadWriteTrx());
      assertEquals(readers, TransactionMetrics.activeReadOnlyTrx());
      try (ResourceSession<?, ?> reopened = db.beginResourceSession(FaultedStore.RESOURCE)) {
        assertEquals(newest, reopened.getMostRecentRevisionNumber());
      }
    }
  }

  /** A writer with one commit and one change after it, some of which has reached the files. */
  private static NodeTrx changed(final ResourceSession<?, ?> session) throws Exception {
    final NodeTrx writer = session.beginNodeTrx();
    FaultedStore.insert(writer, 1);
    writer.commit();
    FaultedStore.insert(writer, 2);
    ((InternalResourceSession<?, ?>) session).requireCommitRecovery();
    return writer;
  }

  private Database<? extends ResourceSession<?, ?>> open(final Flavor flavor) throws Exception {
    final Path database = directory.resolve("db");
    FaultedStore.create(database, flavor,
        ResourceConfiguration.newBuilder(FaultedStore.RESOURCE).buildPathSummary(true));
    return FaultedStore.open(database, flavor);
  }
}
