/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The owner of a writer moves its cursor between two changes, where it holds no lock, while another
 * thread closes the session (TXN-506 clause 8).
 */
@Timeout(120)
@Verifies("TXN-506")
final class SessionCloseDuringMovesTest {

  private static final int CLOSES = 300;

  @TempDir
  private Path directory;

  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aCloseSucceedsWhateverMoveRunsBesideIt(final Flavor flavor) throws Exception {
    final Path database = directory.resolve("db");
    FaultedStore.create(database, flavor,
        ResourceConfiguration.newBuilder(FaultedStore.RESOURCE).buildPathSummary(true));
    try (Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, flavor)) {
      final String content;
      try (ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        try (NodeTrx writer = session.beginNodeTrx()) {
          FaultedStore.insert(writer, 1);
          writer.commit();
        }
        content = FaultedStore.content(session, session.getMostRecentRevisionNumber());
      }
      for (int close = 0; close < CLOSES; close++) {
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final int newest = session.getMostRecentRevisionNumber();
        final NodeTrx writer = session.beginNodeTrx();
        FaultedStore.insert(writer, 2);
        final CountDownLatch moving = new CountDownLatch(1);
        final AtomicBoolean closed = new AtomicBoolean();
        final Thread owner = new Thread(() -> moveUntilClosed((NodeCursor) writer, moving, closed));
        owner.start();
        moving.await();

        try {
          session.close();
        } finally {
          closed.set(true);
          owner.join();
        }
        assertThrows(IllegalStateException.class, writer::commit);
        try (ResourceSession<?, ?> reopened = db.beginResourceSession(FaultedStore.RESOURCE)) {
          assertEquals(newest, reopened.getMostRecentRevisionNumber());
          assertEquals(content, FaultedStore.content(reopened, newest));
        }
      }
    }
  }

  private static void moveUntilClosed(final NodeCursor cursor, final CountDownLatch moving,
      final AtomicBoolean closed) {
    while (!closed.get()) {
      try {
        cursor.moveToDocumentRoot();
        cursor.moveToFirstChild();
      } catch (final RuntimeException | AssertionError refused) {
        // The clause allows a move to fail. The owner tries again, so that a move runs at every step of the
        // close.
      }
      moving.countDown();
    }
  }
}
