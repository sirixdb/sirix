package io.sirix.query;

import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.ResourceSession;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a call must leave as it found it (QRY-804): the open node transactions and storage readers
 * of one resource session, and the two readers a second thread holds on it - one it opened and the
 * session's shared reader of its thread, through which it reads an item another thread opened.
 */
final class OpenReaders implements AutoCloseable {

  private final ResourceSession<?, ?> session;
  private final ExecutorService otherThread = Executors.newSingleThreadExecutor();
  private final int revision;
  private final NodeReadOnlyTrx own;
  private final NodeReadOnlyTrx shared;
  private int transactions;
  private int storageReaders;

  /** A second thread opens its readers of {@code revision}, then the counts are taken. */
  OpenReaders(final ResourceSession<?, ?> session, final int revision) throws Exception {
    this.session = session;
    this.revision = revision;
    own = otherThread.submit(() -> (NodeReadOnlyTrx) session.beginNodeReadOnlyTrx(revision)).get();
    shared = otherThread.submit(() -> (NodeReadOnlyTrx) session.getOrCreateSharedReadOnlyTrx(revision)).get();
    recount();
  }

  /** Take the present counts as the ones to compare with. */
  void recount() {
    transactions = session.activeTrxCount();
    storageReaders = storageReaders();
  }

  private int storageReaders() {
    return ((AbstractResourceSession<?, ?>) session).activeStorageEngineReaderCount();
  }

  /**
   * {@code handedOut} documents were returned since the last count; nothing else is open or closed.
   */
  void assertOnlyHandedOut(final int handedOut, final String call) throws Exception {
    assertFalse(session.isClosed(), "the borrowed session stays open: " + call);
    assertEquals(transactions + handedOut, session.activeTrxCount(), "open node transactions: " + call);
    assertEquals(storageReaders + handedOut, storageReaders(), "open storage readers: " + call);
    assertOtherThreadReads(call);
  }

  void assertUnchanged(final String call) throws Exception {
    assertOnlyHandedOut(0, call);
  }

  /** The second thread's readers are open, still the same ones, and still read. */
  void assertOtherThreadReads(final String call) throws Exception {
    otherThread.submit(() -> {
      assertFalse(own.isClosed(), "the second thread's own reader: " + call);
      assertFalse(shared.isClosed(), "the second thread's shared reader: " + call);
      assertSame(shared, session.getOrCreateSharedReadOnlyTrx(revision), "the shared reader is kept: " + call);
      for (final NodeReadOnlyTrx reader : new NodeReadOnlyTrx[] {own, shared}) {
        ((NodeCursor) reader).moveToDocumentRoot();
        assertTrue(((NodeCursor) reader).moveToFirstChild(), "the second thread still reads: " + call);
      }
      return null;
    }).get();
  }

  @Override
  public void close() {
    otherThread.shutdownNow();
  }
}
