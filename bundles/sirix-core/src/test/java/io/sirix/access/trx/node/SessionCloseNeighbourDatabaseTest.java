/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.JsonTestHelper;
import io.sirix.JsonTestHelper.PATHS;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * What a database commits is what its writer wrote (TXN-201), whatever happens to a session of
 * another database (JAPI-104). Sessions of one database are closed while their writer still runs; a
 * writer of a second database, used by one thread only, commits and reads its commits back.
 *
 * <p>
 * The fault is rare: it came after some hundred to more than a hundred thousand closes. So the
 * search runs on demand, with {@code -Dsirix.sessionClose.neighbourSeconds=500}.
 * {@link SessionCloseDuringWriteTest} shows its cause within a few closes.
 * </p>
 */
@Verifies("TXN-504")
@Verifies("JAPI-104")
@EnabledIfSystemProperty(named = SessionCloseNeighbourDatabaseTest.SECONDS, matches = "[1-9][0-9]*")
public final class SessionCloseNeighbourDatabaseTest {

  static final String SECONDS = "sirix.sessionClose.neighbourSeconds";

  private static final int VALUES = 400;
  private static final int FIRST_VALUE = 1_000_000;
  private static final int INSERTS_BEFORE_CLOSE = 300;

  private Database<JsonResourceSession> closing;
  private Database<JsonResourceSession> neighbour;

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
    Databases.clearGlobalCaches();
    closing = databaseWithAnArray(PATHS.PATH1);
    neighbour = databaseWithAnArray(PATHS.PATH2);
  }

  @AfterEach
  void tearDown() {
    JsonTestHelper.closeEverything();
    Databases.clearGlobalCaches();
    JsonTestHelper.deleteEverything();
  }

  /** Control: closes beside writers that have stopped leave the other database alone. */
  @Test
  void closesAfterTheWriterStoppedLeaveTheOtherDatabaseAlone() throws InterruptedException {
    assertNull(firstDamagedCommit(false));
  }

  @Test
  void closesDuringAChangeLeaveTheOtherDatabaseAlone() throws InterruptedException {
    assertNull(firstDamagedCommit(true));
  }

  /** @return what was wrong with a commit of the neighbour, or null */
  private String firstDamagedCommit(final boolean duringWrite) throws InterruptedException {
    final long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(Long.getLong(SECONDS));
    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicReference<String> damage = new AtomicReference<>();
    final Thread committer = new Thread(() -> damage.set(commitUntilDamaged(stop)));
    committer.start();
    int closes = 0;
    for (; committer.isAlive() && System.nanoTime() < end; closes++) {
      closeBesideWriter(closes, duringWrite);
    }
    stop.set(true);
    committer.join();
    return damage.get() == null
        ? null
        : "after " + closes + " closes: " + damage.get();
  }

  private String commitUntilDamaged(final AtomicBoolean stop) {
    final long[] keys = new long[VALUES];
    try (JsonResourceSession session = neighbour.beginResourceSession(JsonTestHelper.RESOURCE)) {
      while (!stop.get()) {
        try (JsonNodeTrx wtx = session.beginNodeTrx()) {
          wtx.moveToDocumentRoot();
          wtx.moveToFirstChild();
          for (int i = 0; i < VALUES; i++) {
            wtx.insertNumberValueAsFirstChild(FIRST_VALUE + i);
            keys[i] = wtx.getNodeKey();
            wtx.moveToParent();
          }
          wtx.commit();
        }
        Databases.clearGlobalCaches();
        try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
          for (int i = 0; i < VALUES; i++) {
            if (!rtx.moveTo(keys[i]) || rtx.getNumberValue().intValue() != FIRST_VALUE + i) {
              return "revision " + rtx.getRevisionNumber() + ", node " + keys[i] + " is not " + (FIRST_VALUE + i);
            }
          }
        }
      }
      return null;
    } catch (final RuntimeException | AssertionError failure) {
      return "a transaction of the other database failed: " + failure;
    }
  }

  private void closeBesideWriter(final int close, final boolean duringWrite) throws InterruptedException {
    final JsonResourceSession session = closing.beginResourceSession(JsonTestHelper.RESOURCE);
    final JsonNodeTrx writer = session.beginNodeTrx();
    final CountDownLatch writing = new CountDownLatch(1);
    final Thread thread = new Thread(() -> insert(writer, writing, duringWrite));
    thread.start();
    writing.await();
    if (!duringWrite) {
      thread.join();
    }
    for (int spin = close % 97 * 20; spin > 0; spin--) {
      Thread.onSpinWait();
    }
    try {
      session.close();
    } catch (final RuntimeException failedClose) {
      // The writer changed the log while the close walked over it; the next close finishes the work.
      thread.join();
      session.close();
    }
    thread.join();
  }

  private static void insert(final JsonNodeTrx writer, final CountDownLatch writing, final boolean untilClosed) {
    try {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      for (int insert = 1; untilClosed || insert <= INSERTS_BEFORE_CLOSE; insert++) {
        writer.insertNumberValueAsFirstChild(insert);
        writer.moveToParent();
        if (insert == INSERTS_BEFORE_CLOSE) {
          writing.countDown();
        }
      }
    } catch (final RuntimeException | AssertionError closed) {
      // The end of a change through a closed session; which failure it reports is not under test.
      writing.countDown();
    }
  }

  private static Database<JsonResourceSession> databaseWithAnArray(final PATHS path) {
    final Database<JsonResourceSession> database = JsonTestHelper.getDatabase(path.getFile());
    try (JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"));
      wtx.commit();
    }
    return database;
  }
}
