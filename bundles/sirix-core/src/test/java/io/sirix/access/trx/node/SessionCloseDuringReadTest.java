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
import io.sirix.cache.BufferManager;
import io.sirix.cache.ShardedPageCache;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A session is shared by several threads (JAPI-104): one closes it while another still reads
 * through a transaction of it. The closed session must give back every page it held (MEM-201,
 * MEM-108), and a reader of another session must keep the pages it holds (JAPI-104, TXN-201,
 * MEM-104).
 *
 * <p>
 * The interleavings are counterexamples of a model of the close. No product hook stops the threads
 * at the right place, so the tests repeat the close; each stops at the first fault.
 * </p>
 */
@Verifies("MEM-104")
@Verifies("TXN-201")
@Verifies("JAPI-104")
public final class SessionCloseDuringReadTest {

  private static final int VALUES = 6_000;
  private static final int NODE_ON_FIRST_PAGE = 6;
  private static final int NODE_ON_LATER_PAGE = 3_000;
  private static final int BYSTANDER_NODE = 900;
  private static final int MOVES_BEFORE_CLOSE = 20;
  /**
   * Nesting of the other document: its nodes have other neighbours than the same keys of the first.
   */
  private static final int DEPTH = 50;
  /**
   * Odd, so that the last move leaves the bystander's page; few, so that they end within the close.
   */
  private static final int RACING_MOVES = 13;

  private Database<JsonResourceSession> database;

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
    Databases.clearGlobalCaches();
    database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[" + valuesBelow(VALUES) + "]"));
      wtx.commit();
    }
  }

  private static String valuesBelow(final int end) {
    final StringBuilder values = new StringBuilder(7 * end).append('0');
    for (int value = 1; value < end; value++) {
      values.append(',').append(value);
    }
    return values.toString();
  }

  @AfterEach
  void tearDown() {
    JsonTestHelper.closeEverything();
    Databases.clearGlobalCaches();
    JsonTestHelper.deleteEverything();
  }

  /** Control: without a running read, a close gives every guard back. */
  @Test
  @Timeout(value = 180, unit = TimeUnit.SECONDS)
  void aSessionClosedAfterItsReaderStoppedHoldsNoPage() throws InterruptedException {
    for (int round = 0; round < 100; round++) {
      closeSessionWhileItsReaderMoves(false);
      assertEquals(0, guardsOnCachedPages(), "guards left after close " + round);
    }
  }

  @Test
  @Timeout(value = 180, unit = TimeUnit.SECONDS)
  void aSessionClosedDuringAReadHoldsNoPage() throws InterruptedException {
    for (int round = 0; round < 200; round++) {
      closeSessionWhileItsReaderMoves(true);
      assertEquals(0, guardsOnCachedPages(),
          "guards of a closed session after close " + round + ": their pages can never be evicted");
    }
  }

  /**
   * The reader stops moving at about the moment of the close and never touches its transaction again,
   * so nobody but the close or the move that overlaps it can give the guard back.
   */
  @Test
  @Timeout(value = 180, unit = TimeUnit.SECONDS)
  void aReaderThatDoesNotComeBackAfterTheCloseHoldsNoPage() throws InterruptedException {
    for (int round = 0; round < 5_000; round++) {
      closeSessionDuringAFewMoves(round % 120);
      assertEquals(0, guardsOnCachedPages(), "guards of a closed session after close " + round);
    }
  }

  /** The guards of a reader are its own: no close of another session gives one of them back. */
  @Test
  @Timeout(value = 180, unit = TimeUnit.SECONDS)
  void aCloseTakesNoGuardOfAReaderOfAnotherSession() throws InterruptedException {
    readBesideClosingSessions(25_000,
        (round, held, ownGuards, bystander, before) -> assertTrue(held.getGuardCount() >= ownGuards,
            () -> "close " + round + " left " + held.getGuardCount()
                + " guards on a page on which a reader of another session holds " + ownGuards));
  }

  /**
   * What the lost guard leads to: the page is freed, other data takes its frame, and the reader
   * answers from it. Two guards have to be lost on one page, which takes some ten thousand closes, so
   * the default lane tries only a few; {@code -Dsirix.sessionClose.rounds=60000} looks for it.
   */
  @Test
  @Timeout(value = 180, unit = TimeUnit.SECONDS)
  void aReaderOfAnotherSessionKeepsItsAnswersWhenASessionIsClosed() throws InterruptedException {
    final int rounds = Integer.getInteger("sirix.sessionClose.rounds", 2_000);
    readBesideClosingSessions(rounds, (round, held, ownGuards, bystander, before) -> {
      evictUnguardedPages();
      if (held.isClosed()) {
        final String after = answersBesideAnotherDatabase(bystander);
        assertEquals(before, after, () -> "answers of an unmoved cursor after close " + round);
        fail("close " + round + " freed the page on which a reader of another session stands");
      }
    });
  }

  @FunctionalInterface
  private interface AfterClose {
    void check(int round, KeyValueLeafPage held, int ownGuards, JsonNodeReadOnlyTrx bystander, String before);
  }

  private void readBesideClosingSessions(final int rounds, final AfterClose afterClose) throws InterruptedException {
    // A second handle: one handle returns the same session object to every caller.
    try (Database<JsonResourceSession> otherHandle = Databases.openJsonDatabase(PATHS.PATH1.getFile());
        JsonResourceSession otherSession = otherHandle.beginResourceSession(JsonTestHelper.RESOURCE);
        JsonNodeReadOnlyTrx bystander = otherSession.beginNodeReadOnlyTrx()) {
      assertTrue(bystander.moveTo(BYSTANDER_NODE));
      // Asked of another reader: a cursor remembers what it has answered at its position.
      final String before;
      try (JsonNodeReadOnlyTrx witness = otherSession.beginNodeReadOnlyTrx()) {
        assertTrue(witness.moveTo(BYSTANDER_NODE));
        before = answersOf(witness);
      }
      KeyValueLeafPage held = guardedFirstPage();
      final int ownGuards = held.getGuardCount();
      for (int round = 0; round < rounds; round++) {
        closeSessionDuringAFewMoves(round % 120);
        afterClose.check(round, held, ownGuards, bystander, before);
        if (held.getGuardCount() > ownGuards) {
          // A guard that the closed session never gives back, which the tests above look for, keeps this
          // page alive and would hide the fault under test: go on with a fresh page.
          assertTrue(bystander.moveTo(NODE_ON_LATER_PAGE));
          buffers().getRecordPageCache().clear();
          assertTrue(bystander.moveTo(BYSTANDER_NODE));
          held = guardedFirstPage();
          assertEquals(ownGuards, held.getGuardCount(), "precondition: only the bystander guards the fresh page");
        }
      }
    }
  }

  private static String answersOf(final JsonNodeReadOnlyTrx reader) {
    return "value " + reader.getNumberValue() + ", parent " + reader.getParentKey() + ", right sibling "
        + reader.getRightSiblingKey();
  }

  /** What the reader answers after another database has taken the frames that were given back. */
  private static String answersBesideAnotherDatabase(final JsonNodeReadOnlyTrx bystander) {
    final Database<JsonResourceSession> other = JsonTestHelper.getDatabase(PATHS.PATH2.getFile());
    try (JsonResourceSession session = other.beginResourceSession(JsonTestHelper.RESOURCE);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      final String json = "[".repeat(DEPTH) + valuesBelow(20 * VALUES) + "]".repeat(DEPTH);
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json));
      wtx.commit();
      return answersOf(bystander);
    }
  }

  /** @param duringRead whether the close runs beside the reader's moves or after the last of them */
  private void closeSessionWhileItsReaderMoves(final boolean duringRead) throws InterruptedException {
    final JsonResourceSession closing = database.beginResourceSession(JsonTestHelper.RESOURCE);
    final JsonNodeReadOnlyTrx reader = closing.beginNodeReadOnlyTrx();
    final CountDownLatch moving = new CountDownLatch(1);
    final Thread thread = new Thread(() -> moveUntilClosed(reader, moving, duringRead));
    thread.start();
    moving.await();
    if (!duringRead) {
      thread.join();
    }
    try {
      closing.close();
    } finally {
      thread.join();
    }
  }

  /**
   * The reader moves between the bystander's page and another one while its session is closed.
   *
   * @param delay how long the close waits after the common start, in spins
   */
  private void closeSessionDuringAFewMoves(final int delay) throws InterruptedException {
    final JsonResourceSession closing = database.beginResourceSession(JsonTestHelper.RESOURCE);
    final JsonNodeReadOnlyTrx reader = closing.beginNodeReadOnlyTrx();
    final AtomicBoolean start = new AtomicBoolean();
    final CountDownLatch ready = new CountDownLatch(1);
    final Thread thread = new Thread(() -> {
      reader.moveTo(NODE_ON_LATER_PAGE);
      reader.moveTo(NODE_ON_FIRST_PAGE);
      ready.countDown();
      while (!start.get()) {
        Thread.onSpinWait();
      }
      try {
        for (int move = 1; move <= RACING_MOVES; move++) {
          reader.moveTo((move & 1) == 0
              ? NODE_ON_FIRST_PAGE
              : NODE_ON_LATER_PAGE);
        }
      } catch (final RuntimeException | AssertionError closed) {
        // A read through a closed session; which failure it reports is not under test.
      }
    });
    thread.start();
    ready.await();
    start.set(true);
    for (int spin = 0; spin < delay; spin++) {
      Thread.onSpinWait();
    }
    try {
      closing.close();
    } finally {
      thread.join();
    }
  }

  private static void moveUntilClosed(final JsonNodeReadOnlyTrx reader, final CountDownLatch moving,
      final boolean untilClosed) {
    try {
      for (int move = 1; untilClosed || move <= MOVES_BEFORE_CLOSE; move++) {
        reader.moveTo((move & 1) == 0
            ? NODE_ON_FIRST_PAGE
            : NODE_ON_LATER_PAGE);
        if (move == MOVES_BEFORE_CLOSE) {
          moving.countDown();
        }
      }
    } catch (final RuntimeException | AssertionError closed) {
      // The end of a read through a closed session; which failure it reports is not under test.
      moving.countDown();
    }
  }

  private static BufferManager buffers() {
    return Databases.getGlobalBufferManager();
  }

  private static int guardsOnCachedPages() {
    int guards = 0;
    for (final KeyValueLeafPage page : buffers().getRecordPageCache().asMap().values()) {
      guards += page.getGuardCount();
    }
    return guards;
  }

  private static KeyValueLeafPage guardedFirstPage() {
    KeyValueLeafPage held = null;
    for (final KeyValueLeafPage page : buffers().getRecordPageCache().asMap().values()) {
      if (page.getPageKey() == 0 && page.getGuardCount() > 0) {
        held = page;
      }
    }
    assertNotNull(held, "precondition: the bystander guards the page it stands on");
    return held;
  }

  /** What the allocator asks of the caches when it is short of frames (MEM-202). */
  private static void evictUnguardedPages() {
    ((ShardedPageCache<KeyValueLeafPage>) buffers().getRecordPageCache()).evictBytesUnderPressure(Long.MAX_VALUE);
  }
}
