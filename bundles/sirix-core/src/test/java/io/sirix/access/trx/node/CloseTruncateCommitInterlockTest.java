/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.trx.node.BackgroundCommitFixture.Step;
import io.sirix.access.trx.page.CommitStallTime;
import io.sirix.api.NodeTrx;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A close, a truncation and the background part of a commit of one transaction at the same time.
 * The close and the truncation take the lock of the transaction (TXN-506) and wait inside it for
 * the background part (TXN-707), which takes the commit lock. So they may end in any order, but
 * each of them ends, and what the resource holds afterwards is the history that the order leaves.
 */
@Isolated
@Timeout(value = 180, threadMode = ThreadMode.SEPARATE_THREAD)
@Verifies("TXN-506")
@Verifies("TXN-707")
@Verifies("TXN-404")
final class CloseTruncateCommitInterlockTest {

  private static final int CANDIDATE = 4;
  private static final long LONGEST_WAIT_MILLIS = 20_000L;

  @AfterEach
  void restore() {
    AbstractNodeTrxImpl.asyncCommitTestHook = null;
    System.clearProperty(CommitStallTime.PROPERTY);
  }

  static Stream<Arguments> stepsAndOrders() {
    return Stream.of(Flavor.values())
                 .flatMap(flavor -> BackgroundCommitFixture.steps(flavor)
                                                           .stream()
                                                           .flatMap(step -> Stream.of(true,
                                                               false).map(first -> Arguments.of(flavor, step, first))));
  }

  @ParameterizedTest(name = "{0}, background part at {1}, truncation first: {2}")
  @MethodSource("stepsAndOrders")
  void bothEndOnceTheBackgroundPartGoesOn(final Flavor flavor, final Step step, final boolean truncationFirst)
      throws Exception {
    try (var fixture = new BackgroundCommitFixture(flavor, VersioningType.FULL, BackgroundCommitFixture.NODE_LIMIT)) {
      final CountDownLatch goOn = new CountDownLatch(1);
      final Call truncation = new Call(() -> fixture.wtx.truncateTo(1));
      final Call close = new Call(fixture.session::close);
      try {
        haltAt(fixture, step, goOn);
        final Call first = truncationFirst
            ? truncation
            : close;
        final Call second = truncationFirst
            ? close
            : truncation;
        first.startAndAwaitItsWait();
        second.startAndAwaitItsWait();
      } finally {
        goOn.countDown();
      }
      truncation.awaitEnd();
      close.awaitEnd();

      assertNull(close.failure);
      assertTrue(fixture.wtx.isClosed());
      final int newest;
      if (truncationFirst) {
        assertNull(truncation.failure);
        newest = 1;
      } else {
        assertInstanceOf(IllegalStateException.class, truncation.failure);
        newest = CANDIDATE;
      }
      AbstractNodeTrxImpl.asyncCommitTestHook = null;
      fixture.db.close();
      fixture.open();
      fixture.assertPublished(newest);
      fixture.assertNextWriterCommits(newest);
    }
  }

  /** A background part that never goes on ends both waits after the stall time, not never. */
  @Test
  void bothEndBesideABackgroundPartThatStandsStill() throws Exception {
    System.setProperty(CommitStallTime.PROPERTY, "300");
    try (var fixture =
        new BackgroundCommitFixture(Flavor.JSON, VersioningType.FULL, BackgroundCommitFixture.NODE_LIMIT)) {
      final CountDownLatch goOn = new CountDownLatch(1);
      final Call truncation = new Call(() -> fixture.wtx.truncateTo(1));
      final Call close = new Call(fixture.session::close);
      try {
        haltAt(fixture, Step.BEFORE_HARDENING, goOn);
        truncation.startAndAwaitItsWait();
        close.startAndAwaitItsWait();
        truncation.awaitEnd();
        close.awaitEnd();
        assertNotNull(truncation.failure, "nothing was truncated");
      } finally {
        goOn.countDown();
      }
      fixture.closeOnceReleased();
      AbstractNodeTrxImpl.asyncCommitTestHook = null;
      fixture.session.close();
      fixture.db.close();
      fixture.open();
      fixture.assertPublished(CANDIDATE - 1);
      fixture.assertNextWriterCommits(CANDIDATE - 1);
    }
  }

  /**
   * A writer that commits every few records in the background, or whose timer commits, and that
   * truncates now and then, and a close at any moment. Values count upwards and are inserted in
   * front, so the oracle needs no help of the writer: a revision ends with the content of the one
   * before it, and a value that a truncation removed is in no revision.
   */
  @ParameterizedTest(name = "timed commits: {0}")
  @ValueSource(booleans = {false, true})
  void aCloseAtAnyMomentEndsAndLeavesOneHistory(final boolean timed) throws Exception {
    final Random random = new Random(0x5EED);
    for (int round = 0; round < 60; round++) {
      try (var fixture = new BackgroundCommitFixture(Flavor.JSON, VersioningType.SLIDING_SNAPSHOT,
          BackgroundCommitFixture.NODE_LIMIT)) {
        AbstractNodeTrxImpl.asyncCommitTestHook = null;
        fixture.wtx.close();
        final int number = round;
        final NodeTrx wtx = timed
            ? fixture.session.beginNodeTrx(1, TimeUnit.MILLISECONDS, AfterCommitState.KEEP_OPEN)
            : fixture.session.beginNodeTrx(BackgroundCommitFixture.NODE_LIMIT, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT);
        final History history = new History();
        final long seed = random.nextLong();
        final Call writer = new Call(() -> history.writeUntilClosed(fixture, wtx, new Random(seed)));
        final Call close = new Call(fixture.session::close);
        final long delay = TimeUnit.MICROSECONDS.toNanos(random.nextInt(40_000));
        writer.thread.start();
        LockSupport.parkNanos(delay);
        close.thread.start();
        close.awaitEnd();
        writer.awaitEnd();
        assertNull(close.failure, "round " + round);
        if (!(writer.failure instanceof IllegalStateException)) {
          throw new AssertionError("round " + number + ": not the refusal of a closed transaction", writer.failure);
        }
        assertThrows(IllegalStateException.class, wtx::commit);

        fixture.db.close();
        fixture.open();
        history.assertOneHistory(fixture, "round " + round + ", seed " + seed);
      }
    }
  }

  /** What the writer did, as far as it knows. */
  private static final class History {
    private final List<int[]> removed = new ArrayList<>();
    private int next = 1;
    private int target;
    private List<Integer> kept = List.of();

    private void writeUntilClosed(final BackgroundCommitFixture fixture, final NodeTrx wtx, final Random random) {
      while (true) {
        for (int inserts = random.nextInt(30); inserts >= 0; inserts--) {
          inOneChange(wtx, () -> FaultedStore.insert(wtx, next++));
        }
        wtx.awaitPendingAsyncCommit();
        inOneChange(wtx, () -> {
          target = 1 + random.nextInt(fixture.session.getMostRecentRevisionNumber());
          kept = values(fixture, target);
        });
        wtx.truncateTo(target);
        // Until the rollback the transaction still stands on what was removed.
        removed.add(new int[] {kept.isEmpty()
            ? 0
            : kept.getFirst(), next});
        wtx.rollback();
      }
    }

    /**
     * A move of the cursor takes no lock, so a close or a timed commit may come between it and the
     * insertion. One change keeps both out, and what is left of a closed transaction is its refusal.
     */
    private static void inOneChange(final NodeTrx wtx, final Runnable steps) {
      final InternalNodeTrx<?> writer = (InternalNodeTrx<?>) wtx;
      writer.beginChange();
      try {
        steps.run();
      } finally {
        writer.endChange();
      }
    }

    private void assertOneHistory(final BackgroundCommitFixture fixture, final String when) {
      List<Integer> before = List.of();
      final int newest = fixture.session.getMostRecentRevisionNumber();
      for (int revision = 1; revision <= newest; revision++) {
        final List<Integer> now = values(fixture, revision);
        assertTrue(now.size() >= before.size(), when);
        assertEquals(before, now.subList(now.size() - before.size(), now.size()), when + ", revision " + revision);
        for (int index = 1; index < now.size(); index++) {
          assertTrue(now.get(index - 1) > now.get(index), when + ", revision " + revision + ": " + now);
        }
        before = now;
      }
      for (final int[] range : removed) {
        assertFalse(before.stream().anyMatch(value -> value > range[0] && value < range[1]),
            () -> when + ": a value between " + range[0] + " and " + range[1] + " was removed");
      }
    }

    private static List<Integer> values(final BackgroundCommitFixture fixture, final int revision) {
      final String content = FaultedStore.content(fixture.session, revision);
      final String list = content.substring(content.indexOf('[') + 1, content.lastIndexOf(']')).strip();
      return list.isEmpty()
          ? List.of()
          : Stream.of(list.split(",")).map(value -> Integer.valueOf(value.strip())).toList();
    }
  }

  private static void haltAt(final BackgroundCommitFixture fixture, final Step step, final CountDownLatch goOn)
      throws InterruptedException {
    fixture.insertUntilPipelined(CANDIDATE - 2);
    fixture.wtx.awaitPendingAsyncCommit();
    final CountDownLatch reached = new CountDownLatch(1);
    fixture.onCommit(CANDIDATE - 1, stage -> {
      if (step.hook.equals(stage)) {
        reached.countDown();
        BackgroundCommitFixture.awaitUninterruptibly(goOn);
      }
    });
    fixture.insertUntilPipelined(CANDIDATE - 1);
    assertTrue(reached.await(LONGEST_WAIT_MILLIS, TimeUnit.MILLISECONDS));
  }

  /** One call on a thread of its own. */
  private static final class Call {
    private final Thread thread;
    private volatile Throwable failure;

    private Call(final Executable call) {
      thread = new Thread(() -> {
        try {
          call.execute();
        } catch (final Throwable reported) {
          failure = reported;
        }
      });
      thread.setDaemon(true);
    }

    /**
     * The two waits under test poll, so a thread that waits is seen in a timed wait again and again.
     */
    private void startAndAwaitItsWait() {
      thread.start();
      int waiting = 0;
      while (waiting < 20 && thread.isAlive()) {
        if (thread.getState() == Thread.State.TIMED_WAITING) {
          waiting++;
        }
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1L));
      }
      assertTrue(thread.isAlive(), () -> "ended without waiting: " + failure);
    }

    private void awaitEnd() throws InterruptedException {
      thread.join(LONGEST_WAIT_MILLIS);
      assertFalse(thread.isAlive(), () -> "still waits at " + List.of(thread.getStackTrace()));
    }
  }
}
