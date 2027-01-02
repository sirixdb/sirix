/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.trx.node.BackgroundCommit.Step;
import io.sirix.access.trx.node.BackgroundCommitFixture.Outcome;
import io.sirix.access.trx.page.CommitStallTime;
import io.sirix.api.StorageEngineWriter;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.page.UberPage;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.MockedStatic;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static io.sirix.access.trx.node.BackgroundCommitFixture.awaitUninterruptibly;
import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;

/** Who runs the background part of a pipelined commit, and how far it may go (TXN-707). */
@Isolated
@Timeout(value = 120, threadMode = ThreadMode.SEPARATE_THREAD)
@Verifies("TXN-707")
final class BackgroundCommitTest {

  private static final String STALL_PROPERTY = "sirix.commit.stallTimeoutMillis";

  @AfterEach
  void restore() {
    AbstractNodeTrxImpl.asyncCommitTestHook = null;
  }

  private static BackgroundCommit commit(final AtomicInteger runs) {
    return new BackgroundCommit(_ -> runs.incrementAndGet(), mock(StorageEngineWriter.class), new UberPage(), 1L, 1,
        null, List.of());
  }

  @Test
  void thePartRunsOnceHoweverManyThreadsTakeIt() {
    final AtomicInteger runs = new AtomicInteger();
    final BackgroundCommit commit = commit(runs);
    commit.run();
    commit.run();
    assertFalse(commit.claim());
    assertEquals(1, runs.get());
  }

  @Test
  @Verifies("TXN-620")
  void theAnnouncementIsHandedOverOnce() {
    final BackgroundCommit commit = commit(new AtomicInteger());
    assertEquals(1, commit.takeAnnouncement());
    assertEquals(BackgroundCommit.WITHDRAWN, commit.takeAnnouncement());
  }

  @Test
  void aPartThatWasGivenUpGoesOnToNoFurtherStep() {
    final BackgroundCommit early = commit(new AtomicInteger());
    assertTrue(early.giveUp(Step.BEFORE_HARDENING));
    assertTrue(early.isGivenUp());
    assertFalse(early.startHardening());
    assertEquals(Step.BEFORE_HARDENING, early.step());

    final BackgroundCommit late = commit(new AtomicInteger());
    assertTrue(late.startHardening());
    assertTrue(late.giveUp(Step.HARDENING));
    assertFalse(late.reachCommitPoint());
    assertEquals(Step.HARDENING, late.step());
    assertTrue(late.isGivenUp());
  }

  @Test
  void onlyTheStepThatWasWaitedForIsGivenUp() {
    final BackgroundCommit commit = commit(new AtomicInteger());
    assertTrue(commit.startHardening());
    assertFalse(commit.giveUp(Step.BEFORE_HARDENING), "it has gone on to the hardening");
    assertFalse(commit.isGivenUp());
    assertTrue(commit.reachCommitPoint(), "what was not given up goes on");
    assertFalse(commit.giveUp(Step.HARDENING), "it has crossed the commit point");
    commit.finish();
    assertFalse(commit.giveUp(Step.DURABLE), "it has finished");
    assertFalse(commit.isGivenUp());
  }

  @Test
  void aPartIsRunningFromItsClaimToItsEndOrTheEndOfItsThread() throws InterruptedException {
    final BackgroundCommit commit = commit(new AtomicInteger());
    assertFalse(commit.isRunning());
    assertTrue(commit.claim());
    assertTrue(commit.isRunning());
    commit.finish();
    assertFalse(commit.isRunning());

    final BackgroundCommit left = commit(new AtomicInteger());
    final Thread worker = new Thread(left::claim);
    worker.start();
    worker.join();
    assertFalse(left.isRunning());
    assertFalse(left.isFinished());
    assertFalse(left.claim(), "a part that was started is not started again");
  }

  @Test
  void onlyAPartWhoseThreadEndedInsideItIsAbandoned() throws InterruptedException {
    final BackgroundCommit commit = commit(new AtomicInteger());
    assertFalse(commit.isAbandoned(), "not started");
    assertTrue(commit.claim());
    assertFalse(commit.isAbandoned(), "running");
    commit.finish();
    assertFalse(commit.isAbandoned(), "finished, its thread goes on");

    final BackgroundCommit ended = commit(new AtomicInteger());
    final Thread worker = new Thread(() -> {
      ended.claim();
      ended.finish();
    });
    worker.start();
    worker.join();
    assertFalse(ended.isAbandoned(), "finished, its thread has ended");

    final BackgroundCommit left = commit(new AtomicInteger());
    final Thread lost = new Thread(left::claim);
    lost.start();
    lost.join();
    assertTrue(left.isAbandoned(), "its thread has ended inside it");
  }

  /**
   * The part finishes while a call looks at it, and its slot comes back only after the call has
   * looked once more. The commit is durable and its thread lives, so that the transaction goes on.
   */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aPartThatFinishesDuringALookIsNotGivenUp(final Flavor flavor) throws Exception {
    final CountDownLatch published = new CountDownLatch(1);
    final CountDownLatch looked = new CountDownLatch(1);
    final CountDownLatch finished = new CountDownLatch(1);
    final CountDownLatch lookedAgain = new CountDownLatch(1);
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.INCREMENTAL, 3)) {
      store.onCommit(1, stage -> {
        switch (stage) {
          case "before-pending-root-cleanup" -> {
            published.countDown();
            awaitUninterruptibly(looked);
          }
          case "part-finished" -> {
            finished.countDown();
            awaitUninterruptibly(lookedAgain);
          }
          case "slot-look" -> {
            if (finished.getCount() == 0) {
              lookedAgain.countDown();
            }
            looked.countDown();
            awaitUninterruptibly(finished);
          }
          default -> {
            // The other steps go on.
          }
        }
      });
      store.insertUntilPipelined(1);
      awaitUninterruptibly(published);
      try {
        store.wtx.awaitPendingAsyncCommit();
      } finally {
        lookedAgain.countDown();
      }
      store.assertPublished(2);
      store.insertUntilPipelined(2);
      store.wtx.commit();
      assertEquals(1, store.slot().availablePermits());
    }
  }

  /**
   * Whatever ends the part gives its slot back: an error at its very end, after a part that went well and
   * after one that failed. The next commit would wait for the slot for ever.
   */
  @ParameterizedTest
  @CsvSource({"JSON,false", "XML,false", "JSON,true", "XML,true"})
  void anErrorAtTheEndOfThePartGivesTheSlotBack(final Flavor flavor, final boolean failed) throws Exception {
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.INCREMENTAL, 3)) {
      store.onCommit(1, stage -> {
        if ("part-finished".equals(stage) || failed && "before-harden".equals(stage)) {
          throw new AssertionError(stage);
        }
      });
      store.insertUntilPipelined(1);
      assertTrue(store.slot().tryAcquire(1, TimeUnit.MINUTES), "the slot came back");
      store.slot().release();
      if (failed) {
        assertThrows(RuntimeException.class, store.wtx::awaitPendingAsyncCommit);
        store.assertPublished(1);
        store.close(store.wtx);
      } else {
        store.wtx.awaitPendingAsyncCommit();
        store.assertPublished(2);
        store.insertUntilPipelined(2);
        store.wtx.commit();
      }
      assertEquals(1, store.slot().availablePermits());
    }
  }

  /** Where the part stands still, and the next stop on its way when it goes on. */
  static Stream<Arguments> stepsThatEnd() {
    return Stream.of(Flavor.values())
                 .flatMap(flavor -> Stream.of(Arguments.of(flavor, "before-harden", "hardening-started"),
                     Arguments.of(flavor, "hardened", "after-publication"),
                     Arguments.of(flavor, "before-pending-root-cleanup", "part-finished")));
  }

  /**
   * The part leaves its step at the moment at which a call stops waiting for it, because the step has
   * taken the stall time. The next step has its own time, and a finished part needs none, so that the
   * part is not given up: the revision is published, and the transaction goes on.
   */
  @ParameterizedTest
  @MethodSource("stepsThatEnd")
  void aPartThatGoesOnAsItsTimeRunsOutIsNotGivenUp(final Flavor flavor, final String standsAt, final String goesOnTo)
      throws Exception {
    final long stallMillis = 100L;
    final CountDownLatch standing = new CountDownLatch(1);
    final CountDownLatch timeIsUp = new CountDownLatch(1);
    final CountDownLatch wentOn = new CountDownLatch(1);
    final CountDownLatch lookedAgain = new CountDownLatch(1);
    final AtomicInteger looks = new AtomicInteger();
    System.setProperty(STALL_PROPERTY, Long.toString(stallMillis));
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.INCREMENTAL, 3)) {
      store.onCommit(1, stage -> {
        if (stage.equals(standsAt)) {
          standing.countDown();
          awaitUninterruptibly(timeIsUp);
        } else if (stage.equals(goesOnTo)) {
          wentOn.countDown();
          awaitUninterruptibly(lookedAgain);
        } else if ("slot-look".equals(stage)) {
          // The first look starts the clock of the step. The second one comes after its time, and the
          // part goes on behind what the call has read by then.
          final int look = looks.incrementAndGet();
          if (look > 2) {
            lookedAgain.countDown();
          }
        } else if ("slot-give-up".equals(stage)) {
          timeIsUp.countDown();
          awaitUninterruptibly(wentOn);
        }
      });
      store.insertUntilPipelined(1);
      awaitUninterruptibly(standing);
      try {
        store.wtx.awaitPendingAsyncCommit();
      } finally {
        timeIsUp.countDown();
        lookedAgain.countDown();
      }
      assertEquals(0L, wentOn.getCount(), "the time of the step has run out");
      store.assertPublished(2);
      store.insertUntilPipelined(2);
      store.wtx.commit();
      assertEquals(1, store.slot().availablePermits());
    } finally {
      System.clearProperty(STALL_PROPERTY);
    }
  }

  /** The thread that started the part is gone and left no trace: neither a failure nor the slot. */
  @ParameterizedTest
  @CsvSource({"JSON,BEFORE_HARDENING", "XML,BEFORE_HARDENING", "JSON,HARDENING", "XML,HARDENING", "JSON,DURABLE",
      "XML,DURABLE"})
  void aThreadThatEndsInsideThePartIsNotWaitedFor(final Flavor flavor, final Step reached) throws Exception {
    final Outcome outcome = switch (reached) {
      case BEFORE_HARDENING -> Outcome.NOT_COMMITTED;
      case HARDENING -> Outcome.UNKNOWN;
      case DURABLE -> Outcome.DURABLE;
    };
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.INCREMENTAL, 3)) {
      try (MockedStatic<CompletableFuture> submission = mockStatic(CompletableFuture.class, CALLS_REAL_METHODS)) {
        submission.when(() -> CompletableFuture.runAsync(any(Runnable.class))).thenAnswer(call -> {
          final BackgroundCommit commit = call.getArgument(0);
          final Thread worker = new Thread(() -> {
            commit.claim();
            if (reached != Step.BEFORE_HARDENING) {
              commit.startHardening();
            }
            if (reached == Step.DURABLE) {
              requireNonNull(commit.committingWriter()).hardenCommit(commit.pendingUberPage(), true);
              commit.reachCommitPoint();
            }
          });
          worker.start();
          worker.join();
          return new CompletableFuture<Void>();
        });
        store.insertUntilPipelined(1);
      }
      for (int attempt = 0; attempt < 2; attempt++) {
        final RuntimeException reported = assertThrows(RuntimeException.class, store.wtx::awaitPendingAsyncCommit);
        assertEquals(outcome == Outcome.UNKNOWN, reported instanceof CommitOutcomeUnknownException);
        if (outcome != Outcome.UNKNOWN) {
          assertTrue(reported instanceof SirixIOException);
        }
      }
      for (final var write : store.writes()) {
        assertThrows(RuntimeException.class, write);
      }
      store.assertPublished(outcome == Outcome.DURABLE
          ? 2
          : 1);
      store.close(store.wtx);
      store.assertNoWriterHoldsAFile();
      int candidate = 2;
      if (outcome == Outcome.NOT_COMMITTED) {
        // The numbers go to the next writers, and nothing of the lost revision answers for them.
        store.assertNextWriterCommits(1);
        store.assertNextWriterCommits(2);
        candidate = 4;
      }
      store.assertReopened(outcome, candidate);
    }
  }

  /**
   * The background part has ended, and its slot is not free: the part gives it back in a moment, or
   * the page writes of a commit on another thread have it. The caller waits, and nothing is given up.
   */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aSlotThatAnotherCommitHoldsIsWaitedFor(final Flavor flavor) throws Exception {
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.INCREMENTAL, 3)) {
      store.insertUntilPipelined(1);
      final Semaphore slot = store.slot();
      slot.acquire();
      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread waiting = new Thread(() -> store.wtx.awaitPendingAsyncCommit());
      waiting.setUncaughtExceptionHandler((_, reported) -> failure.set(reported));
      waiting.start();
      while (waiting.isAlive() && waiting.getState() != Thread.State.TIMED_WAITING) {
        Thread.onSpinWait();
      }
      slot.release();
      waiting.join();
      assertNull(failure.get());
      store.insertUntilPipelined(2);
      store.wtx.awaitPendingAsyncCommit();
      store.assertPublished(3);
    }
  }

  /**
   * The other thread does not come back: the call ends with an error, and the commit before is no
   * failure.
   */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aSlotThatNobodyGivesBackEndsTheWait(final Flavor flavor) throws Exception {
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.INCREMENTAL, 3)) {
      store.insertUntilPipelined(1);
      final Semaphore slot = store.slot();
      slot.acquire();
      System.setProperty(CommitStallTime.PROPERTY, "200");
      try {
        assertThrows(SirixIOException.class, store.wtx::awaitPendingAsyncCommit);
      } finally {
        System.clearProperty(CommitStallTime.PROPERTY);
        slot.release();
      }
      store.insertUntilPipelined(2);
      store.wtx.awaitPendingAsyncCommit();
      store.assertPublished(3);
    }
  }
}
