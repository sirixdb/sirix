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
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;

/** Who runs the background part of a pipelined commit, and how far it may go (TXN-707). */
@Isolated
@Timeout(value = 120, threadMode = ThreadMode.SEPARATE_THREAD)
@Verifies("TXN-707")
final class BackgroundCommitTest {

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
    assertEquals(Step.BEFORE_HARDENING, early.giveUp());
    assertFalse(early.startHardening());
    assertEquals(Step.BEFORE_HARDENING, early.step());

    final BackgroundCommit late = commit(new AtomicInteger());
    assertTrue(late.startHardening());
    assertEquals(Step.HARDENING, late.giveUp());
    assertFalse(late.reachCommitPoint());
    assertEquals(Step.HARDENING, late.step());
    assertTrue(late.isGivenUp());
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
  void aPartIsAbandonedIfItsThreadHasEndedInsideIt() throws InterruptedException {
    final BackgroundCommit commit = commit(new AtomicInteger());
    assertFalse(commit.isAbandoned(), "no thread has started it");
    assertTrue(commit.claim());
    assertFalse(commit.isAbandoned(), "its thread runs");
    commit.finish();
    assertFalse(commit.isAbandoned(), "it has finished");

    for (final boolean finishes : new boolean[] {true, false}) {
      final BackgroundCommit left = commit(new AtomicInteger());
      final Thread worker = new Thread(() -> {
        left.claim();
        if (finishes) {
          left.finish();
        }
      });
      worker.start();
      worker.join();
      assertEquals(!finishes, left.isAbandoned());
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
   * The part ends between two looks of the waiting call at it, and has not given its slot back yet.
   * It is not taken for one that lost its thread, which would end the writer after a commit that is
   * well.
   */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aPartThatEndsWhileACallLooksAtItIsWaitedFor(final Flavor flavor) throws Exception {
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.INCREMENTAL, 3)) {
      store.insertUntilPipelined(1);
      final Semaphore slot = store.slot();
      slot.acquire();
      final BackgroundCommit ending = spy(commit(new AtomicInteger()));
      assertTrue(ending.claim());
      doAnswer(_ -> {
        ending.finish();
        return false; // the answer from before the end
      }).doCallRealMethod().when(ending).isFinished();
      store.setBackgroundCommit(ending);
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
