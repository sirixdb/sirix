/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.trx.node.BackgroundCommit.Step;
import io.sirix.access.trx.node.BackgroundCommitFixture.Outcome;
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
import org.mockito.MockedStatic;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
}
