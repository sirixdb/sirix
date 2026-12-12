/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.index.IndexType;
import io.sirix.utils.ReplayWorkDiagnostics;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The one rule that keeps every work budget honest: what a thread reads inside
 * {@link ReplayWorkDiagnostics#uncounted} reaches no counter, and every other event always does.
 *
 * <p>
 * Two required proof assertions re-read what the engine itself no longer needs: the stored record
 * before a known one is installed, and the stored summary at every handover across a commit. They
 * run with assertions enabled. The handover check is the one production use of this rule, because
 * it re-reads the summary through the cursor that raises a path step per move: without the rule its
 * reads would be charged to the commit it checks and every budget around that commit would bound
 * the check instead. The known-record check reads through the page container it already holds,
 * which raises no event, so it needs no wrapper. The converse is what makes the rule dangerous: a wrapper
 * around engine work takes that work out of every capture, which is a broken budget made green
 * without widening a bound. The budget README beside this class states the rule; these are the
 * behaviours it stands on, each read through the engine's own counters rather than through the
 * suppression flag.
 */
@Isolated
final class ReplayWorkDiagnosticsUncountedTest {

  /**
   * Three counters of the family {@code counting()} guards, so suppression is observed as the
   * budgets observe it. A capture fails outright when {@code -Dsirix.replay.workDiag=true} is absent,
   * which is this suite's half of the gate's assert-and-provide contract.
   */
  private static final WorkCapture EVENTS = WorkCapture.of(EngineWorkCounters.REPLAY_PATH_STEPS,
      EngineWorkCounters.REPLAY_RECORD_VISITS, EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS);

  @Test
  void engineWorkReachesEveryCounterItsEventRaises() throws Exception {
    final WorkReport work = EVENTS.run(() -> {
      ReplayWorkDiagnostics.pathStep();
      ReplayWorkDiagnostics.pathStep();
      ReplayWorkDiagnostics.pathStep();
      ReplayWorkDiagnostics.recordVisited(IndexType.DOCUMENT);
      ReplayWorkDiagnostics.recordVisited(IndexType.PATH_SUMMARY);
    });

    work.assertExactly(EngineWorkCounters.REPLAY_PATH_STEPS, 3, "the engine's own path steps stop being counted")
        .assertExactly(EngineWorkCounters.REPLAY_RECORD_VISITS, 2,
            "the engine's own record visits stop being counted, whichever index they belong to")
        .assertExactly(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS, 1,
            "a path-summary visit is charged to the document-only refinement as well");
  }

  @Test
  void aConsistencyCheckReachesNoCounterOnItsOwnThread() throws Exception {
    final WorkReport work = EVENTS.run(() -> ReplayWorkDiagnostics.uncounted(() -> {
      ReplayWorkDiagnostics.pathStep();
      ReplayWorkDiagnostics.recordVisited(IndexType.DOCUMENT);
      ReplayWorkDiagnostics.recordVisited(IndexType.PATH_SUMMARY);
      return null;
    }));

    work.assertZero(EngineWorkCounters.REPLAY_PATH_STEPS,
        "a commit-time assertion's path steps are charged to the commit it checks")
        .assertZero(EngineWorkCounters.REPLAY_RECORD_VISITS,
            "a commit-time assertion's record decodes are charged to the commit it checks")
        .assertZero(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS,
            "a commit-time assertion's document reads are charged to the commit it checks");
  }

  @Test
  void aCheckInsideACheckKeepsSuppressingUntilTheOutermostReturns() throws Exception {
    final WorkReport work = EVENTS.run(() -> {
      ReplayWorkDiagnostics.uncounted(() -> {
        ReplayWorkDiagnostics.uncounted(() -> {
          ReplayWorkDiagnostics.pathStep();
          return null;
        });
        ReplayWorkDiagnostics.pathStep();
        return null;
      });
      ReplayWorkDiagnostics.pathStep();
    });

    work.assertExactly(EngineWorkCounters.REPLAY_PATH_STEPS, 1,
        "a nested check's return switches counting back on inside the check still holding it");
  }

  @Test
  void aCheckThatThrowsLeavesItsThreadCounting() throws Exception {
    final WorkReport work = EVENTS.run(() -> {
      final IllegalStateException thrown =
          assertThrows(IllegalStateException.class, () -> ReplayWorkDiagnostics.uncounted(() -> {
            ReplayWorkDiagnostics.pathStep();
            throw new IllegalStateException("the stored record is gone");
          }));
      assertEquals("the stored record is gone", thrown.getMessage(), "the check's own failure surfaces unchanged");
      ReplayWorkDiagnostics.pathStep();
    });

    work.assertExactly(EngineWorkCounters.REPLAY_PATH_STEPS, 1,
        "a check that fails leaves its thread suppressed, and every later budget on it reads zero");
  }

  @Test
  void anotherThreadKeepsCountingWhileACheckRuns() throws Exception {
    final WorkReport work = EVENTS.run(() -> ReplayWorkDiagnostics.uncounted(() -> {
      ReplayWorkDiagnostics.pathStep();
      final Thread other = new Thread(ReplayWorkDiagnostics::pathStep, "counts-while-another-thread-checks");
      other.start();
      try {
        other.join();
      } catch (final InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(interrupted);
      }
      return null;
    }));

    work.assertExactly(EngineWorkCounters.REPLAY_PATH_STEPS, 1,
        "one writer's commit-time assertion silences every other thread's work budget");
  }

  @Test
  void aCheckRunsExactlyOnceAndHandsBackItsOwnAnswer() {
    final AtomicInteger runs = new AtomicInteger();
    final Object difference = new Object();

    assertSame(difference, ReplayWorkDiagnostics.uncounted(() -> {
      runs.incrementAndGet();
      return difference;
    }), "what the check found must come back, to be put in the assertion's message");
    assertNull(ReplayWorkDiagnostics.uncounted(() -> {
      runs.incrementAndGet();
      return null;
    }), "the handover assertion reads a null difference as 'the held summary equals the stored one'");

    assertEquals(2, runs.get(),
        "the check runs exactly once per call, with the diagnostics gate off as well as on");
  }
}
