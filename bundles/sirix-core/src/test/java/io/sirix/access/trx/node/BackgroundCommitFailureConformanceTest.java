/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.BackgroundCommitFixture.Executor;
import io.sirix.access.trx.node.BackgroundCommitFixture.Outcome;
import io.sirix.access.trx.node.BackgroundCommitFixture.Step;
import io.sirix.api.CommitOutcome;
import io.sirix.api.NodeTrx;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.io.bytepipe.ByteHandler;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.FFILz4Compressor;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ObservedHandler;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static io.sirix.access.trx.node.BackgroundCommitFixture.NODE_LIMIT;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Whatever ends the background part of a pipelined commit, the calls that wait for it return and
 * say what became of the commit ({@code spec: TXN-707}).
 *
 * <p>
 * The part is failed, stopped or lost at every one of its steps. Each case then checks the clauses
 * in order: the writer refuses every write, the published revisions stay readable, the close
 * releases the writer, the next writer is admitted or refused, and a cold reopen shows what the
 * outcome promised. What a revision holds comes from a model that knows only the inserted values.
 */
@Isolated
@Timeout(value = 600, threadMode = ThreadMode.SEPARATE_THREAD)
@Verifies("TXN-707")
@Verifies("TXN-620")
final class BackgroundCommitFailureConformanceTest {

  private static final String STALL_PROPERTY = "sirix.commit.stallTimeoutMillis";

  /**
   * The pipelined commit that fails; the one before it succeeds. Revision 1 is the empty container.
   */
  private static final int FAULTY_COMMIT = 2;

  private static final int CANDIDATE = FAULTY_COMMIT + 1;

  /** What ends a step; an unchecked exception, two kinds of errors and a checked exception. */
  enum Kind {
    EXCEPTION, OUT_OF_MEMORY, STACK_OVERFLOW, CHECKED;

    Throwable create() {
      return switch (this) {
        case EXCEPTION -> new IllegalStateException("injected");
        case OUT_OF_MEMORY -> new OutOfMemoryError("injected");
        case STACK_OVERFLOW -> new StackOverflowError("injected");
        case CHECKED -> new IOException("injected");
      };
    }
  }

  @AfterEach
  void restore() {
    AbstractNodeTrxImpl.asyncCommitTestHook = null;
    System.clearProperty(STALL_PROPERTY);
  }

  @TestFactory
  Stream<DynamicTest> aFailureAtEveryStepEndsTheWriterWithTheOutcomeOfThatStep() {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final Flavor flavor : Flavor.values()) {
      for (final VersioningType versioning : VersioningType.values()) {
        for (final Step step : BackgroundCommitFixture.steps(flavor)) {
          for (final Kind kind : Kind.values()) {
            for (final Executor executor : new Executor[] {Executor.HEALTHY, Executor.DROPPED}) {
              cases.add(DynamicTest.dynamicTest(
                  String.join("/", flavor.name(), versioning.name(), step.name(), kind.name(), executor.name()),
                  () -> failAt(flavor, versioning, step, kind, executor)));
            }
          }
        }
      }
    }
    return cases.stream();
  }

  private static void failAt(final Flavor flavor, final VersioningType versioning, final Step step, final Kind kind,
      final Executor executor) throws Exception {
    final Throwable injected = kind.create();
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, versioning, NODE_LIMIT)) {
      store.onCommit(FAULTY_COMMIT, stage -> {
        if (stage.equals(step.hook)) {
          BackgroundCommitFixture.<RuntimeException>sneakyThrow(injected);
        }
      });
      store.insertUntilPipelined(FAULTY_COMMIT, executor);
      if (executor == Executor.HEALTHY) {
        // Clause 4: the writer is over although no call has waited for the part.
        store.awaitBackgroundEnd();
      } else {
        assertWaitReports(store.wtx, step.outcome, injected);
      }
      store.assertNothingAnnounced();
      store.assertRefuses(step.outcome, CANDIDATE, injected);
      assertWaitReports(store.wtx, step.outcome, injected);
      assertWaitReports(store.wtx, step.outcome, injected);
      final int published = step.outcome == Outcome.DURABLE
          ? CANDIDATE
          : CANDIDATE - 1;
      store.assertPublished(published);

      final RuntimeException closing = store.close(store.wtx);
      switch (step.outcome) {
        case NOT_COMMITTED -> assertSame(injected, closing.getCause());
        case UNKNOWN -> assertNull(closing, "the outcome was reported before");
        default -> assertTrue(closing.getMessage().contains("uncommitted changes are lost"), closing::getMessage);
      }
      store.assertPublished(published);
      if (step.outcome == Outcome.UNKNOWN) {
        assertThrows(CommitOutcomeUnknownException.class, store.session::beginNodeTrx);
        store.assertReopened(step.outcome, CANDIDATE);
      } else {
        store.assertNextWriterCommits(published);
        store.assertReopened(Outcome.DURABLE, published + 1);
      }
    }
  }

  private static void assertWaitReports(final NodeTrx wtx, final Outcome outcome, final Throwable injected) {
    switch (outcome) {
      case NOT_COMMITTED ->
        assertSame(injected, assertThrows(SirixIOException.class, wtx::awaitPendingAsyncCommit).getCause());
      case UNKNOWN -> {
        final CommitOutcomeUnknownException unknown =
            assertThrows(CommitOutcomeUnknownException.class, wtx::awaitPendingAsyncCommit);
        assertEquals(CANDIDATE, unknown.getRevision());
        assertSame(injected, unknown.getCause());
      }
      default -> assertDoesNotThrow(wtx::awaitPendingAsyncCommit);
    }
  }

  /** Without a report before it, the close is what tells the caller. */
  @ParameterizedTest
  @EnumSource(Step.class)
  void theCloseReportsAFailureThatNobodyWasToldOf(final Step step) throws Exception {
    final Throwable injected = new OutOfMemoryError("injected");
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(Flavor.JSON, VersioningType.INCREMENTAL, 3)) {
      store.onCommit(FAULTY_COMMIT, failingAt(step.hook, injected));
      store.insertUntilPipelined(FAULTY_COMMIT, Executor.DROPPED);

      final RuntimeException closing = store.close(store.wtx);

      switch (step.outcome) {
        case NOT_COMMITTED -> assertSame(injected, closing.getCause());
        case UNKNOWN -> assertSame(injected, assertThrowsUnknown(closing).getCause());
        default -> assertTrue(closing instanceof SirixUsageException, closing::toString);
      }
      assertNull(store.close(store.wtx), "a second close has nothing to say");
      store.assertReopened(step.outcome, CANDIDATE);
    }
  }

  private static CommitOutcomeUnknownException assertThrowsUnknown(final RuntimeException reported) {
    return assertThrows(CommitOutcomeUnknownException.class, () -> {
      throw reported;
    });
  }

  private static Consumer<String> failingAt(final String hook, final Throwable injected) {
    return stage -> {
      if (stage.equals(hook)) {
        BackgroundCommitFixture.<RuntimeException>sneakyThrow(injected);
      }
    };
  }

  /**
   * Clause 2: a task that no thread runs is run by the first call that waits, and the writer goes on.
   */
  @ParameterizedTest
  @CsvSource({"JSON,DROPPED", "XML,DROPPED", "JSON,THREAD_ENDS", "XML,THREAD_ENDS"})
  void aCommitThatNoThreadStartsIsCarriedOutByTheCallThatWaits(final Flavor flavor, final Executor executor)
      throws Exception {
    for (final VersioningType versioning : VersioningType.values()) {
      try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, versioning, NODE_LIMIT)) {
        store.insertUntilPipelined(FAULTY_COMMIT, executor);
        assertEquals(CANDIDATE - 1, store.session.getMostRecentRevisionNumber());
        store.wtx.awaitPendingAsyncCommit();
        store.assertPublished(CANDIDATE);

        // The next pipelined commit waits for its predecessor as well.
        store.insertUntilPipelined(FAULTY_COMMIT + 1, executor);
        store.insertUntilPipelined(FAULTY_COMMIT + 2, executor);
        store.wtx.awaitPendingAsyncCommit();
        store.assertPublished(CANDIDATE + 2);
        store.assertNothingAnnounced();
        store.wtx.rollback();
        assertNull(store.close(store.wtx));
        store.assertReopened(Outcome.DURABLE, CANDIDATE + 2);
      }
    }
  }

  /** The same with nothing replaced: every thread of the common pool is busy and stays so. */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aCommitDoesNotNeedAThreadOfTheCommonPool(final Flavor flavor) throws Exception {
    final int threads = ForkJoinPool.getCommonPoolParallelism();
    final CountDownLatch busy = new CountDownLatch(threads);
    final CountDownLatch release = new CountDownLatch(1);
    for (int thread = 0; thread < threads; thread++) {
      ForkJoinPool.commonPool().execute(() -> {
        busy.countDown();
        BackgroundCommitFixture.awaitUninterruptibly(release);
      });
    }
    busy.await();
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.INCREMENTAL, NODE_LIMIT)) {
      store.insertUntilPipelined(FAULTY_COMMIT);
      store.wtx.awaitPendingAsyncCommit();
      store.assertPublished(CANDIDATE);
      store.wtx.rollback();
      assertNull(store.close(store.wtx));
    } finally {
      release.countDown();
    }
  }

  /** A refused task is hardened by the calling thread, or by the thread that got it all the same. */
  @ParameterizedTest
  @CsvSource({"JSON,REJECTED", "XML,REJECTED", "JSON,RUN_AND_REJECTED", "XML,RUN_AND_REJECTED"})
  void aRefusedTaskIsRunOnceAndEndsTheWriter(final Flavor flavor, final Executor executor) throws Exception {
    final List<String> stages = new ArrayList<>();
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.INCREMENTAL, NODE_LIMIT)) {
      store.onCommit(FAULTY_COMMIT, stages::add);
      store.insertUntilPipelined(FAULTY_COMMIT - 1);
      final Throwable refused =
          assertThrows(IllegalStateException.class, () -> store.insertUntilPipelined(FAULTY_COMMIT, executor));
      assertNotNull(refused);
      assertEquals(1, stages.stream().filter("hardened"::equals).count());
      assertDoesNotThrow(store.wtx::awaitPendingAsyncCommit);
      store.assertPublished(CANDIDATE);
      store.assertRefuses(Outcome.DURABLE, CANDIDATE, null);
      store.assertNothingAnnounced();
      assertNull(store.close(store.wtx));
      store.assertNextWriterCommits(CANDIDATE);
    }
  }

  /** The task runs, fails and is reported as refused: the caller learns the outcome of the part. */
  @ParameterizedTest
  @EnumSource(Step.class)
  void aRefusedTaskThatRanAndFailedReportsThePart(final Step step) throws Exception {
    final Throwable injected = new IllegalStateException("injected");
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(Flavor.JSON, VersioningType.FULL, NODE_LIMIT)) {
      store.onCommit(FAULTY_COMMIT, failingAt(step.hook, injected));
      store.insertUntilPipelined(FAULTY_COMMIT - 1);
      final RuntimeException reported = assertThrows(RuntimeException.class,
          () -> store.insertUntilPipelined(FAULTY_COMMIT, Executor.RUN_AND_REJECTED));
      switch (step.outcome) {
        case NOT_COMMITTED, UNKNOWN -> {
          assertSame(injected, reported.getCause());
          assertEquals(step.outcome == Outcome.UNKNOWN, reported instanceof CommitOutcomeUnknownException);
          assertEquals("unable to signal another worker", reported.getSuppressed()[0].getMessage());
        }
        default -> assertTrue(reported instanceof IllegalStateException, reported::toString);
      }
      store.assertRefuses(step.outcome, CANDIDATE, injected);
      store.close(store.wtx);
      store.assertReopened(step.outcome, CANDIDATE);
    }
  }

  /**
   * The task is refused, and the part fails on the thread of the caller: both are reported, and what
   * became of the commit is not hidden behind the refusal (TXN-705).
   */
  @ParameterizedTest
  @EnumSource(Step.class)
  void aRefusedTaskThatTheCallerCannotFinishReportsBoth(final Step step) throws Exception {
    final Throwable injected = new IllegalStateException("injected");
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(Flavor.JSON, VersioningType.FULL, NODE_LIMIT)) {
      store.onCommit(FAULTY_COMMIT, failingAt(step.hook, injected));
      store.insertUntilPipelined(FAULTY_COMMIT - 1);
      final Throwable reported =
          assertThrows(Throwable.class, () -> store.insertUntilPipelined(FAULTY_COMMIT, Executor.REJECTED));
      final String refusal = "unable to create native thread";
      switch (step.outcome) {
        case UNKNOWN -> {
          assertInstanceOf(CommitOutcomeUnknownException.class, reported);
          assertSame(injected, reported.getCause());
          assertEquals(refusal, reported.getSuppressed()[0].getMessage());
        }
        case NOT_COMMITTED -> {
          assertEquals(refusal, reported.getMessage());
          assertSame(injected, reported.getSuppressed()[0]);
          store.assertRefuses(step.outcome, CANDIDATE, reported);
        }
        default -> assertInstanceOf(IllegalStateException.class, reported);
      }
      store.assertPublished(step.outcome == Outcome.DURABLE
          ? CANDIDATE
          : CANDIDATE - 1);
      store.assertNothingAnnounced();
      store.close(store.wtx);
      store.assertReopened(step.outcome, CANDIDATE);
    }
  }

  /** Clause 1: the handling of the failure fails as well, once in the background. */
  @ParameterizedTest
  @CsvSource({"BEFORE_HARDENING,failure-recorded", "HARDENING_STARTED,failure-recorded", "HARDENED,failure-recorded",
      "HARDENING_STARTED,before-outcome-fence", "HARDENED,before-outcome-fence", "PUBLISHED,failure-recorded"})
  void aFailureOfTheFailureHandlingChangesNoOutcome(final Step step, final String handlerStage) throws Exception {
    final Throwable injected = new OutOfMemoryError("injected");
    final AtomicBoolean handlerFailed = new AtomicBoolean();
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(Flavor.XML, VersioningType.DIFFERENTIAL, 3)) {
      store.onCommit(FAULTY_COMMIT, stage -> {
        if (stage.equals(handlerStage) && handlerFailed.compareAndSet(false, true)) {
          throw new OutOfMemoryError("in the handler");
        }
        if (stage.equals(step.hook)) {
          BackgroundCommitFixture.<RuntimeException>sneakyThrow(injected);
        }
      });
      store.insertUntilPipelined(FAULTY_COMMIT);
      store.awaitBackgroundEnd();
      assertEquals(step.outcome != Outcome.DURABLE, handlerFailed.get());
      store.assertRefuses(step.outcome, CANDIDATE, injected);
      store.close(store.wtx);
      store.assertReopened(step.outcome, CANDIDATE);
    }
  }

  /** Clause 5: a resource that could not be fenced is not handed to the next writer. */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aWriterWhoseResourceCannotBeFencedStaysOpenUntilItCan(final Flavor flavor) throws Exception {
    final Throwable injected = new OutOfMemoryError("injected");
    final AtomicBoolean memoryIsBack = new AtomicBoolean();
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.FULL, NODE_LIMIT)) {
      store.onCommit(FAULTY_COMMIT, stage -> {
        if (stage.equals("before-outcome-fence") && !memoryIsBack.get()) {
          throw new OutOfMemoryError("no memory for the fence");
        }
        if (stage.equals("hardened")) {
          BackgroundCommitFixture.<RuntimeException>sneakyThrow(injected);
        }
      });
      store.insertUntilPipelined(FAULTY_COMMIT);
      store.awaitBackgroundEnd();
      for (int attempt = 0; attempt < 2; attempt++) {
        assertThrows(OutOfMemoryError.class, store.wtx::close);
        assertFalse(store.wtx.isClosed());
        assertThrows(OutOfMemoryError.class, store.wtx::commit);
      }
      memoryIsBack.set(true);
      final CommitOutcomeUnknownException unknown = assertThrowsUnknown(store.close(store.wtx));
      store.assertNoWriterHoldsAFile();
      assertSame(injected, unknown.getCause());
      assertThrows(CommitOutcomeUnknownException.class, store.session::beginNodeTrx);
      store.assertReopened(Outcome.UNKNOWN, CANDIDATE);
      // The part had reached the device: what the exception names is found after the reopen.
      assertEquals(CommitOutcome.COMMITTED,
          store.session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp()));
    }
  }

  @TestFactory
  Stream<DynamicTest> aPartThatStandsStillIsGivenUpInBoundedTime() {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final Flavor flavor : Flavor.values()) {
      for (final Step step : BackgroundCommitFixture.steps(flavor)) {
        for (final boolean interrupted : new boolean[] {false, true}) {
          cases.add(DynamicTest.dynamicTest(flavor + "/" + step + (interrupted
              ? "/interrupted"
              : ""), () -> standStillAt(flavor, step, interrupted)));
        }
      }
    }
    return cases.stream();
  }

  private static void standStillAt(final Flavor flavor, final Step step, final boolean interrupted) throws Exception {
    final CountDownLatch reached = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.SLIDING_SNAPSHOT, 3)) {
      try {
        store.onCommit(FAULTY_COMMIT, stage -> {
          if (stage.equals(step.hook)) {
            reached.countDown();
            BackgroundCommitFixture.awaitUninterruptibly(release);
          }
        });
        store.insertUntilPipelined(FAULTY_COMMIT);
        reached.await();
        System.setProperty(STALL_PROPERTY, "60");
        if (interrupted) {
          Thread.currentThread().interrupt();
        }
        final RuntimeException givenUp = assertThrows(RuntimeException.class, store.wtx::awaitPendingAsyncCommit);
        assertEquals(interrupted, Thread.interrupted(), "an interrupt is for the caller to see");
        assertEquals(step.outcome == Outcome.UNKNOWN, givenUp instanceof CommitOutcomeUnknownException);
        // The thread still stands inside the part.
        store.assertNothingAnnounced();

        // Clause 3: no later call waits again. With a limit that cannot pass, a wait would not end.
        System.setProperty(STALL_PROPERTY, "86400000");
        assertEquals(givenUp.getClass(),
            assertThrows(RuntimeException.class, store.wtx::awaitPendingAsyncCommit).getClass());
        for (final var write : store.writes()) {
          assertSame(givenUp.getCause(), assertThrows(givenUp.getClass(), write).getCause());
        }
        assertThrows(RuntimeException.class, store.wtx::close);
        assertFalse(store.wtx.isClosed(), "a thread still uses what the close would release");
        store.assertPublished(step.outcome == Outcome.DURABLE
            ? CANDIDATE
            : CANDIDATE - 1);
      } finally {
        release.countDown();
      }
      store.closeOnceReleased();
      // Whatever the thread did after it was given up, it published nothing.
      store.assertNoDiffOfAnUnpublishedRevision();
      store.assertPublished(step.outcome == Outcome.DURABLE
          ? CANDIDATE
          : CANDIDATE - 1);
      store.assertReopened(step.outcome, CANDIDATE);
    }
  }

  /** A part that goes on, however slowly, is not given up. */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aPartThatGoesOnFromStepToStepIsWaitedFor(final Flavor flavor) throws Exception {
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.FULL, NODE_LIMIT)) {
      store.onCommit(FAULTY_COMMIT, stage -> {
        try {
          TimeUnit.MILLISECONDS.sleep(120L);
        } catch (final InterruptedException interrupted) {
          throw new IllegalStateException(interrupted);
        }
      });
      store.insertUntilPipelined(FAULTY_COMMIT);
      System.setProperty(STALL_PROPERTY, "2000");
      assertDoesNotThrow(store.wtx::awaitPendingAsyncCommit);
      store.assertPublished(CANDIDATE);
      store.wtx.rollback();
      assertNull(store.close(store.wtx));
    }
  }

  /**
   * Clause 2: the interrupt of a caller that carries out the commit does not close the store's
   * channels.
   */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  void anInterruptedCallerCarriesOutTheCommitAndStaysInterrupted(final Flavor flavor) throws Exception {
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.FULL, NODE_LIMIT)) {
      store.insertUntilPipelined(FAULTY_COMMIT, Executor.DROPPED);
      Thread.currentThread().interrupt();
      store.wtx.awaitPendingAsyncCommit();
      assertTrue(Thread.interrupted());
      store.assertPublished(CANDIDATE);
      store.wtx.rollback();
      assertNull(store.close(store.wtx));
    }
  }

  /** TXN-305: a page that cannot be encoded ends nothing but the commit; the transaction goes on. */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aFailureOfThePageWritesLeavesTheTransactionAsItWas(final Flavor flavor) throws Exception {
    final OutOfMemoryError injected = new OutOfMemoryError("injected");
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.INCREMENTAL, NODE_LIMIT)) {
      store.insertUntilPipelined(1);
      store.wtx.awaitPendingAsyncCommit();
      final ResourceConfiguration configuration = store.session.getResourceConfig();
      final ByteHandlerPipeline healthy = configuration.byteHandlePipeline;
      setPipeline(configuration, new ByteHandlerPipeline(new ObservedHandler(new FFILz4Compressor(), () -> {
        throw injected;
      })));
      try {
        for (int attempt = 0; attempt < 2; attempt++) {
          assertSame(injected, assertThrows(OutOfMemoryError.class, () -> store.insertUntilPipelined(2)));
        }
      } finally {
        setPipeline(configuration, healthy);
      }
      store.insertUntilPipelined(3);
      store.wtx.awaitPendingAsyncCommit();
      store.assertPublished(4);
    }
  }

  /** What a helper of the page serialization in phase one does with its page (clause 6). */
  enum Helper {
    FAILS, STANDS_STILL
  }

  @ParameterizedTest
  @CsvSource({"JSON,FAILS", "XML,FAILS", "JSON,STANDS_STILL", "XML,STANDS_STILL"})
  void aHelperOfThePageSerializationEndsTheCommitInFrontOfItsCommitPoint(final Flavor flavor, final Helper kind)
      throws Exception {
    assumeTrue(ForkJoinPool.getCommonPoolParallelism() > 0);
    final OutOfMemoryError injected = new OutOfMemoryError("injected");
    final CountDownLatch release = new CountDownLatch(1);
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(flavor, VersioningType.INCREMENTAL, 3_000)) {
      final AtomicReference<Thread> foreground = new AtomicReference<>(Thread.currentThread());
      final CountDownLatch helperInside = new CountDownLatch(1);
      final ResourceConfiguration configuration = store.session.getResourceConfig();
      final ByteHandlerPipeline healthy = configuration.byteHandlePipeline;
      final ByteHandler faulty = mock(ByteHandler.class);
      when(faulty.supportsMemorySegments()).thenReturn(true);
      doAnswer(call -> {
        if (Thread.currentThread() == foreground.get()) {
          // Leaves a page to the helper.
          assertTrue(helperInside.await(60L, TimeUnit.SECONDS), "no helper took part");
        } else {
          helperInside.countDown();
          if (kind == Helper.FAILS) {
            throw injected;
          }
          BackgroundCommitFixture.awaitUninterruptibly(release);
        }
        return healthy.compress(call.<MemorySegment>getArgument(0));
      }).when(faulty).compress(any(MemorySegment.class));
      setPipeline(configuration, new ByteHandlerPipeline(faulty));
      System.setProperty(STALL_PROPERTY, "60");
      try {
        final Throwable failure = assertThrows(Throwable.class, () -> store.insertUntilPipelined(1));
        if (kind == Helper.FAILS) {
          assertSame(injected, failure);
        } else {
          // The helper may still read the pages that a further mutation would change.
          assertThrows(RuntimeException.class, store::insert);
          assertThrows(SirixIOException.class, store.wtx::rollback);
          assertThrows(RuntimeException.class, store.wtx::commit);
          assertThrows(RuntimeException.class, ((InternalNodeTrx<?>) store.wtx)::abort);
          assertFalse(store.wtx.isClosed());
        }
      } finally {
        release.countDown();
        setPipeline(configuration, healthy);
      }
      store.assertPublished(1);
      if (kind == Helper.FAILS) {
        store.wtx.rollback();
        assertNull(store.close(store.wtx));
      } else {
        while (!store.wtx.isClosed()) {
          try {
            ((InternalNodeTrx<?>) store.wtx).abort();
          } catch (final RuntimeException _) {
            Thread.sleep(5L);
          }
        }
      }
      store.assertNextWriterCommits(1);
    }
  }

  private static void setPipeline(final ResourceConfiguration configuration, final ByteHandlerPipeline pipeline)
      throws ReflectiveOperationException {
    final var field = ResourceConfiguration.class.getDeclaredField("byteHandlePipeline");
    field.setAccessible(true);
    field.set(configuration, pipeline);
  }

  /**
   * One random run: how much is written, which commit fails, where, with what and on which thread.
   */
  record Run(Flavor flavor, VersioningType versioning, int nodeLimit, int faultyCommit, Step step, Kind kind,
      Executor executor, int moreValues) {
  }

  @Provide
  Arbitrary<Run> runs() {
    return Combinators.combine(Arbitraries.of(Flavor.class), Arbitraries.of(VersioningType.class),
        Arbitraries.integers().between(1, 9), Arbitraries.integers().between(1, 5), Arbitraries.of(Step.class),
        Arbitraries.of(Kind.class), Arbitraries.of(Executor.HEALTHY, Executor.DROPPED, Executor.THREAD_ENDS),
        Arbitraries.integers().between(0, 12))
                      .as(Run::new)
                      .filter(run -> BackgroundCommitFixture.steps(run.flavor()).contains(run.step()));
  }

  /** The store always holds a prefix of the model that is one the outcome allows. */
  @Property(tries = 60)
  void theStoreHoldsWhatTheOutcomeOfTheFailedCommitPromises(@ForAll("runs") final Run run) throws Exception {
    final int candidate = run.faultyCommit() + 1;
    try (BackgroundCommitFixture store = new BackgroundCommitFixture(run.flavor(), run.versioning(), run.nodeLimit())) {
      store.onCommit(run.faultyCommit(), failingAt(run.step().hook, run.kind().create()));
      // A mutation that comes while the part fails may be the first that is refused.
      RuntimeException refused = null;
      try {
        store.insertUntilPipelined(run.faultyCommit(), run.executor());
        for (int more = 0; more < run.moreValues(); more++) {
          store.insert();
        }
      } catch (final RuntimeException failure) {
        refused = failure;
      }
      if (refused == null) {
        assertWaitEnds(store.wtx, run.step().outcome);
      }
      store.close(store.wtx);
      store.assertPublished(run.step().outcome == Outcome.DURABLE
          ? candidate
          : candidate - 1);
      store.assertReopened(run.step().outcome, candidate);
    } finally {
      AbstractNodeTrxImpl.asyncCommitTestHook = null;
    }
  }

  private static void assertWaitEnds(final NodeTrx wtx, final Outcome outcome) {
    if (outcome == Outcome.DURABLE) {
      assertDoesNotThrow(wtx::awaitPendingAsyncCommit);
    } else {
      final RuntimeException reported = assertThrows(RuntimeException.class, wtx::awaitPendingAsyncCommit);
      assertEquals(outcome == Outcome.UNKNOWN, reported instanceof CommitOutcomeUnknownException);
    }
  }
}
