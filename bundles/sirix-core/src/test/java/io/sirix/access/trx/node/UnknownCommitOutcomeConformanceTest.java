/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import com.google.gson.stream.JsonReader;
import io.sirix.access.Databases;
import io.sirix.access.ResourceAccessScope;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.TransactionManagerImpl;
import io.sirix.api.CommitOutcome;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.Transaction;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.TransactionCommitException;
import io.sirix.exception.TransactionCommitException.Outcome;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.InjectedBarrierFailure;
import io.sirix.io.fault.ForceFaults.InjectedFatalError;
import io.sirix.io.fault.ForceFaults.InjectedWriteFailure;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.json.shredder.ParallelJsonShredder;
import io.sirix.spec.Verifies;
import io.sirix.utils.OS;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DynamicNode;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * A commit whose durability is unknown ({@code spec: TXN-705}).
 *
 * <p>
 * {@link ForceFaults} fails one durability barrier of a commit: a force of the data file or of the
 * revisions file, or a write through a write-through channel, on the real {@code FILE_CHANNEL} and
 * {@code MEMORY_MAPPED} backends. Each barrier of each commit path is failed in turn, once with the
 * unforced bytes kept and once with them lost. A run without a failure gives the number of barriers
 * and what every revision holds.
 *
 * <p>
 * Each case checks the clauses of the requirement in order: the commit reports
 * {@link CommitOutcomeUnknownException} and not a failure; the resource refuses every write through
 * the failed writer, its session and a second database handle; no barrier is issued on the resource
 * again, not by a close either; and after the database was closed and opened again the resolved
 * outcome is exactly what the store shows, before and after the next writer ran recovery.
 */
@Isolated
@Timeout(900)
@Verifies("TXN-705")
final class UnknownCommitOutcomeConformanceTest {

  /** How the failing commit is started. */
  enum CommitPath {
    /** {@code commit()} called by the application. */
    EXPLICIT,
    /** The intermediate commit of a bulk insertion under a node limit. */
    AUTO_COMMIT,
    /** The same, with hardening pipelined in the background. */
    ASYNC_COMMIT
  }

  /** Whether the reopened process starts with the caches of the failed one. */
  enum Reopen {
    WARM, COLD
  }

  private static final int NODE_LIMIT = 16;

  private static final int BULK_NODES = 40;

  private record Reference(int barriers, List<Integer> closeBarriers, int newest, Map<Integer, String> contents) {
  }

  private Path workRoot;

  private ForceFaults faults;

  private int databases;

  @BeforeEach
  void setUp() throws IOException {
    workRoot = Files.createTempDirectory("sirix-unknown-outcome-").toRealPath();
    faults = ForceFaults.install(workRoot);
  }

  @AfterEach
  void tearDown() throws IOException {
    faults.close();
    FaultedStore.deleteRecursive(workRoot);
  }

  @TestFactory
  Stream<DynamicNode> everyFailedBarrierLeavesAnOutcomeThatTheReopenedStoreConfirms() {
    final List<DynamicNode> cases = new ArrayList<>();
    for (final StorageType storage : new StorageType[] {StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED}) {
      for (final Flavor flavor : Flavor.values()) {
        for (final CommitPath path : CommitPath.values()) {
          if (path == CommitPath.ASYNC_COMMIT && storage != StorageType.FILE_CHANNEL) {
            // The pipelined commit exists on FILE_CHANNEL only; MEMORY_MAPPED refuses the mode.
            continue;
          }
          final Reference reference = reference(storage, flavor, path);
          assertTrue(reference.barriers() > 0, "a commit without a durability barrier proves nothing");
          for (int barrier = 1; barrier <= reference.barriers(); barrier++) {
            for (final Loss loss : Loss.values()) {
              for (final Reopen reopen : Reopen.values()) {
                final int failed = barrier;
                final String name = storage + " " + flavor + " " + path + " barrier " + barrier + " of "
                    + reference.barriers() + " " + loss + " " + reopen;
                if (reference.closeBarriers().contains(barrier)) {
                  cases.add(DynamicTest.dynamicTest(name + " (close of the committed writer)",
                      () -> failedCloseBarrier(storage, flavor, path, reference, failed, loss, reopen)));
                } else {
                  cases.add(DynamicTest.dynamicTest(name,
                      () -> failedBarrier(storage, flavor, path, reference, failed, loss, reopen)));
                }
              }
            }
          }
        }
      }
    }
    return cases.stream();
  }

  private Path newDatabase(final StorageType storage, final Flavor flavor) {
    final Path database = workRoot.resolve("db" + databases++);
    FaultedStore.create(database, flavor, storage);
    return database;
  }

  private static NodeTrx begin(final ResourceSession<?, ?> session, final CommitPath path) {
    return switch (path) {
      case EXPLICIT -> session.beginNodeTrx();
      case AUTO_COMMIT -> session.beginNodeTrx(NODE_LIMIT);
      case ASYNC_COMMIT -> session.beginNodeTrx(NODE_LIMIT, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT);
    };
  }

  /**
   * The writes of one case: at least two commits, so a failure can follow a commit of this instance.
   */
  private static void work(final NodeTrx wtx, final CommitPath path) {
    if (path == CommitPath.EXPLICIT) {
      FaultedStore.insert(wtx, 1);
      FaultedStore.insert(wtx, 2);
      wtx.commit();
      FaultedStore.insert(wtx, 3);
      wtx.commit();
    } else {
      FaultedStore.bulkInsert(wtx, BULK_NODES);
      wtx.commit();
    }
  }

  /**
   * Runs the writes of one case and returns the first report of the unknown outcome.
   *
   * <p>
   * Clause 2: under a pipelined commit a mutation that is already running when the background
   * hardening fails does not wait for it. It may fail with an error of its own first, here a read of
   * bytes the failed barrier took back; the rollback a caller answers a failed mutation with waits
   * for the hardening and must then report.
   * </p>
   */
  private CommitOutcomeUnknownException firstReport(final NodeTrx wtx, final CommitPath path) {
    try {
      work(wtx, path);
    } catch (final CommitOutcomeUnknownException unknown) {
      return unknown;
    } catch (final RuntimeException own) {
      assertEquals(CommitPath.ASYNC_COMMIT, path, () -> "only a pipelined commit leaves a mutation running: " + own);
      assertTrue(faults.fired(), () -> "a failure before the armed barrier is no consequence of it: " + own);
      return assertThrows(CommitOutcomeUnknownException.class, wtx::rollback, () -> describe() + " after " + own);
    }
    return fail("the armed barrier did not fail the writes: " + describe());
  }

  private Reference reference(final StorageType storage, final Flavor flavor, final CommitPath path) {
    final Path database = newDatabase(storage, flavor);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, flavor);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int base = session.getMostRecentRevisionNumber();
      final int barriers;
      final List<Integer> closeBarriers;
      try (final NodeTrx wtx = begin(session, path)) {
        faults.arm(0, Loss.KEPT);
        work(wtx, path);
        barriers = faults.barriers();
        closeBarriers = faults.closeBarriers();
      }
      final int newest = session.getMostRecentRevisionNumber();
      assertTrue(newest >= base + 2, "the case must commit at least twice, but committed " + (newest - base));
      final Map<Integer, String> contents = new HashMap<>();
      for (int revision = 1; revision <= newest; revision++) {
        contents.put(revision, FaultedStore.content(session, revision));
      }
      return new Reference(barriers, closeBarriers, newest, contents);
    } finally {
      Databases.removeDatabase(database);
    }
  }

  private void failedBarrier(final StorageType storage, final Flavor flavor, final CommitPath path,
      final Reference reference, final int barrier, final Loss loss, final Reopen reopen) {
    // Windows cannot shrink a file while a mapping of it may still be live, so neither the lost
    // bytes can be taken back nor can recovery truncate there -- see docs/KNOWN_LIMITATIONS.md.
    // The FILE_CHANNEL cases cover the requirement on Windows.
    assumeFalse(OS.isWindows() && storage == StorageType.MEMORY_MAPPED,
        "MEMORY_MAPPED in-place truncation is unsupported on Windows");
    final Path database = newDatabase(storage, flavor);
    try {
      final int candidate;
      final Instant timestamp;
      final Path marker;
      try (final Database<? extends ResourceSession<?, ?>> instance = FaultedStore.open(database, flavor)) {
        final int head;
        try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, flavor);
            final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
          marker = ((InternalResourceSession<?, ?>) session).getCommitFile();
          final NodeTrx wtx = begin(session, path);
          faults.arm(barrier, loss);

          // Clause 2: the commit, or the mutation whose intermediate commit failed, or the first
          // operation that waits for the failed background hardening, reports an unknown outcome.
          final CommitOutcomeUnknownException unknown = firstReport(wtx, path);
          assertTrue(faults.fired(), "the armed barrier was never reached");
          assertInstanceOf(InjectedBarrierFailure.class, rootCause(unknown), "the first failure must be the cause");
          candidate = unknown.getRevision();
          timestamp = unknown.getCommitTimestamp();
          final int published = session.getMostRecentRevisionNumber();
          assertEquals(published + 1, candidate, "the candidate is the revision after the published head");
          // Clause 3: from the report on, a refused operation leaves the files as they are.
          final int written = faults.modifications();

          // Clause 3: every write through the failed writer is refused with the same report.
          assertRefused(unknown, () -> FaultedStore.mutateInPlace(wtx));
          assertRefused(unknown, wtx::commit);
          assertRefused(unknown, wtx::rollback);
          assertRefused(unknown, () -> wtx.revertTo(1));
          assertRefused(unknown, () -> wtx.truncateTo(1));

          // Clause 6: while fenced, the candidate and every later number are unknown.
          assertEquals(CommitOutcome.UNKNOWN, session.resolveCommitOutcome(candidate, timestamp));
          assertEquals(CommitOutcome.UNKNOWN, session.resolveCommitOutcome(candidate + 1, timestamp));

          // Clause 3: published revisions stay readable and the candidate is not published.
          for (int revision = 1; revision <= published; revision++) {
            assertEquals(reference.contents().get(revision), FaultedStore.content(session, revision));
          }

          // Clause 4: the failed writer closes; clause 3: no writer is admitted, through any handle.
          assertDoesNotThrow(wtx::close);
          assertTrue(wtx.isClosed());
          assertRefused(unknown, session::beginNodeTrx);
          assertRefused(unknown, session::beginStorageEngineWriter);
          try (final Database<? extends ResourceSession<?, ?>> other = FaultedStore.open(database, flavor)) {
            final ResourceSession<?, ?> otherSession = other.beginResourceSession(FaultedStore.RESOURCE);
            assertRefused(unknown, otherSession::beginNodeTrx);
            assertRefused(unknown, otherSession::beginStorageEngineWriter);
            assertEquals(CommitOutcome.UNKNOWN, otherSession.resolveCommitOutcome(candidate, timestamp));
            // Clause 6: a closed session answers nothing, fenced or not.
            otherSession.close();
            assertThrows(IllegalStateException.class, () -> otherSession.resolveCommitOutcome(candidate, timestamp));
          }
          assertEquals(published, session.getMostRecentRevisionNumber());
          assertEquals(written, faults.modifications(), () -> "a refused operation changed the files: " + describe());
          head = published;
        }
        // Clause 3: the last session is closed, the instance is not. A new session shows the same.
        try (final ResourceSession<?, ?> session = instance.beginResourceSession(FaultedStore.RESOURCE)) {
          assertEquals(head, session.getMostRecentRevisionNumber());
          assertEquals(head, session.getHistoryTimestampsMicros().length);
          assertEquals(head, session.getRevisionNumber(timestamp), "a lookup by the timestamp of the candidate");
          for (int revision = 1; revision <= head; revision++) {
            assertEquals(reference.contents().get(revision), FaultedStore.content(session, revision));
          }
          assertEquals(CommitOutcome.UNKNOWN, session.resolveCommitOutcome(candidate, timestamp));
        }
      }

      // Clauses 3 and 4: nothing forced the resource again, and the recovery marker is still there.
      assertEquals(0, faults.barriersAfterFailure(), this::describe);
      assertTrue(Files.exists(marker), "closing must leave the recovery marker");

      // Clause 5: the open database instance has ended; the next one reads the files.
      if (reopen == Reopen.COLD) {
        Databases.clearGlobalCaches();
      }
      faults.arm(0, Loss.KEPT);
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, flavor);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        // Clause 6: the resolved outcome is what the reopened store shows.
        final CommitOutcome outcome = session.resolveCommitOutcome(candidate, timestamp);
        final int newest = session.getMostRecentRevisionNumber();
        if (outcome == CommitOutcome.COMMITTED) {
          assertEquals(candidate, newest);
          assertEquals(reference.contents().get(candidate), FaultedStore.content(session, candidate));
        } else {
          assertEquals(CommitOutcome.NOT_COMMITTED, outcome);
          assertEquals(candidate - 1, newest);
        }
        for (int revision = 1; revision < candidate; revision++) {
          assertEquals(reference.contents().get(revision), FaultedStore.content(session, revision));
        }

        // The next writer runs recovery: neither the answer nor the history changes, and it commits.
        try (final NodeTrx wtx = session.beginNodeTrx()) {
          assertEquals(outcome, session.resolveCommitOutcome(candidate, timestamp));
          assertEquals(newest, session.getMostRecentRevisionNumber());
          FaultedStore.insert(wtx, 7);
          wtx.commit();
        }
        assertEquals(newest + 1, session.getMostRecentRevisionNumber());
        assertEquals(outcome, session.resolveCommitOutcome(candidate, timestamp));
        for (int revision = 1; revision <= newest; revision++) {
          assertEquals(reference.contents().get(revision), FaultedStore.content(session, revision));
        }
      }
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /**
   * A force that the close of an already committed writer issues belongs to no commit: the commit
   * before it crossed its commit point and stays acknowledged (TXN-307). The failed force is still
   * not issued again, and the reopened store holds every acknowledged revision.
   */
  private void failedCloseBarrier(final StorageType storage, final Flavor flavor, final CommitPath path,
      final Reference reference, final int barrier, final Loss loss, final Reopen reopen) {
    final Path database = newDatabase(storage, flavor);
    try {
      final int acknowledged;
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, flavor);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        final NodeTrx wtx = begin(session, path);
        faults.arm(barrier, loss);
        try {
          work(wtx, path);
        } catch (final RuntimeException | AssertionError _) {
          // The writer is terminal after the failed cleanup of its durable commit; what it throws
          // when used again is TXN-307's business. The acknowledged commit is what counts here.
        }
        assertTrue(faults.fired(), "the armed barrier was never reached");
        acknowledged = session.getMostRecentRevisionNumber();
        assertTrue(acknowledged >= 2, "the commit before the failed close was acknowledged");
        try {
          wtx.close();
        } catch (final RuntimeException _) {
          assertTrue(wtx.isClosed(), "a failed close still closes the terminal writer");
        }
      }
      assertEquals(0, faults.barriersAfterFailure(), this::describe);

      if (reopen == Reopen.COLD) {
        Databases.clearGlobalCaches();
      }
      faults.arm(0, Loss.KEPT);
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, flavor);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        assertEquals(acknowledged, session.getMostRecentRevisionNumber());
        for (int revision = 1; revision <= acknowledged; revision++) {
          assertEquals(reference.contents().get(revision), FaultedStore.content(session, revision));
        }
        try (final NodeTrx wtx = session.beginNodeTrx()) {
          FaultedStore.insert(wtx, 7);
          wtx.commit();
        }
        assertEquals(acknowledged + 1, session.getMostRecentRevisionNumber());
      }
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /**
   * A pipelined commit whose hardening failed in the background, with nothing but a close after it:
   * the close is the first operation that waits, so it completes and reports the outcome, once.
   */
  @Test
  void closeIsTheFirstToLearnOfAFailedPipelinedCommit() {
    final Path database = newDatabase(StorageType.FILE_CHANNEL, Flavor.JSON);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int published = session.getMostRecentRevisionNumber();
      final NodeTrx wtx = session.beginNodeTrx(NODE_LIMIT, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT);
      final AtomicInteger pipelined = new AtomicInteger();
      final CountDownLatch mayHarden = new CountDownLatch(1);
      AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
        if ("before-submission".equals(stage)) {
          pipelined.incrementAndGet();
        } else if ("before-harden".equals(stage)) {
          // Hold the background hardening until the foreground has stopped writing.
          awaitUninterruptibly(mayHarden);
        }
      };
      faults.arm(1, Loss.KEPT);
      // Write until the first intermediate commit is handed to the background, then stop: no
      // operation of this transaction waits for it, or runs after it, before the close.
      for (int value = 0; pipelined.get() == 0; value++) {
        assertTrue(value < 4 * NODE_LIMIT, "the node limit never pipelined a commit");
        FaultedStore.insert(wtx, value);
      }
      mayHarden.countDown();

      final CommitOutcomeUnknownException unknown = assertThrows(CommitOutcomeUnknownException.class, wtx::close);
      assertEquals(1, pipelined.get(), "exactly one commit must have been pipelined");
      assertEquals(published + 1, unknown.getRevision());
      assertTrue(wtx.isClosed(), "the close completes before it reports");
      assertDoesNotThrow(wtx::close);
      assertRefused(unknown, session::beginNodeTrx);
      assertEquals(published, session.getMostRecentRevisionNumber());
    } finally {
      AbstractNodeTrxImpl.asyncCommitTestHook = null;
      assertEquals(0, faults.barriersAfterFailure(), this::describe);
      Databases.removeDatabase(database);
    }
  }

  /**
   * Clause 2: a mutation that fails on its own while the pipelined commit still hardens is not the
   * report. The rollback that answers it is the first operation that waits, so it reports the
   * outcome.
   */
  @Test
  void aMutationThatFailsWhileTheCommitHardensLeavesTheReportToTheRollback() {
    final Path database = newDatabase(StorageType.FILE_CHANNEL, Flavor.JSON);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int published = session.getMostRecentRevisionNumber();
      final NodeTrx wtx = session.beginNodeTrx(NODE_LIMIT, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT);
      final AtomicInteger pipelined = new AtomicInteger();
      final CountDownLatch mayHarden = new CountDownLatch(1);
      AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
        if ("before-submission".equals(stage)) {
          pipelined.incrementAndGet();
        } else if ("before-harden".equals(stage)) {
          awaitUninterruptibly(mayHarden);
        }
      };
      faults.arm(1, Loss.KEPT);
      for (int value = 0; pipelined.get() == 0; value++) {
        assertTrue(value < 4 * NODE_LIMIT, "the node limit never pipelined a commit");
        FaultedStore.insert(wtx, value);
      }

      // The cursor stands on the number just inserted, which takes no child.
      final RuntimeException own =
          assertThrows(RuntimeException.class, () -> ((JsonNodeTrx) wtx).insertNumberValueAsFirstChild(0));
      assertNull(CommitOutcomeUnknownException.findIn(own), "the mutation's own failure is not the report");
      assertFalse(faults.fired(), "the hardening has not reached its barrier yet");
      mayHarden.countDown();

      final CommitOutcomeUnknownException unknown = assertThrows(CommitOutcomeUnknownException.class, wtx::rollback);
      assertEquals(published + 1, unknown.getRevision());
      assertInstanceOf(InjectedBarrierFailure.class, rootCause(unknown), "the first failure must be the cause");
      assertRefused(unknown, () -> FaultedStore.insert(wtx, 0));
      assertDoesNotThrow(wtx::close);
      assertEquals(published, session.getMostRecentRevisionNumber());
    } finally {
      AbstractNodeTrxImpl.asyncCommitTestHook = null;
      assertEquals(0, faults.barriersAfterFailure(), this::describe);
      Databases.removeDatabase(database);
    }
  }

  /**
   * Clause 3: no writer is admitted while the failed writer is still open, and a request that was
   * already waiting for that writer is refused when its turn comes. Neither runs recovery nor changes
   * the files.
   */
  @Test
  void aWriterRequestIsRefusedWhileTheFailedWriterIsOpenAndAfterWaitingForIt() throws Exception {
    final Path database = newDatabase(StorageType.FILE_CHANNEL, Flavor.JSON);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final NodeTrx wtx = session.beginNodeTrx();
      FaultedStore.insert(wtx, 1);

      // This request arrives before the failure and waits for the open writer.
      final CompletableFuture<Throwable> waited = new CompletableFuture<>();
      final Thread requester = new Thread(() -> {
        try (NodeTrx _ = session.beginNodeTrx()) {
          waited.complete(null);
        } catch (final Throwable refusal) {
          waited.complete(refusal);
        }
      }, "waiting-writer-request");
      requester.start();
      while (requester.getState() != Thread.State.TIMED_WAITING) {
        assertTrue(requester.isAlive(), "the request ended before the writer it waits for: " + waited.getNow(null));
        Thread.onSpinWait();
      }

      faults.arm(1, Loss.LOST);
      final CommitOutcomeUnknownException unknown = assertThrows(CommitOutcomeUnknownException.class, wtx::commit);
      final int written = faults.modifications();

      assertRefused(unknown, session::beginNodeTrx);
      assertRefused(unknown, session::beginStorageEngineWriter);
      assertDoesNotThrow(wtx::close);

      final Throwable refusal = waited.get();
      requester.join();
      assertInstanceOf(CommitOutcomeUnknownException.class, refusal, "the waiting request was admitted");
      assertRefused(unknown, () -> {
        throw refusal;
      });
      assertEquals(written, faults.modifications(), () -> "a refused request changed the files: " + describe());
    } finally {
      assertEquals(0, faults.barriersAfterFailure(), this::describe);
      Databases.removeDatabase(database);
    }
  }

  /**
   * Clauses 2 and 3 for the storage-level writer, which has no node transaction in front of it: its
   * commit reports the unknown outcome, and its commit, rollback and truncation are refused with the
   * same report without touching the files.
   */
  @Test
  void theStorageLevelWriterReportsAndIsFenced() {
    final Path database = newDatabase(StorageType.FILE_CHANNEL, Flavor.JSON);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int published = session.getMostRecentRevisionNumber();
      final StorageEngineWriter writer = session.beginStorageEngineWriter();
      faults.arm(1, Loss.LOST);

      final CommitOutcomeUnknownException unknown = assertThrows(CommitOutcomeUnknownException.class, writer::commit);
      assertTrue(faults.fired(), "the armed barrier was never reached");
      assertInstanceOf(InjectedBarrierFailure.class, rootCause(unknown));
      assertEquals(published + 1, unknown.getRevision());
      final int written = faults.modifications();

      assertRefused(unknown, writer::commit);
      assertRefused(unknown, writer::rollback);
      assertRefused(unknown, () -> writer.truncateTo(1));
      assertEquals(written, faults.modifications(), () -> "a refused operation changed the files: " + describe());
      assertDoesNotThrow(writer::close);
      assertRefused(unknown, session::beginStorageEngineWriter);
      assertEquals(published, session.getMostRecentRevisionNumber());
      assertEquals(CommitOutcome.UNKNOWN, session.resolveCommitOutcome(published + 1, unknown.getCommitTimestamp()));
    } finally {
      assertEquals(0, faults.barriersAfterFailure(), this::describe);
      Databases.removeDatabase(database);
    }
  }

  /**
   * Clause 2: a pipelined commit whose committing thread fails after the page writes hardens in that
   * thread. If that hardening fails, the caller learns the unknown outcome; the earlier failure of
   * the thread is attached to the report and does not take its place.
   */
  @Test
  void anEarlierFailureOfTheCommittingThreadDoesNotReplaceTheReport() {
    final Path database = newDatabase(StorageType.FILE_CHANNEL, Flavor.JSON);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int published = session.getMostRecentRevisionNumber();
      final NodeTrx wtx = session.beginNodeTrx(NODE_LIMIT, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT);
      final IllegalStateException foreground = new IllegalStateException("the commit could not be handed over");
      AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
        if ("before-submission".equals(stage)) {
          throw foreground;
        }
      };
      faults.arm(1, Loss.KEPT);

      final CommitOutcomeUnknownException unknown =
          assertThrows(CommitOutcomeUnknownException.class, () -> FaultedStore.bulkInsert(wtx, BULK_NODES));

      assertTrue(faults.fired(), "the armed barrier was never reached");
      assertInstanceOf(InjectedBarrierFailure.class, rootCause(unknown));
      assertEquals(List.of(foreground), List.of(unknown.getSuppressed()));
      assertEquals(published + 1, unknown.getRevision());
      assertRefused(unknown, wtx::commit);
      assertRefused(unknown, wtx::rollback);
      assertDoesNotThrow(wtx::close);
      assertRefused(unknown, session::beginNodeTrx);
      assertEquals(published, session.getMostRecentRevisionNumber());
    } finally {
      AbstractNodeTrxImpl.asyncCommitTestHook = null;
      assertEquals(0, faults.barriersAfterFailure(), this::describe);
      Databases.removeDatabase(database);
    }
  }

  /**
   * Clause 1, the contrast: a write that fails before hardening starts and is no durability barrier
   * is known to precede the commit point (TXN-305). It is an ordinary failure, nothing is fenced, the
   * writer accepts the rollback, and the next writer commits in the same database instance.
   */
  @TestFactory
  Stream<DynamicTest> aFailedWriteBeforeHardeningIsAKnownFailure() {
    return Stream.of(CommitPath.values())
                 .map(path -> DynamicTest.dynamicTest(path.toString(), () -> failedBufferedWrite(path)));
  }

  private void failedBufferedWrite(final CommitPath path) {
    final Path database = newDatabase(StorageType.FILE_CHANNEL, Flavor.JSON);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int published = session.getMostRecentRevisionNumber();
      try (final NodeTrx wtx = begin(session, path)) {
        faults.armWrite(1);

        final RuntimeException failure = assertThrows(RuntimeException.class, () -> work(wtx, path));

        assertInstanceOf(InjectedWriteFailure.class, rootCause(failure), "the injected write failure is the cause");
        assertNull(CommitOutcomeUnknownException.findIn(failure), "a known failure was reported as unknown");
        assertEquals(0, faults.barriers(), () -> "the write failed after a barrier: " + describe());
        assertEquals(published, session.getMostRecentRevisionNumber());
        assertEquals(CommitOutcome.NOT_COMMITTED, session.resolveCommitOutcome(published + 1, Instant.now()));
        faults.arm(0, Loss.KEPT);
        assertDoesNotThrow(wtx::rollback);
      }

      try (final NodeTrx wtx = session.beginNodeTrx()) {
        FaultedStore.insert(wtx, 7);
        wtx.commit();
      }
      assertEquals(published + 1, session.getMostRecentRevisionNumber());
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /** A fatal error in a barrier propagates as itself and fences the resource all the same. */
  @Test
  void aFatalErrorPropagatesUnwrappedAndFencesTheResource() {
    final Path database = newDatabase(StorageType.FILE_CHANNEL, Flavor.JSON);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int published = session.getMostRecentRevisionNumber();
      final NodeTrx wtx = session.beginNodeTrx();
      FaultedStore.insert(wtx, 1);
      faults.armFatal(1);

      final InjectedFatalError fatal = assertThrows(InjectedFatalError.class, wtx::commit);

      final CommitOutcomeUnknownException refusal =
          assertThrows(CommitOutcomeUnknownException.class, () -> FaultedStore.mutateInPlace(wtx));
      assertSame(fatal, refusal.getCause());
      assertEquals(published + 1, refusal.getRevision());
      assertRefused(refusal, wtx::commit);
      assertRefused(refusal, wtx::rollback);
      assertDoesNotThrow(wtx::close);
      assertRefused(refusal, session::beginNodeTrx);
      assertEquals(CommitOutcome.UNKNOWN, session.resolveCommitOutcome(published + 1, refusal.getCommitTimestamp()));
    } finally {
      assertEquals(0, faults.barriersAfterFailure(), this::describe);
      Databases.removeDatabase(database);
    }
  }

  /**
   * Clause 5: a creation whose first commit has an unknown outcome is rolled back by the call that
   * created the resource, and removing the resource makes the outcome known. The caller learns a
   * plain failure, the name is free, and creating the resource again works in the same process.
   */
  @TestFactory
  List<DynamicTest> aCreationWhoseFirstCommitFailsIsRemovedAndReportedAsAKnownFailure() {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final StorageType storage : List.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED)) {
      final Path reference = newDatabase(storage, Flavor.JSON);
      final int barriers;
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(reference, Flavor.JSON)) {
        faults.arm(0, Loss.KEPT);
        db.createResource(ResourceConfiguration.newBuilder("created").storageType(storage).build());
        barriers = faults.barriers();
      } finally {
        Databases.removeDatabase(reference);
      }
      assertTrue(barriers > 0, "the first commit of a resource issues a durability barrier");
      for (int barrier = 1; barrier <= barriers; barrier++) {
        final int failed = barrier;
        cases.add(DynamicTest.dynamicTest(storage + " creation barrier " + barrier + " of " + barriers,
            () -> failedCreation(storage, failed)));
      }
    }
    return cases;
  }

  private void failedCreation(final StorageType storage, final int barrier) {
    final Path database = newDatabase(storage, Flavor.JSON);
    try {
      final boolean removed;
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON)) {
        final ResourceConfiguration.Builder configuration =
            ResourceConfiguration.newBuilder("created").storageType(storage);
        faults.arm(barrier, Loss.LOST);

        RuntimeException failure = null;
        try {
          assertTrue(db.createResource(configuration.build()));
        } catch (final RuntimeException thrown) {
          failure = thrown;
        }

        assertTrue(faults.fired(), "the armed barrier was never reached");
        assertEquals(0, faults.barriersAfterFailure(), this::describe);
        removed = failure != null;
        if (removed) {
          assertNull(CommitOutcomeUnknownException.findIn(failure),
              "the creation was removed, so its outcome is known: " + failure);
          assertInstanceOf(InjectedBarrierFailure.class, rootCause(failure), "the first failure is the cause");
          // A barrier of the commit made its outcome unknown until the removal: that report stays
          // attached. A barrier of the close that follows the commit point never made it unknown.
          assertEquals(!faults.closeBarriers().contains(barrier), carriesTheReportForDiagnosis(failure),
              "the report of the removed commit, attached to " + failure + "; " + describe());
          assertFalse(db.existsResource("created"), "the failed creation left a resource behind");

          // The name is free and the fence went with the resource: creating it again works at once.
          faults.arm(0, Loss.KEPT);
          assertTrue(db.createResource(ResourceConfiguration.newBuilder("created").storageType(storage).build()));
        } else {
          // The failed barrier followed the commit point of revision 0, so the creation stands
          // (TXN-307); the failed force is still not issued again.
          assertTrue(db.existsResource("created"), "an acknowledged creation was removed");
        }
      }

      faults.arm(0, Loss.KEPT);
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession("created");
          final NodeTrx wtx = session.beginNodeTrx()) {
        assertEquals(0, session.getMostRecentRevisionNumber());
        ((JsonNodeTrx) wtx).insertArrayAsFirstChild();
        wtx.commit();
        assertEquals(1, session.getMostRecentRevisionNumber());
      }
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /**
   * The parallel import rolls back by removing every resource it created. After that nothing of the
   * call exists, so a commit whose outcome was unknown is reported as an ordinary failure, and the
   * same import can run again in the same process.
   */
  @Test
  void aParallelImportWhoseCommitFailsRemovesWhatItCreatedAndIsAKnownFailure() {
    final Path database = newDatabase(StorageType.FILE_CHANNEL, Flavor.JSON);
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      faults.arm(0, Loss.KEPT);
      importInParallel(db, "reference");
      final int barriers = faults.barriers();
      assertTrue(barriers > 0, "an import issues a durability barrier");

      int rolledBack = 0;
      int reported = 0;
      for (int barrier = 1; barrier <= barriers; barrier++) {
        final String name = "imported-" + barrier;
        faults.arm(barrier, Loss.LOST);
        RuntimeException failure = null;
        try {
          importInParallel(db, name);
        } catch (final RuntimeException thrown) {
          failure = thrown;
        }
        assertTrue(faults.fired(), "barrier " + barrier + " of " + barriers + " was never reached");
        assertEquals(0, faults.barriersAfterFailure(), this::describe);
        faults.arm(0, Loss.KEPT);
        if (failure == null) {
          // The failed barrier followed the commit point: the import stands.
          assertTrue(db.existsResource(name));
          continue;
        }
        rolledBack++;
        assertNull(CommitOutcomeUnknownException.findIn(failure), "the import was removed: " + failure);
        assertInstanceOf(InjectedBarrierFailure.class, rootCause(failure));
        if (carriesTheReportForDiagnosis(failure)) {
          reported++;
        } else {
          // The creation of the resource could not force its files: refused before there was a commit to
          // report.
          assertTrue(failure.getMessage().contains("The operation was refused and wrote nothing"),
              "the report of the removed commit is lost: " + failure);
        }
        assertFalse(db.existsResource(name), "the failed import left its resource behind");
        importInParallel(db, name);
        assertTrue(db.existsResource(name));
      }
      assertTrue(rolledBack > 0, "no barrier of the import failed it");
      assertTrue(reported > 0, "no barrier failed the commit of the import");
    } finally {
      Databases.removeDatabase(database);
    }
  }

  private static void importInParallel(final Database<JsonResourceSession> database, final String name) {
    final Callable<JsonReader> partition = () -> JsonShredder.createStringReader("[1,2,3]");
    ParallelJsonShredder.shred(database, List.of(name), List.of(partition),
        resource -> ResourceConfiguration.newBuilder(resource).storageType(StorageType.FILE_CHANNEL).build(), 0, 1);
  }

  /** The fence belongs to one resource: its neighbour in the same database keeps committing. */
  @Test
  void aNeighbouringResourceKeepsCommitting() {
    final Path database = newDatabase(StorageType.FILE_CHANNEL, Flavor.JSON);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON)) {
      db.createResource(ResourceConfiguration.newBuilder("neighbour").storageType(StorageType.FILE_CHANNEL).build());
      try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
          final ResourceSession<?, ?> neighbour = db.beginResourceSession("neighbour");
          final NodeTrx wtx = session.beginNodeTrx();
          final NodeTrx neighbourWtx = neighbour.beginNodeTrx()) {
        FaultedStore.insert(wtx, 1);
        faults.arm(1, Loss.LOST);
        assertThrows(CommitOutcomeUnknownException.class, wtx::commit);

        final int before = neighbour.getMostRecentRevisionNumber();
        ((JsonNodeTrx) neighbourWtx).insertArrayAsFirstChild();
        neighbourWtx.commit();
        assertEquals(before + 1, neighbour.getMostRecentRevisionNumber());
        assertEquals(CommitOutcome.COMMITTED,
            neighbour.resolveCommitOutcome(before + 1, neighbour.getHistory(1).getFirst().getRevisionTimestamp()));
      }
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /**
   * Clause 5 with TXN-311: a removal that a policy decides on admits the resource's writer first. On
   * a fenced resource that admission is refused with the report and nothing is removed; the removal
   * that admits no writer still removes the resource.
   */
  @Test
  void aRemovalThatAdmitsTheWriterIsRefusedAndRemovesNothing() {
    final Path database = newDatabase(StorageType.FILE_CHANNEL, Flavor.JSON);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON)) {
      final CommitOutcomeUnknownException first;
      try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
          final NodeTrx wtx = session.beginNodeTrx()) {
        FaultedStore.insert(wtx, 1);
        faults.arm(1, Loss.LOST);
        first = assertThrows(CommitOutcomeUnknownException.class, wtx::commit);
      }
      final AtomicInteger admitted = new AtomicInteger();
      final ResourceAccessScope.Policy decidesOnTheRemoval = new ResourceAccessScope.Policy() {
        @Override
        public void checkDatabase(final Path databasePath, final boolean write) {
          // everything is allowed
        }

        @Override
        public void checkResource(final Path databasePath, final String resource, final boolean write) {
          // everything is allowed
        }

        @Override
        public void checkWrite() {
          // everything is allowed
        }

        @Override
        public boolean checksRemoval(final Path databasePath, final String resource) {
          return true;
        }

        @Override
        public void writerAdmitted(final NodeTrx writer) {
          admitted.incrementAndGet();
        }
      };

      final var scope = ResourceAccessScope.where(decidesOnTheRemoval);
      final CommitOutcomeUnknownException refused = assertThrows(CommitOutcomeUnknownException.class,
          () -> scope.call(() -> db.removeResource(FaultedStore.RESOURCE)));

      assertEquals(first.getRevision(), refused.getRevision());
      assertEquals(first.getCommitTimestamp(), refused.getCommitTimestamp());
      assertSame(first.getCause(), refused.getCause());
      assertEquals(0, admitted.get(), "no writer was admitted, so the policy was never asked");
      assertTrue(db.existsResource(FaultedStore.RESOURCE));
      try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        assertEquals(CommitOutcome.UNKNOWN,
            session.resolveCommitOutcome(first.getRevision(), first.getCommitTimestamp()));
      }

      db.removeResource(FaultedStore.RESOURCE);
      assertFalse(db.existsResource(FaultedStore.RESOURCE));
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /**
   * The internal coordinator reports the participant's commit as unknown, with the report as cause.
   */
  @Test
  void theCoordinatorReportsUnknownWithTheExceptionAsItsCause() {
    final Path database = newDatabase(StorageType.FILE_CHANNEL, Flavor.JSON);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final TransactionManagerImpl manager = new TransactionManagerImpl()) {
      final int published = session.getMostRecentRevisionNumber();
      final NodeTrx wtx = session.beginNodeTrx();
      FaultedStore.insert(wtx, 1);
      final Transaction transaction = manager.beginTransaction();
      transaction.add(wtx);
      faults.arm(1, Loss.KEPT);

      final TransactionCommitException failure = assertThrows(TransactionCommitException.class, transaction::commit);

      assertEquals(Outcome.UNKNOWN, failure.getOutcome());
      final CommitOutcomeUnknownException unknown =
          assertInstanceOf(CommitOutcomeUnknownException.class, failure.getCause());
      assertEquals(published + 1, unknown.getRevision());
      assertRefused(unknown, wtx::rollback);
      assertDoesNotThrow(transaction::close);
      assertDoesNotThrow(wtx::close);
    } finally {
      assertEquals(0, faults.barriersAfterFailure(), this::describe);
      Databases.removeDatabase(database);
    }
  }

  /**
   * A history entry answers for itself: a committed revision is {@code COMMITTED} only with its own
   * timestamp, and a revision beyond the head was not committed. A closed session answers nothing.
   */
  @Test
  void aKnownHistoryResolvesWithoutAFailure() {
    final Path database = newDatabase(StorageType.FILE_CHANNEL, Flavor.JSON);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON)) {
      final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
      final int newest = session.getMostRecentRevisionNumber();
      final Instant timestamp = session.getHistory(1).getFirst().getRevisionTimestamp();

      assertEquals(CommitOutcome.COMMITTED, session.resolveCommitOutcome(newest, timestamp));
      assertEquals(CommitOutcome.NOT_COMMITTED, session.resolveCommitOutcome(newest, timestamp.plusMillis(1)));
      assertEquals(CommitOutcome.NOT_COMMITTED, session.resolveCommitOutcome(newest + 1, timestamp));
      assertNotEquals(CommitOutcome.UNKNOWN, session.resolveCommitOutcome(0, timestamp));
      assertThrows(IllegalArgumentException.class, () -> session.resolveCommitOutcome(-1, timestamp));
      assertThrows(NullPointerException.class, () -> session.resolveCommitOutcome(newest, null));

      session.close();
      assertThrows(IllegalStateException.class, () -> session.resolveCommitOutcome(newest, timestamp));
    } finally {
      Databases.removeDatabase(database);
    }
  }

  private static void assertRefused(final CommitOutcomeUnknownException first, final Executable write) {
    final CommitOutcomeUnknownException refusal = assertThrows(CommitOutcomeUnknownException.class, write);
    assertEquals(first.getRevision(), refusal.getRevision());
    assertEquals(first.getCommitTimestamp(), refusal.getCommitTimestamp());
    assertSame(first.getCause(), refusal.getCause(), "a refusal names the first cause");
  }

  /** Whether a suppressed exception of the failure holds the report that the removal made moot. */
  private static boolean carriesTheReportForDiagnosis(final Throwable failure) {
    for (final Throwable suppressed : failure.getSuppressed()) {
      if (CommitOutcomeUnknownException.findIn(suppressed) != null) {
        return true;
      }
    }
    return false;
  }

  private static void awaitUninterruptibly(final CountDownLatch latch) {
    boolean interrupted = false;
    while (true) {
      try {
        latch.await();
        break;
      } catch (final InterruptedException _) {
        interrupted = true;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  private static Throwable rootCause(final Throwable failure) {
    Throwable cause = failure;
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause;
  }

  private String describe() {
    return "failed barrier: " + faults.failedBarrier() + "; barriers: " + faults.trace();
  }
}
