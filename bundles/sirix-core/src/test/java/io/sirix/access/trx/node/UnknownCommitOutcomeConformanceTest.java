/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.TransactionManagerImpl;
import io.sirix.api.CommitOutcome;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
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
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.spec.Verifies;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

  private record Reference(int barriers, int newest, Map<Integer, String> contents) {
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
                cases.add(DynamicTest.dynamicTest(storage + " " + flavor + " " + path + " barrier " + barrier + " of "
                    + reference.barriers() + " " + loss + " " + reopen,
                    () -> failedBarrier(storage, flavor, path, reference, failed, loss, reopen)));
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

  /** The writes of one case: at least two commits, so a failure can follow a commit of this instance. */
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

  private Reference reference(final StorageType storage, final Flavor flavor, final CommitPath path) {
    final Path database = newDatabase(storage, flavor);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, flavor);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int base = session.getMostRecentRevisionNumber();
      final int barriers;
      try (final NodeTrx wtx = begin(session, path)) {
        faults.arm(0, Loss.KEPT);
        work(wtx, path);
        barriers = faults.barriers();
      }
      final int newest = session.getMostRecentRevisionNumber();
      assertTrue(newest >= base + 2, "the case must commit at least twice, but committed " + (newest - base));
      final Map<Integer, String> contents = new HashMap<>();
      for (int revision = 1; revision <= newest; revision++) {
        contents.put(revision, FaultedStore.content(session, revision));
      }
      return new Reference(barriers, newest, contents);
    } finally {
      Databases.removeDatabase(database);
    }
  }

  private void failedBarrier(final StorageType storage, final Flavor flavor, final CommitPath path,
      final Reference reference, final int barrier, final Loss loss, final Reopen reopen) {
    final Path database = newDatabase(storage, flavor);
    try {
      final int candidate;
      final Instant timestamp;
      final Path marker;
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, flavor);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        marker = ((InternalResourceSession<?, ?>) session).getCommitFile();
        final NodeTrx wtx = begin(session, path);
        faults.arm(barrier, loss);

        // Clause 2: the commit, or the mutation whose intermediate commit failed, or the first
        // operation that waits for the failed background hardening, reports an unknown outcome.
        final CommitOutcomeUnknownException unknown =
            assertThrows(CommitOutcomeUnknownException.class, () -> work(wtx, path), () -> describe());
        assertTrue(faults.fired(), "the armed barrier was never reached");
        assertInstanceOf(InjectedBarrierFailure.class, rootCause(unknown), "the first failure must be the cause");
        candidate = unknown.getRevision();
        timestamp = unknown.getCommitTimestamp();
        final int published = session.getMostRecentRevisionNumber();
        assertEquals(published + 1, candidate, "the candidate is the revision after the published head");

        // Clause 3: every write through the failed writer is refused with the same report.
        assertRefused(unknown, () -> FaultedStore.insert(wtx, 99));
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
        try (final Database<? extends ResourceSession<?, ?>> other = FaultedStore.open(database, flavor);
            final ResourceSession<?, ?> otherSession = other.beginResourceSession(FaultedStore.RESOURCE)) {
          assertRefused(unknown, otherSession::beginNodeTrx);
          assertEquals(CommitOutcome.UNKNOWN, otherSession.resolveCommitOutcome(candidate, timestamp));
        }
        assertEquals(published, session.getMostRecentRevisionNumber());
      }

      // Clauses 3 and 4: nothing forced the resource again, and the recovery marker is still there.
      assertEquals(0, faults.barriersAfterFailure(), () -> describe());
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
      AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
        if ("before-harden".equals(stage)) {
          pipelined.incrementAndGet();
        }
      };
      faults.arm(1, Loss.KEPT);
      try {
        // One and a half node limits: exactly one intermediate commit, and nothing waits for it.
        for (int value = 0; value < NODE_LIMIT + NODE_LIMIT / 2; value++) {
          FaultedStore.insert(wtx, value);
        }
      } catch (final CommitOutcomeUnknownException early) {
        throw new AssertionError("a mutation waited for the pipelined commit, so the close is not the first", early);
      }

      final CommitOutcomeUnknownException unknown = assertThrows(CommitOutcomeUnknownException.class, wtx::close);
      assertEquals(1, pipelined.get(), "exactly one commit must have been pipelined");
      assertEquals(published + 1, unknown.getRevision());
      assertTrue(wtx.isClosed(), "the close completes before it reports");
      assertDoesNotThrow(wtx::close);
      assertRefused(unknown, session::beginNodeTrx);
      assertEquals(published, session.getMostRecentRevisionNumber());
    } finally {
      AbstractNodeTrxImpl.asyncCommitTestHook = null;
      assertEquals(0, faults.barriersAfterFailure(), () -> describe());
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
          assertThrows(CommitOutcomeUnknownException.class, () -> FaultedStore.insert(wtx, 2));
      assertSame(fatal, refusal.getCause());
      assertEquals(published + 1, refusal.getRevision());
      assertRefused(refusal, wtx::commit);
      assertRefused(refusal, wtx::rollback);
      assertDoesNotThrow(wtx::close);
      assertRefused(refusal, session::beginNodeTrx);
      assertEquals(CommitOutcome.UNKNOWN, session.resolveCommitOutcome(published + 1, refusal.getCommitTimestamp()));
    } finally {
      assertEquals(0, faults.barriersAfterFailure(), () -> describe());
      Databases.removeDatabase(database);
    }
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
        assertEquals(CommitOutcome.COMMITTED, neighbour.resolveCommitOutcome(before + 1,
            neighbour.getHistory(1).getFirst().getRevisionTimestamp()));
      }
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /** The internal coordinator reports the participant's commit as unknown, with the report as cause. */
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
      assertEquals(0, faults.barriersAfterFailure(), () -> describe());
      Databases.removeDatabase(database);
    }
  }

  /**
   * A history entry answers for itself: a committed revision is {@code COMMITTED} only with its own
   * timestamp, and a revision beyond the head was not committed.
   */
  @Test
  void aKnownHistoryResolvesWithoutAFailure() {
    final Path database = newDatabase(StorageType.FILE_CHANNEL, Flavor.JSON);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int newest = session.getMostRecentRevisionNumber();
      final Instant timestamp = session.getHistory(1).getFirst().getRevisionTimestamp();

      assertEquals(CommitOutcome.COMMITTED, session.resolveCommitOutcome(newest, timestamp));
      assertEquals(CommitOutcome.NOT_COMMITTED, session.resolveCommitOutcome(newest, timestamp.plusMillis(1)));
      assertEquals(CommitOutcome.NOT_COMMITTED, session.resolveCommitOutcome(newest + 1, timestamp));
      assertNotEquals(CommitOutcome.UNKNOWN, session.resolveCommitOutcome(0, timestamp));
      assertThrows(IllegalArgumentException.class, () -> session.resolveCommitOutcome(-1, timestamp));
      assertThrows(NullPointerException.class, () -> session.resolveCommitOutcome(newest, null));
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
