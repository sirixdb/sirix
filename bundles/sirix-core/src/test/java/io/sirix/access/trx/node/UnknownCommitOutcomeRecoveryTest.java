/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.api.CommitOutcome;
import io.sirix.api.ChangeBasis;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageChannels;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.spec.Verifies;
import io.sirix.utils.OS;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * What a caller is told about a commit whose durability is unknown, and whether it stays true
 * ({@code spec: TXN-705} clauses 1, 3, 4 and 5).
 */
@Isolated
@Timeout(300)
@Verifies("TXN-705")
final class UnknownCommitOutcomeRecoveryTest {

  private Path workRoot;

  private ForceFaults faults;

  private Path database;

  @BeforeEach
  void setUp() throws IOException {
    workRoot = Files.createTempDirectory("sirix-unknown-outcome-recovery-").toRealPath();
    faults = ForceFaults.install(workRoot);
    database = workRoot.resolve("db");
  }

  @AfterEach
  void tearDown() throws IOException {
    faults.close();
    FaultedStore.deleteRecursive(workRoot);
  }

  /**
   * Clause 5: once the first writer after the reopen was admitted, the resolved outcome is durable.
   * The bytes a failed barrier left in the page cache are not: a power loss takes them back, and what
   * the caller was told must still hold, with every earlier revision intact.
   */
  @TestFactory
  List<DynamicTest> theOutcomeResolvedAfterRecoverySurvivesAPowerLoss() {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final StorageType storage : List.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED)) {
      if (storage == StorageType.MEMORY_MAPPED && OS.isWindows()) {
        // Recovery cannot truncate a mapped file on Windows -- see docs/KNOWN_LIMITATIONS.md.
        continue;
      }
      for (final Flavor flavor : Flavor.values()) {
        final Path reference = workRoot.resolve("reference-" + storage + flavor);
        final int barriers = barriersOfOneCommit(reference, storage, flavor);
        final List<Integer> atClose = faults.closeBarriers();
        assertTrue(barriers > 0, "a commit issues a durability barrier");
        for (int barrier = 1; barrier <= barriers; barrier++) {
          if (atClose.contains(barrier)) {
            // It belongs to no commit (clause 1): the commit before it is acknowledged.
            continue;
          }
          final int failed = barrier;
          cases.add(DynamicTest.dynamicTest(storage + " " + flavor + " barrier " + barrier + " of " + barriers,
              () -> survivesAPowerLoss(workRoot.resolve("db-" + storage + flavor + failed), storage, flavor, failed)));
        }
      }
    }
    return cases;
  }

  private int barriersOfOneCommit(final Path reference, final StorageType storage, final Flavor flavor) {
    FaultedStore.create(reference, flavor, storage);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(reference, flavor);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx wtx = session.beginNodeTrx()) {
      FaultedStore.insert(wtx, 1);
      faults.arm(0, Loss.KEPT);
      wtx.commit();
      return faults.barriers();
    } finally {
      Databases.removeDatabase(reference);
    }
  }

  private void survivesAPowerLoss(final Path store, final StorageType storage, final Flavor flavor, final int barrier)
      throws IOException {
    FaultedStore.create(store, flavor, storage);
    try {
      final int candidate;
      final Instant timestamp;
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, flavor);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
          final NodeTrx wtx = session.beginNodeTrx()) {
        FaultedStore.insert(wtx, 1);
        faults.arm(barrier, Loss.KEPT);
        final CommitOutcomeUnknownException unknown = assertThrows(CommitOutcomeUnknownException.class, wtx::commit);
        candidate = unknown.getRevision();
        timestamp = unknown.getCommitTimestamp();
      }

      faults.arm(0, Loss.KEPT);
      final CommitOutcome told;
      final List<String> contents = new ArrayList<>();
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, flavor);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        assertDoesNotThrow(() -> session.beginNodeTrx().close(), "the admission runs recovery and changes nothing");
        told = session.resolveCommitOutcome(candidate, timestamp);
        for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
          contents.add(FaultedStore.content(session, revision));
        }
      }

      faults.powerLoss();
      Databases.clearGlobalCaches();
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, flavor);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        assertEquals(contents.size(), session.getMostRecentRevisionNumber(),
            () -> "told " + told + "; " + faults.trace());
        assertEquals(told, session.resolveCommitOutcome(candidate, timestamp));
        for (int revision = 1; revision <= contents.size(); revision++) {
          assertEquals(contents.get(revision - 1), FaultedStore.content(session, revision));
        }
      }
    } finally {
      Databases.removeDatabase(store);
    }
  }

  /**
   * Clauses 1, 3 and 5 for a truncation: its barriers are the resource's barriers too. When one fails
   * the caller is told, nothing is forced again, and the reopened store holds either the whole
   * history or the truncated one. Once a writer was admitted, that stays so when the power fails.
   */
  @TestFactory
  List<DynamicTest> aFailedTruncationLeavesOneOfTheTwoHistories() {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final StorageType storage : List.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED)) {
      if (storage == StorageType.MEMORY_MAPPED && OS.isWindows()) {
        continue;
      }
      final int barriers = truncate(workRoot.resolve("reference-" + storage), storage, 0, Loss.KEPT);
      assertTrue(barriers > 0, "a truncation issues a durability barrier");
      for (int barrier = 1; barrier <= barriers; barrier++) {
        for (final Loss loss : Loss.values()) {
          final int failed = barrier;
          cases.add(DynamicTest.dynamicTest(storage + " barrier " + barrier + " of " + barriers + " " + loss,
              () -> truncate(workRoot.resolve("db-" + storage + failed + loss), storage, failed, loss)));
        }
      }
    }
    return cases;
  }

  /** The device may still point at the old, longer history when the first recovery force fails. */
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void aFailedRecoveryOfATruncationKeepsTheHistoryOnTheDevice(final StorageType storage) throws IOException {
    assumeFalse(storage == StorageType.MEMORY_MAPPED && OS.isWindows(), "recovery cannot truncate a mapped file");
    final int lastBarrier = truncate(workRoot.resolve("reference"), storage, 0, Loss.KEPT);
    FaultedStore.create(database, Flavor.JSON, storage);
    final List<String> contents = new ArrayList<>();
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final NodeTrx writer = session.beginNodeTrx();
      for (int value = 0; value < 3; value++) {
        FaultedStore.insert(writer, value);
        writer.commit();
      }
      for (int revision = 1; revision <= 4; revision++) {
        contents.add(FaultedStore.content(session, revision));
      }
      faults.arm(lastBarrier, Loss.KEPT);
      assertThrows(RuntimeException.class, () -> writer.truncateTo(2));
      assertTrue(faults.fired());
      try {
        writer.close();
      } catch (final RuntimeException reported) {
        assertTrue(writer.isClosed(), () -> "the close did not complete: " + reported);
      }
    }
    assertEquals(0, faults.barriersAfterFailure());

    faults.arm(1, Loss.LOST);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      assertEquals(2, session.getMostRecentRevisionNumber());
      assertThrows(SirixIOException.class, session::beginNodeTrx);
      assertTrue(faults.fired());
    }
    assertEquals(0, faults.barriersAfterFailure());
    assertTrue(faults.powerLoss() > 0, "discard the primary beacon held only in the page cache");
    Databases.clearGlobalCaches();
    faults.arm(0, Loss.KEPT);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      assertHistory(contents, session);
      session.beginNodeTrx().close();
      assertHistory(contents, session);
    }
  }

  private int truncate(final Path store, final StorageType storage, final int barrier, final Loss loss) {
    FaultedStore.create(store, Flavor.JSON, storage);
    try {
      final List<String> contents = new ArrayList<>();
      final int barriers;
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        final NodeTrx wtx = session.beginNodeTrx();
        for (int value = 0; value < 3; value++) {
          FaultedStore.insert(wtx, value);
          wtx.commit();
        }
        for (int revision = 1; revision <= 4; revision++) {
          contents.add(FaultedStore.content(session, revision));
        }
        faults.arm(barrier, loss);
        if (barrier == 0) {
          wtx.truncateTo(2);
        } else {
          assertThrows(RuntimeException.class, () -> wtx.truncateTo(2));
          assertTrue(faults.fired());
        }
        barriers = faults.barriers();
        try {
          wtx.close();
        } catch (final RuntimeException reported) {
          assertTrue(wtx.isClosed(), () -> "the close did not complete: " + reported);
        }
      }
      assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());

      faults.arm(0, Loss.KEPT);
      final int newest;
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        newest = session.getMostRecentRevisionNumber();
        assertTrue(newest == 2 || (barrier > 0 && newest == 4), () -> "newest revision " + newest);
        assertHistory(contents.subList(0, newest), session);
        session.beginNodeTrx().close();
        assertHistory(contents.subList(0, newest), session);
      }

      faults.powerLoss();
      Databases.clearGlobalCaches();
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        assertHistory(contents.subList(0, newest), session);
        try (final NodeTrx wtx = session.beginNodeTrx()) {
          FaultedStore.insert(wtx, 9);
          wtx.commit();
        }
        assertHistory(contents.subList(0, newest), session, newest + 1);
      }
      return barriers;
    } catch (final IOException failure) {
      throw new UncheckedIOException(failure);
    } finally {
      Databases.removeDatabase(store);
    }
  }

  private static void assertHistory(final List<String> contents, final ResourceSession<?, ?> session) {
    assertHistory(contents, session, contents.size());
  }

  private static void assertHistory(final List<String> contents, final ResourceSession<?, ?> session,
      final int newest) {
    assertEquals(newest, session.getMostRecentRevisionNumber());
    for (int revision = 1; revision <= contents.size(); revision++) {
      assertEquals(contents.get(revision - 1), FaultedStore.content(session, revision), "revision " + revision);
    }
  }

  /**
   * Clauses 3 and 5: the barriers of recovery itself. When one fails, the writer is not admitted, the
   * failed barrier is not issued again in that instance, and the next instance recovers from the
   * files.
   */
  @TestFactory
  List<DynamicTest> aFailedRecoveryRefusesTheWriterAndTheNextInstanceRecovers() {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final StorageType storage : List.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED)) {
      if (storage == StorageType.MEMORY_MAPPED && OS.isWindows()) {
        continue;
      }
      final int commitBarriers = storage == StorageType.FILE_CHANNEL
          ? 2
          : 4;
      for (int commitBarrier = 1; commitBarrier <= commitBarriers; commitBarrier++) {
        for (int recoveryBarrier = 1; recoveryBarrier <= 2; recoveryBarrier++) {
          for (final Loss loss : Loss.values()) {
            final int first = commitBarrier;
            final int second = recoveryBarrier;
            cases.add(DynamicTest.dynamicTest(
                storage + " commit barrier " + first + ", recovery barrier " + second + " " + loss,
                () -> failedRecovery(workRoot.resolve("db-" + storage + first + second + loss), storage, first, second,
                    loss)));
          }
        }
      }
    }
    return cases;
  }

  private void failedRecovery(final Path store, final StorageType storage, final int commitBarrier,
      final int recoveryBarrier, final Loss loss) throws IOException {
    FaultedStore.create(store, Flavor.JSON, storage);
    try {
      final CommitOutcomeUnknownException unknown;
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
          final NodeTrx wtx = session.beginNodeTrx()) {
        FaultedStore.insert(wtx, 1);
        faults.arm(commitBarrier, Loss.KEPT);
        unknown = assertThrows(CommitOutcomeUnknownException.class, wtx::commit);
      }

      faults.arm(recoveryBarrier, loss);
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        assertThrows(SirixIOException.class, session::beginNodeTrx);
        assertTrue(faults.fired());
        assertThrows(SirixIOException.class, session::beginNodeTrx);
      }
      assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());

      faults.arm(0, Loss.KEPT);
      final CommitOutcome told;
      final List<String> contents = new ArrayList<>();
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        session.beginNodeTrx().close();
        told = session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp());
        for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
          contents.add(FaultedStore.content(session, revision));
        }
        assertEquals("[]", contents.getFirst());
      }
      faults.powerLoss();
      Databases.clearGlobalCaches();
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        assertHistory(contents, session);
        assertEquals(told, session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp()));
      }
    } finally {
      Databases.removeDatabase(store);
    }
  }

  /**
   * Clause 1 replaces the channels of a writer that an interrupt closed; writers whose channels are
   * intact go on sharing them, so a stream of commits opens the files once.
   */
  @Test
  void writersInARowShareTheChannelsOfTheFirst() {
    FaultedStore.create(database, Flavor.JSON, StorageType.FILE_CHANNEL);
    final AtomicInteger opened = new AtomicInteger();
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      StorageChannels.decorateWriterChannels((file, channel, writeThrough) -> {
        opened.incrementAndGet();
        return channel;
      });
      commitOnce(session, 1);
      final int first = opened.get();
      assertTrue(first > 0, "the first writer opens the files");
      for (int commit = 2; commit <= 4; commit++) {
        commitOnce(session, commit);
      }
      assertEquals(first, opened.get(), "the later writers open nothing");
    }
  }

  private static void commitOnce(final ResourceSession<?, ?> session, final int value) {
    try (final NodeTrx wtx = session.beginNodeTrx()) {
      FaultedStore.insert(wtx, value);
      wtx.commit();
    }
  }

  /**
   * Clause 5: the beacons that an earlier instance left behind are written again once, and so are the
   * revision records where a commit does not force them itself. The marker stays until the next
   * commit, so each writer admission recovers; only the first one pays the forces.
   */
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void theBeaconsAreWrittenAgainOncePerOpenDatabase(final StorageType storage) {
    assumeFalse(storage == StorageType.MEMORY_MAPPED && OS.isWindows(), "recovery cannot truncate a mapped file");
    FaultedStore.create(database, Flavor.JSON, storage);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx wtx = session.beginNodeTrx()) {
      FaultedStore.insert(wtx, 1);
      faults.arm(1, Loss.KEPT);
      assertThrows(CommitOutcomeUnknownException.class, wtx::commit);
    }
    faults.arm(0, Loss.KEPT);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int records = storage == StorageType.FILE_CHANNEL
          ? 1
          : 0;
      assertEquals(records + 2, barriersBeforeAdmission(session),
          () -> "one force for the records and one for each beacon: " + faults.trace());
      assertEquals(0, barriersBeforeAdmission(session), () -> "nothing is left to settle: " + faults.trace());
    }
  }

  /**
   * Clause 5: both beacons are written again, so either of them alone carries the accepted frontier
   * after a power loss. One copy exists for the case that the other one is damaged.
   */
  @ParameterizedTest
  @ValueSource(longs = {IOStorage.PRIMARY_BEACON_OFFSET, IOStorage.SECONDARY_BEACON_OFFSET})
  void eitherBeaconAloneCarriesTheAcceptedFrontierAfterAPowerLoss(final long damagedSlot) throws IOException {
    FaultedStore.create(database, Flavor.JSON, StorageType.FILE_CHANNEL);
    final CommitOutcomeUnknownException unknown;
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx wtx = session.beginNodeTrx()) {
      FaultedStore.insert(wtx, 1);
      // The second barrier is the one that hardens the beacons.
      faults.arm(2, Loss.KEPT);
      unknown = assertThrows(CommitOutcomeUnknownException.class, wtx::commit);
    }
    faults.arm(0, Loss.KEPT);
    final Path data;
    final String content;
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      session.beginNodeTrx().close();
      assertEquals(CommitOutcome.COMMITTED,
          session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp()));
      content = FaultedStore.content(session, unknown.getRevision());
      data = session.getResourceConfig().resourcePath.resolve("data").resolve("sirix.data");
    }

    faults.powerLoss();
    try (final FileChannel file = FileChannel.open(data, StandardOpenOption.WRITE)) {
      file.write(ByteBuffer.allocate(IOStorage.BEACON_SLOT_BYTES), damagedSlot);
    }
    Databases.clearGlobalCaches();

    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      assertEquals(unknown.getRevision(), session.getMostRecentRevisionNumber());
      assertEquals(content, FaultedStore.content(session, unknown.getRevision()));
    }
  }

  private int barriersBeforeAdmission(final ResourceSession<?, ?> session) {
    final int before = faults.barriers();
    try (final NodeTrx admitted = session.beginNodeTrx()) {
      assertFalse(admitted.isClosed());
      return faults.barriers() - before;
    }
  }

  /** Clause 2: nobody can say whether the changes of such a commit are in the store. */
  @Test
  void theQuestionForTheBasisOfAChangeReportsTheUnknownOutcome() {
    FaultedStore.create(database, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx wtx = session.beginNodeTrx()) {
      FaultedStore.insert(wtx, 1);
      assertSame(ChangeBasis.CONTINUES, wtx.basisFor(wtx.getRevisionNumber(), true));
      faults.arm(1, Loss.LOST);
      final CommitOutcomeUnknownException unknown = assertThrows(CommitOutcomeUnknownException.class, wtx::commit);

      final CommitOutcomeUnknownException asked =
          assertThrows(CommitOutcomeUnknownException.class, () -> wtx.basisFor(1, true));

      assertEquals(unknown.getRevision(), asked.getRevision());
      assertSame(unknown.getCause(), asked.getCause());
      assertFalse(asked.isRefusal(), "it is the commit of this transaction");
    }
  }

  /**
   * Clause 2: a normal return from the wait says that the pipelined commit is durable, so there is
   * none while the outcome is unknown -- not after the first report and not after a refused mutation.
   * The close, which was preceded by a report, does not repeat it (clause 4).
   */
  @Test
  void waitingForAPipelinedCommitNeverReturnsWhileItsOutcomeIsUnknown() {
    FaultedStore.create(database, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int published = session.getMostRecentRevisionNumber();
      final NodeTrx wtx = session.beginNodeTrx(8, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT);
      faults.arm(1, Loss.KEPT);
      final CommitOutcomeUnknownException first = assertThrows(CommitOutcomeUnknownException.class, () -> {
        for (int value = 0; value < 64; value++) {
          FaultedStore.insert(wtx, value);
        }
      });
      assertEquals(published + 1, first.getRevision());

      for (int wait = 0; wait < 2; wait++) {
        final CommitOutcomeUnknownException again =
            assertThrows(CommitOutcomeUnknownException.class, wtx::awaitPendingAsyncCommit);
        assertEquals(first.getRevision(), again.getRevision());
        assertFalse(again.isRefusal(), "it is the transaction's own commit");
      }
      assertEquals(published, session.getMostRecentRevisionNumber());
      assertDoesNotThrow(wtx::close);
    }
  }

  /**
   * Clause 4: a commit that a timer started has no caller to report to. The first operation after it
   * is the one that learns the outcome, a close included: it completes, and then it reports, once.
   */
  @Test
  void theCloseReportsATimedCommitThatNobodyWaitedFor() throws InterruptedException {
    FaultedStore.create(database, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int published = session.getMostRecentRevisionNumber();
      faults.arm(1, Loss.LOST);
      final NodeTrx wtx = session.beginNodeTrx(20, TimeUnit.MILLISECONDS, AfterCommitState.KEEP_OPEN);
      FaultedStore.insert(wtx, 1);
      awaitFence(session, published + 1);

      final CommitOutcomeUnknownException unknown = assertThrows(CommitOutcomeUnknownException.class, wtx::close);

      assertEquals(published + 1, unknown.getRevision());
      assertFalse(unknown.isRefusal(), "it is the transaction's own commit");
      assertTrue(wtx.isClosed(), "the close completes before it reports");
      assertDoesNotThrow(wtx::close);
      assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /**
   * The same with a mutation in between: the mutation learns it, and the close has nothing left to
   * say.
   */
  @Test
  void aMutationReportsATimedCommitAndTheCloseDoesNotRepeatIt() throws InterruptedException {
    FaultedStore.create(database, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int published = session.getMostRecentRevisionNumber();
      faults.arm(1, Loss.LOST);
      final NodeTrx wtx = session.beginNodeTrx(20, TimeUnit.MILLISECONDS, AfterCommitState.KEEP_OPEN);
      FaultedStore.insert(wtx, 1);
      awaitFence(session, published + 1);

      final CommitOutcomeUnknownException unknown =
          assertThrows(CommitOutcomeUnknownException.class, () -> FaultedStore.mutateInPlace(wtx));
      assertFalse(unknown.isRefusal(), "it is the transaction's own commit");
      assertDoesNotThrow(wtx::close);
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /**
   * Clauses 2 and 3: the exception tells the transaction whose commit is in doubt from everybody
   * else. The one has to resolve its commit, the others wrote nothing and may repeat after the
   * reopen. Both learn which resource it is about.
   */
  @TestFactory
  List<DynamicTest> theOwnerGetsAReportAndEveryoneElseARefusal() {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final Flavor flavor : Flavor.values()) {
      cases.add(
          DynamicTest.dynamicTest(flavor.toString(), () -> ownerAndOthers(workRoot.resolve("db-" + flavor), flavor)));
    }
    return cases;
  }

  private void ownerAndOthers(final Path store, final Flavor flavor) {
    FaultedStore.create(store, flavor, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, flavor);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final NodeTrx wtx = session.beginNodeTrx();
      FaultedStore.insert(wtx, 1);
      faults.arm(1, Loss.LOST);
      final List<Executable> own =
          List.of(wtx::commit, wtx::commit, wtx::rollback, () -> FaultedStore.mutateInPlace(wtx));
      for (final Executable operation : own) {
        assertAbout(store, false, assertThrows(CommitOutcomeUnknownException.class, operation));
      }
      final List<Executable> others = List.of(session::beginNodeTrx, session::beginStorageEngineWriter);
      wtx.close();
      for (final Executable operation : others) {
        assertAbout(store, true, assertThrows(CommitOutcomeUnknownException.class, operation));
      }
    } finally {
      Databases.removeDatabase(store);
    }
  }

  private static void assertAbout(final Path store, final boolean refusal, final CommitOutcomeUnknownException thrown) {
    assertEquals(store.getFileName().toString(), thrown.getDatabaseName());
    assertEquals(FaultedStore.RESOURCE, thrown.getResourceName());
    assertEquals(refusal, thrown.isRefusal(), thrown::getMessage);
  }

  // A commit on a timer has no caller to wait for; the deadline is only for a test that fails.
  @SuppressWarnings("java:S2925")
  private static void awaitFence(final ResourceSession<?, ?> session, final int candidate) throws InterruptedException {
    final long started = System.nanoTime();
    while (session.resolveCommitOutcome(candidate, Instant.EPOCH) != CommitOutcome.UNKNOWN) {
      assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(10),
          "the scheduled commit never reached its failing durability barrier");
      Thread.sleep(5L);
    }
  }

  /**
   * Clause 3: the candidate is not published, so asking which revision was current at its commit
   * timestamp answers the published head, and a reader opened at that instant reads it.
   */
  @Test
  void theCandidatesOwnTimestampLeadsToThePublishedHead() {
    FaultedStore.create(database, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx wtx = session.beginNodeTrx()) {
      final int published = session.getMostRecentRevisionNumber();
      FaultedStore.insert(wtx, 1);
      faults.arm(2, Loss.KEPT);
      final CommitOutcomeUnknownException unknown = assertThrows(CommitOutcomeUnknownException.class, wtx::commit);

      assertEquals(published, session.getRevisionNumber(unknown.getCommitTimestamp()));
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(unknown.getCommitTimestamp())) {
        assertEquals(published, reader.getRevisionNumber());
      }
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /**
   * Clause 1: an interrupt closes the channel a writer writes through, before hardening started. That
   * is a known failure. No barrier of the resource failed, so the next writer of the same database
   * instance commits.
   */
  @Test
  void aWriterInterruptedBeforeHardeningFencesNothing() {
    FaultedStore.create(database, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int published = session.getMostRecentRevisionNumber();
      final NodeTrx interrupted = session.beginNodeTrx();
      FaultedStore.insert(interrupted, 1);
      Thread.currentThread().interrupt();
      final RuntimeException failure;
      try {
        failure = assertThrows(RuntimeException.class, interrupted::commit);
      } finally {
        Thread.interrupted();
      }
      assertNotNull(failure);
      assertNull(CommitOutcomeUnknownException.findIn(failure), () -> "a known failure: " + failure);
      try {
        interrupted.rollback();
      } catch (final RuntimeException channelIsClosed) {
        assertNull(CommitOutcomeUnknownException.findIn(channelIsClosed));
      }
      try {
        interrupted.close();
      } catch (final RuntimeException channelIsClosed) {
        assertTrue(interrupted.isClosed());
        assertNull(CommitOutcomeUnknownException.findIn(channelIsClosed));
      }

      try (final NodeTrx wtx = session.beginNodeTrx()) {
        FaultedStore.insert(wtx, 2);
        wtx.commit();
      }
      assertEquals(published + 1, session.getMostRecentRevisionNumber());
      assertEquals("[2]", FaultedStore.content(session, published + 1));
    } finally {
      Databases.removeDatabase(database);
    }
  }
}
