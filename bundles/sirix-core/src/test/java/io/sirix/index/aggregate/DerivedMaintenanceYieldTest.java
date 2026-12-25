package io.sirix.index.aggregate;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.CommitStageTestSupport;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultInjectingStorage;
import io.sirix.io.fault.FaultInjectingWriter;
import io.sirix.io.fault.FaultInjectingWriter.SimulatedCrashException;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-617: the derived maintainer keeps its syncs out of the commits it finds in progress. The test
 * runs real commits on real files and holds their syncs, so the order of events decides and no
 * clock does; the time limits only end a test that would hang.
 */
@Isolated
@Verifies("TXN-617")
final class DerivedMaintenanceYieldTest {
  private static final Duration LIMIT = Duration.ofSeconds(15);
  private static final String DATABASE = "yield";
  /** Resources that declare a temporal aggregate and so have a derived resource. */
  private static final String RECORDS = "records";
  private static final String LEDGER = "ledger";
  /** Resources without one. */
  private static final String OTHER = "other";
  private static final String ANOTHER = "another";

  @TempDir
  Path directory;

  private final Syncs syncs = new Syncs();
  private final ExecutorService threads = Executors.newCachedThreadPool();
  private Database<JsonResourceSession> database;
  private JsonResourceSession records;
  private JsonNodeTrx recordsWriter;
  private DerivedIndexMaintainer.Resource maintained;
  private final AtomicLong number = new AtomicLong(100);

  @BeforeEach
  void setUp() {
    final Path path = directory.resolve(DATABASE);
    FaultInjectingStorage.install(directory);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    for (final String name : List.of(OTHER, ANOTHER)) {
      database.createResource(resource(name).build());
      try (JsonResourceSession session = database.beginResourceSession(name);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        writer.commit();
      }
    }
    records = declareDerived(RECORDS);
    maintained = DerivedIndexMaintainerHistoryTest.state(records);
    recordsWriter = records.beginNodeTrx();
    syncs.observe();
  }

  @AfterEach
  void tearDown() throws InterruptedException {
    CommitStageTestSupport.onPipelinedStage(null);
    syncs.releaseAll();
    threads.shutdown();
    try {
      assertTrue(threads.awaitTermination(LIMIT.toSeconds(), TimeUnit.SECONDS), "a commit of the test still runs");
      if (!recordsWriter.isClosed()) {
        recordsWriter.rollback();
        recordsWriter.close();
      }
      database.close();
    } finally {
      FaultInjectingStorage.uninstall();
    }
  }

  // ---- clause 2: the maintainer waits for the commits it finds ----

  @ParameterizedTest
  @EnumSource(CommitKind.class)
  void maintenanceSyncsOnlyAfterTheCommitItFoundHasEnded(final CommitKind kind) throws Exception {
    final int revision = pendingRevisions(1);
    final Hold hold = syncs.hold(OTHER);
    final Future<?> commit = start(() -> commit(OTHER, kind));
    hold.awaitReached();

    maintained.resume();
    assertMaintenanceWaits();
    hold.release();
    awaitMaintained(maintained, revision);

    assertTrue(syncs.firstEnd(OTHER) < syncs.firstStart(derived(RECORDS)),
        "the derived commit must follow the commit it found: " + syncs.events());
    finish(commit);
  }

  @Test
  void aCommitOfTheSourceItselfIsWaitedForAsWell() throws Exception {
    final int revision = pendingRevisions(1);
    final Hold hold = syncs.hold(RECORDS);
    final Future<?> commit = start(this::commitRecords);
    hold.awaitReached();

    maintained.resume();
    assertMaintenanceWaits();
    hold.release();
    finish(commit);
    awaitMaintained(maintained, revision + 1);

    assertTrue(syncs.firstEnd(RECORDS) < syncs.firstStart(derived(RECORDS)), () -> syncs.events().toString());
  }

  @Test
  void anAggregateFoldWaits() throws Exception {
    maintained.pause();
    final Hold hold = syncs.hold(OTHER);
    final Future<?> commit = start(() -> commit(OTHER, CommitKind.EXPLICIT));
    hold.awaitReached();
    // A key is folded once enough updates have piled up on it. Publications by hand leave the fold,
    // and nothing else, to the worker.
    boolean due = false;
    for (int update = 0; update < 200 && !due; update++) {
      commitRecords();
      assertTrue(maintained.maintainNextBatch(1));
      syncs.forget();
      maintained.resume();
      await("the worker", () -> maintenanceWaits() || syncs.starts(derived(RECORDS)) > 0 || isIdle(worker()));
      due = maintenanceWaits() || syncs.starts(derived(RECORDS)) > 0;
      if (!due) {
        maintained.pause();
      }
    }
    assertTrue(due, "no fold became due");
    assertEquals(0, syncs.starts(derived(RECORDS)), () -> "the fold may not have synced: " + syncs.events());

    hold.release();
    await("the fold", () -> syncs.starts(derived(RECORDS)) == 1);
    assertTrue(syncs.firstEnd(OTHER) < syncs.firstStart(derived(RECORDS)), () -> syncs.events().toString());
    finish(commit);
  }

  @Test
  void aRewindWaits() throws Exception {
    final int revision = pendingRevisions(1);
    maintained.resume();
    awaitMaintained(maintained, revision);
    settle();
    maintained.pause();
    recordsWriter.truncateTo(revision - 1);
    syncs.forget();
    final Hold hold = syncs.hold(OTHER);
    final Future<?> commit = start(() -> commit(OTHER, CommitKind.EXPLICIT));
    hold.awaitReached();

    maintained.resume();
    assertMaintenanceWaits();
    hold.release();
    await("the rewind", () -> syncs.starts(derived(RECORDS)) > 0);
    assertTrue(syncs.firstEnd(OTHER) < syncs.firstStart(derived(RECORDS)), () -> syncs.events().toString());
    finish(commit);
  }

  // ---- clause 3: it waits for no later commit ----

  @Test
  void aCommitThatFollowsDoesNotExtendTheWait() throws Exception {
    final int revision = pendingRevisions(1);
    final Hold first = syncs.hold(OTHER);
    final Future<?> firstCommit = start(() -> commit(OTHER, CommitKind.EXPLICIT));
    first.awaitReached();
    maintained.resume();
    assertMaintenanceWaits();

    final Hold second = syncs.hold(ANOTHER);
    final Future<?> secondCommit = start(() -> commit(ANOTHER, CommitKind.EXPLICIT));
    second.awaitReached();
    first.release();
    awaitMaintained(maintained, revision);

    assertEquals(0, syncs.ends(ANOTHER), "the second commit is still in its sync");
    assertTrue(syncs.firstEnd(OTHER) < syncs.firstStart(derived(RECORDS)), () -> syncs.events().toString());

    // The next durable step finds the second commit in progress and waits for that one.
    final int next = commitRecords();
    await("the maintainer waits again", () -> maintenanceWaits() || syncs.starts(derived(RECORDS)) > 1);
    assertEquals(1, syncs.starts(derived(RECORDS)), () -> syncs.events().toString());
    second.release();
    awaitMaintained(maintained, next);
    assertTrue(syncs.firstEnd(ANOTHER) < syncs.lastStart(derived(RECORDS)), () -> syncs.events().toString());
    finish(firstCommit);
    finish(secondCommit);
  }

  // ---- clause 4: a full batch does not wait ----

  @Test
  void aFullBatchIsPublishedDuringACommit() throws Exception {
    final int revision = pendingRevisions(8);
    final Hold hold = syncs.hold(OTHER);
    final Future<?> commit = start(() -> commit(OTHER, CommitKind.EXPLICIT));
    hold.awaitReached();

    maintained.resume();
    awaitMaintained(maintained, revision);

    assertEquals(0, syncs.ends(OTHER), "the other commit is still in its sync");
    hold.release();
    finish(commit);
  }

  @Test
  void aWaitEndsWhenAFullBatchIsPending() throws Exception {
    final int revision = pendingRevisions(7);
    final Hold hold = syncs.hold(OTHER);
    final Future<?> commit = start(() -> commit(OTHER, CommitKind.EXPLICIT));
    hold.awaitReached();
    maintained.resume();
    assertMaintenanceWaits();

    commitRecords();
    awaitMaintained(maintained, revision);

    assertEquals(0, syncs.ends(OTHER), "the other commit is still in its sync");
    hold.release();
    finish(commit);
  }

  @Test
  void aFullBatchOfAnotherDerivedResourceEndsTheWait() throws Exception {
    try (JsonResourceSession ledger = declareDerived(LEDGER); JsonNodeTrx writer = ledger.beginNodeTrx()) {
      final DerivedIndexMaintainer.Resource maintainedLedger = DerivedIndexMaintainerHistoryTest.state(ledger);
      final int revision = pendingRevisions(1);
      final Hold hold = syncs.hold(OTHER);
      final Future<?> commit = start(() -> commit(OTHER, CommitKind.EXPLICIT));
      hold.awaitReached();
      maintained.resume();
      assertMaintenanceWaits();

      final int base = ledger.getMostRecentRevisionNumber();
      for (int count = 0; count < 8; count++) {
        commitNumber(writer);
      }
      awaitMaintained(maintainedLedger, base + 8);
      awaitMaintained(maintained, revision);

      assertEquals(0, syncs.ends(OTHER), "the other commit is still in its sync");
      hold.release();
      finish(commit);
    }
  }

  @Test
  void aResourceWhoseMaintenanceFailedDoesNotEndWaits() throws Exception {
    try (JsonResourceSession ledger = declareDerived(LEDGER); JsonNodeTrx writer = ledger.beginNodeTrx()) {
      final DerivedIndexMaintainer.Resource maintainedLedger = DerivedIndexMaintainerHistoryTest.state(ledger);
      syncs.insteadOfNext(derived(LEDGER), () -> {
        throw new SimulatedCrashException("sync of the derived resource");
      });
      commitNumber(writer);
      await("the failure", () -> maintainedLedger.poisonedRevision() >= 0);
      for (int count = 0; count < 8; count++) {
        commitNumber(writer);
      }
      assertTrue(maintainedLedger.lag() >= 8);

      final int revision = pendingRevisions(1);
      final Hold hold = syncs.hold(OTHER);
      final Future<?> commit = start(() -> commit(OTHER, CommitKind.EXPLICIT));
      hold.awaitReached();
      maintained.resume();
      assertMaintenanceWaits();
      hold.release();
      awaitMaintained(maintained, revision);
      finish(commit);
    }
  }

  // ---- clause 5: nobody who needs the maintainer waits longer for it ----

  private enum Caller {
    AWAITS_THE_REVISION, AWAITS_A_REVISION_OF_ANOTHER_RESOURCE, COPIES_THE_FILES, TRUNCATES, PAUSES, REMOVES_THE_RESOURCE,
  }

  @ParameterizedTest
  @EnumSource(Caller.class)
  void aCallerThatNeedsTheMaintainerEndsTheWait(final Caller caller) throws Exception {
    try (JsonResourceSession ledger = declareDerived(LEDGER); JsonNodeTrx writer = ledger.beginNodeTrx()) {
      final DerivedIndexMaintainer.Resource maintainedLedger = DerivedIndexMaintainerHistoryTest.state(ledger);
      final int revision = pendingRevisions(1);
      final Hold hold = syncs.hold(OTHER);
      final Future<?> commit = start(() -> commit(OTHER, CommitKind.EXPLICIT));
      hold.awaitReached();
      maintained.resume();
      assertMaintenanceWaits();

      finish(start(() -> {
        switch (caller) {
          case AWAITS_THE_REVISION -> assertTrue(maintained.awaitRevision(revision, LIMIT));
          case AWAITS_A_REVISION_OF_ANOTHER_RESOURCE -> {
            commitNumber(writer);
            assertTrue(maintainedLedger.awaitRevision(ledger.getMostRecentRevisionNumber(), LIMIT));
          }
          case COPIES_THE_FILES -> {
            assertTrue(maintained.tryLockHistory(LIMIT));
            maintained.unlockHistory();
          }
          case TRUNCATES -> recordsWriter.truncateTo(revision - 1);
          case PAUSES -> maintained.pause();
          case REMOVES_THE_RESOURCE -> {
            recordsWriter.close();
            records.close();
            database.removeResource(RECORDS);
          }
        }
        return null;
      }));

      assertEquals(0, syncs.ends(OTHER), "the other commit is still in its sync");
      hold.release();
      finish(commit);
      maintained.resume();

      // The caller is served, so the maintainer gives way again.
      DerivedIndexTestSupport.await(ledger);
      maintained.pause();
      commitNumber(writer);
      syncs.forget();
      final Hold next = syncs.hold(ANOTHER);
      final Future<?> nextCommit = start(() -> commit(ANOTHER, CommitKind.EXPLICIT));
      next.awaitReached();
      maintained.resume();
      await("the maintainer waits again", () -> maintenanceWaits() || syncs.starts(derived(LEDGER)) > 0);
      assertEquals(0, syncs.starts(derived(LEDGER)), () -> syncs.events().toString());
      next.release();
      finish(nextCommit);
    }
  }

  /**
   * A database closes its maintainer once its sessions have closed; the maintainer relies on no such
   * order.
   */
  @Test
  void closingTheMaintainerEndsTheWait() throws Exception {
    final int revision = pendingRevisions(1);
    final Hold hold = syncs.hold(OTHER);
    final Future<?> commit = start(() -> commit(OTHER, CommitKind.EXPLICIT));
    hold.awaitReached();
    maintained.resume();
    assertMaintenanceWaits();

    final Field owner = DerivedIndexMaintainer.Resource.class.getDeclaredField("this$0");
    owner.setAccessible(true);
    ((DerivedIndexMaintainer) owner.get(maintained)).close();

    assertEquals(revision, maintained.maintainedRevision(), "the publication under way completes");
    assertEquals(0, syncs.ends(OTHER), "the other commit is still in its sync");
    hold.release();
    finish(commit);
  }

  // ---- clause 1: a commit announces itself, never waits, and withdraws on every path ----

  @Test
  void aCommitDoesNotWaitForMaintenance() throws Exception {
    pendingRevisions(1);
    final Hold publication = syncs.hold(derived(RECORDS));
    maintained.resume();
    publication.awaitReached();

    for (final CommitKind kind : CommitKind.values()) {
      finish(start(() -> commit(OTHER, kind)));
    }
    finish(start(this::commitRecords));

    assertEquals(0, syncs.ends(derived(RECORDS)), "the derived commit is still in its sync");
    publication.release();
  }

  @ParameterizedTest
  @EnumSource(CommitKind.class)
  void aCommitIsAnnouncedBeforeItsIndexMaintenance(final CommitKind kind) throws Exception {
    final int revision = pendingRevisions(1);
    final Hold hold = syncs.newHold();
    final Future<?> commit = start(() -> commit(OTHER, kind, hold::block, null));
    hold.awaitReached();

    maintained.resume();
    assertMaintenanceWaits();
    assertEquals(0, syncs.starts(OTHER), "the commit has not reached its sync");
    hold.release();
    awaitMaintained(maintained, revision);
    finish(commit);
  }

  @ParameterizedTest
  @EnumSource(CommitKind.class)
  void aPreCommitHookDoesNotHoldMaintenanceBack(final CommitKind kind) throws Exception {
    final int revision = pendingRevisions(1);
    final Hold hold = syncs.newHold();
    final Future<?> commit = start(() -> commit(OTHER, kind, null, hold::block));
    hold.awaitReached();

    maintained.resume();
    awaitMaintained(maintained, revision);

    assertEquals(0, syncs.starts(OTHER), "the commit is still in its hook");
    hold.release();
    finish(commit);
  }

  private enum Failure {
    PRE_COMMIT_HOOK, INDEX_MAINTENANCE, PAGE_WRITE, SUBMISSION, SYNC,
  }

  @ParameterizedTest
  @EnumSource(Failure.class)
  void aFailedCommitHoldsNothingBack(final Failure failure) throws Exception {
    for (final CommitKind kind : CommitKind.values()) {
      if (failure == Failure.SUBMISSION && kind != CommitKind.PIPELINED) {
        continue;
      }
      final AtomicBoolean crashed = new AtomicBoolean();
      final Runnable crash = () -> {
        crashed.set(true);
        throw new SimulatedCrashException(failure.name());
      };
      if (failure == Failure.SUBMISSION) {
        CommitStageTestSupport.onPipelinedStage(stage -> {
          if ("before-submission".equals(stage)) {
            crash.run();
          }
        });
      } else if (failure == Failure.SYNC) {
        syncs.insteadOfNext(OTHER, crash);
      }
      final Future<?> failing = start(() -> commit(OTHER, kind, failure == Failure.INDEX_MAINTENANCE
          ? crash
          : null,
          failure == Failure.PRE_COMMIT_HOOK
              ? crash
              : null,
          failure == Failure.PAGE_WRITE));
      final ExecutionException thrown = assertThrows(ExecutionException.class,
          () -> failing.get(LIMIT.toSeconds(), TimeUnit.SECONDS), failure + " must fail the commit " + kind);
      // A failure on the hardening thread may surface as the refusal of the next change.
      assertTrue(crashed.get() || isCausedByCrash(thrown), () -> "unexpected failure " + thrown.getCause());
      CommitStageTestSupport.onPipelinedStage(null);

      final int published = commitRecords();
      awaitMaintained(maintained, published);
      settle();

      // Withdrawn exactly once: the maintainer still sees the next commit.
      final int revision = pendingRevisions(1);
      final Hold hold = syncs.hold(ANOTHER);
      final Future<?> commit = start(() -> commit(ANOTHER, CommitKind.EXPLICIT));
      hold.awaitReached();
      maintained.resume();
      assertMaintenanceWaits();
      hold.release();
      awaitMaintained(maintained, revision);
      finish(commit);
      settle();
    }
  }

  // ---- commits ----

  private enum CommitKind {
    /** The caller commits. */
    EXPLICIT,
    /** The transaction commits by itself once it has seen enough changes. */
    AUTOMATIC,
    /** As {@link #AUTOMATIC}, with the sync on another thread. */
    PIPELINED,
  }

  private Void commit(final String resource, final CommitKind kind) {
    return commit(resource, kind, null, null);
  }

  private Void commit(final String resource, final CommitKind kind, final @Nullable Runnable inMaintenance,
      final @Nullable Runnable inPreCommitHook) {
    return commit(resource, kind, inMaintenance, inPreCommitHook, false);
  }

  /** Commits changes of a resource without a derived one. The two actions run in its first commit. */
  private Void commit(final String resource, final CommitKind kind, final @Nullable Runnable inMaintenance,
      final @Nullable Runnable inPreCommitHook, final boolean failPageWrite) {
    try (JsonResourceSession session = database.beginResourceSession(resource); JsonNodeTrx writer = switch (kind) {
      case EXPLICIT -> session.beginNodeTrx();
      case AUTOMATIC -> session.beginNodeTrx(8);
      case PIPELINED -> session.beginNodeTrx(8, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT);
    }) {
      try {
        if (inMaintenance != null) {
          CommitStageTestSupport.onIndexMaintenance(session.getWtxIndexController(writer.getRevisionNumber()),
              inMaintenance);
        }
        if (inPreCommitHook != null) {
          final boolean[] ran = new boolean[1];
          writer.addPreCommitHook(transaction -> {
            if (!ran[0]) {
              ran[0] = true;
              inPreCommitHook.run();
            }
          });
        }
        if (failPageWrite) {
          FaultInjectingStorage.lastWriter().injectAt(FaultInjectingWriter.Point.BEFORE_WRITE, 1);
        }
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        final long array = writer.getNodeKey();
        for (int count = 0; count < 12; count++) {
          writer.moveTo(array);
          writer.insertNumberValueAsFirstChild(number.getAndIncrement());
        }
        writer.commit();
      } catch (final RuntimeException failure) {
        abandon(writer, failure);
        throw failure;
      }
    }
    return null;
  }

  private static void abandon(final JsonNodeTrx writer, final RuntimeException failure) {
    try {
      writer.rollback();
    } catch (final RuntimeException cleanup) {
      failure.addSuppressed(cleanup);
    }
  }

  private int commitRecords() {
    commitNumber(recordsWriter);
    return records.getMostRecentRevisionNumber();
  }

  private void commitNumber(final JsonNodeTrx writer) {
    DerivedIndexMaintainerHistoryTest.setNumber(writer, number.getAndIncrement());
    writer.commit();
  }

  /**
   * Commits revisions the maintainer has not seen; it stays paused.
   *
   * @return the last one
   */
  private int pendingRevisions(final int count) {
    maintained.pause();
    for (int revision = 0; revision < count; revision++) {
      commitRecords();
    }
    syncs.forget();
    return records.getMostRecentRevisionNumber();
  }

  /** Lets the maintainer finish what it has to do, folds included. */
  private void settle() {
    DerivedIndexTestSupport.await(records);
    syncs.forget();
  }

  private JsonResourceSession declareDerived(final String name) {
    database.createResource(resource(name).validTimePaths("lo", "hi").build());
    final JsonResourceSession session = database.beginResourceSession(name);
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      DerivedIndexMaintainerHistoryTest.declareSimple(session, writer);
      writer.commit();
    }
    DerivedIndexTestSupport.await(session);
    syncs.forget();
    return session;
  }

  private static ResourceConfiguration.Builder resource(final String name) {
    return ResourceConfiguration.newBuilder(name).storageType(StorageType.FILE_CHANNEL).storeDiffs(false);
  }

  private static String derived(final String resource) {
    return resource + DerivedIndexMaintainer.SUFFIX;
  }

  // ---- order of events ----

  private <T> Future<T> start(final Callable<T> action) {
    return threads.submit(action);
  }

  private static void finish(final Future<?> action) throws Exception {
    action.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
  }

  private static boolean isCausedByCrash(final Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof SimulatedCrashException) {
        return true;
      }
    }
    return false;
  }

  /** The maintainer has work for {@link #RECORDS} and waits instead of syncing. */
  private void assertMaintenanceWaits() {
    await("the maintainer waits or syncs", () -> maintenanceWaits() || syncs.starts(derived(RECORDS)) > 0);
    assertEquals(0, syncs.starts(derived(RECORDS)), () -> "no derived sync may have started: " + syncs.events());
  }

  /** The worker is parked before a durable step, which its idle wait and its lock waits are not. */
  private boolean maintenanceWaits() {
    final Thread worker = worker();
    if (worker.getState() != Thread.State.WAITING) {
      return false;
    }
    for (final StackTraceElement frame : worker.getStackTrace()) {
      if (frame.getMethodName().equals("yieldToCommitsInProgress")) {
        return true;
      }
    }
    return false;
  }

  private static boolean isIdle(final Thread worker) {
    return worker.getState() == Thread.State.TIMED_WAITING;
  }

  private static Thread worker() {
    for (final Thread thread : Thread.getAllStackTraces().keySet()) {
      if (thread.getName().equals("sirix-derived-" + DATABASE)) {
        return thread;
      }
    }
    throw new AssertionError("The database has no derived maintainer");
  }

  private static void awaitMaintained(final DerivedIndexMaintainer.Resource resource, final int revision) {
    await("revision " + revision, () -> {
      assertNull(resource.failure());
      return resource.maintainedRevision() >= revision;
    });
  }

  private static void await(final String what, final BooleanSupplier condition) {
    final long deadline = System.nanoTime() + LIMIT.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() >= deadline) {
        throw new AssertionError("Timed out waiting for " + what);
      }
      LockSupport.parkNanos(Duration.ofMillis(1).toNanos());
    }
  }

  /** Stops whoever reaches it until the test lets it go. */
  private static final class Hold {
    private final CountDownLatch reached = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);

    void block() {
      reached.countDown();
      try {
        released.await();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("Interrupted while held", e);
      }
    }

    void awaitReached() throws InterruptedException {
      assertTrue(reached.await(LIMIT.toSeconds(), TimeUnit.SECONDS), "nothing reached the held point");
    }

    void release() {
      released.countDown();
    }
  }

  private record Event(String resource, boolean end) {
  }

  /** Records every sync of the database, and holds or fails the next one of a resource. */
  private static final class Syncs {
    private final List<Event> events = new ArrayList<>();
    private final Map<String, Runnable> next = new ConcurrentHashMap<>();
    private final List<Hold> holds = new ArrayList<>();

    void observe() {
      FaultInjectingStorage.observeSyncs((resource, sync) -> {
        final String name = resource.getFileName().toString();
        record(new Event(name, false));
        final Runnable action = next.remove(name);
        if (action != null) {
          action.run();
        }
        sync.run();
        record(new Event(name, true));
      });
    }

    Hold hold(final String resource) {
      final Hold hold = newHold();
      next.put(resource, hold::block);
      return hold;
    }

    /** A hold for another point than a sync; {@link #releaseAll()} ends it too. */
    synchronized Hold newHold() {
      final Hold hold = new Hold();
      holds.add(hold);
      return hold;
    }

    /** Runs {@code failure}, which throws, in place of the next sync of the resource. */
    void insteadOfNext(final String resource, final Runnable failure) {
      next.put(resource, failure);
    }

    synchronized void releaseAll() {
      next.clear();
      holds.forEach(Hold::release);
    }

    synchronized void forget() {
      events.clear();
    }

    private synchronized void record(final Event event) {
      events.add(event);
    }

    synchronized List<Event> events() {
      return List.copyOf(events);
    }

    long starts(final String resource) {
      return count(new Event(resource, false));
    }

    long ends(final String resource) {
      return count(new Event(resource, true));
    }

    private long count(final Event wanted) {
      return events().stream().filter(wanted::equals).count();
    }

    int firstStart(final String resource) {
      return position(events().indexOf(new Event(resource, false)), resource);
    }

    int lastStart(final String resource) {
      return position(events().lastIndexOf(new Event(resource, false)), resource);
    }

    int firstEnd(final String resource) {
      return position(events().indexOf(new Event(resource, true)), resource);
    }

    private int position(final int index, final String resource) {
      assertTrue(index >= 0, () -> "no such sync of " + resource + ": " + events());
      return index;
    }
  }
}
