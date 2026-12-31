/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration.ResourcePaths;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.FaultyFileSystem;
import io.sirix.io.fault.FaultyFileSystem.Fault;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.InjectedBarrierFailure;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import io.sirix.utils.OS;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An explicit truncation that succeeds, or whose storage fails at any of its file operations
 * ({@code spec: TXN-705} clause 1, {@code TXN-404}): the resource holds the whole history or the
 * truncated one, in the same process and after a reopen. The next writer, of the same process or
 * after the reopen, commits on top of the one it holds. After a failure of the beacons the same
 * process writes nothing more. Whatever happened, the process answers for every revision as a new
 * process does, out of whichever memory it has.
 */
@Isolated
@Timeout(600)
@Verifies("TXN-404")
@Verifies("TXN-705")
final class FailedTruncationConformanceTest {

  private static final int COMMITTED = 4;

  private static final int TARGET = 2;

  /** Who writes first after the failure. */
  private enum Next {
    SAME_WRITER, NEW_WRITER, NEW_PROCESS
  }

  private Path workRoot;

  @BeforeEach
  void setUp() throws IOException {
    workRoot = Files.createTempDirectory("sirix-failed-truncation-").toRealPath();
  }

  @AfterEach
  void tearDown() throws IOException {
    FaultedStore.deleteRecursive(workRoot);
  }

  /** What happens at one file operation of a truncation; operation 0 is none, so it succeeds. */
  private record Attempt(int operation, String name, Fault fault) {
  }

  @FunctionalInterface
  private interface Truncation {
    /** Truncates one store under {@code attempt} and returns the file operations. */
    List<String> run(Attempt attempt, Next next) throws IOException;
  }

  private static final Attempt UNDISTURBED = new Attempt(0, "undisturbed", Fault.REFUSED);

  private static List<StorageType> storages() {
    return OS.isWindows()
        ? List.of(StorageType.FILE_CHANNEL)
        : List.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED);
  }

  /**
   * The undisturbed truncation, and every fault at every file operation of it, before each next
   * writer.
   */
  private static List<DynamicTest> sweep(final String store, final Truncation truncation) throws IOException {
    final List<String> operations = truncation.run(UNDISTURBED, Next.NEW_PROCESS);
    assertFalse(operations.isEmpty(), "a truncation changes files");
    final List<Attempt> attempts = new ArrayList<>(List.of(UNDISTURBED));
    for (int operation = 1; operation <= operations.size(); operation++) {
      for (final Fault fault : Fault.values()) {
        attempts.add(new Attempt(operation, operations.get(operation - 1) + " " + fault, fault));
      }
    }
    final List<DynamicTest> cases = new ArrayList<>();
    for (final Attempt attempt : attempts) {
      for (final Next next : Next.values()) {
        cases.add(DynamicTest.dynamicTest(store + " " + attempt.name() + " then " + next,
            () -> truncation.run(attempt, next)));
      }
    }
    return cases;
  }

  @TestFactory
  List<DynamicTest> aTruncationLeavesAHistoryThatCanGrow() throws IOException {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final StorageType storage : storages()) {
      cases.addAll(sweep(storage.toString(), (attempt, next) -> truncate(storage, attempt, next)));
    }
    return cases;
  }

  /**
   * Every revision was read through every handle before the truncation, so each memory of the process
   * holds the revisions that it removes. {@link RevisionAnswers} lists what is asked.
   */
  @TestFactory
  List<DynamicTest> aRevisionNumberAnswersAsInANewProcessAfterATruncation() throws IOException {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final Flavor flavor : Flavor.values()) {
      for (final StorageType storage : storages()) {
        cases.addAll(sweep(flavor + " " + storage,
            (attempt, next) -> truncateWarm(flavor, storage, VersioningType.SLIDING_SNAPSHOT, attempt, next)));
      }
    }
    return cases;
  }

  /**
   * The same for the other kinds of page versions, whose pages hold other parts of the older
   * revisions.
   */
  @TestFactory
  List<DynamicTest> everyVersioningTypeAnswersAsInANewProcess() {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final Flavor flavor : Flavor.values()) {
        for (final Next next : Next.values()) {
          cases.add(DynamicTest.dynamicTest(versioning + " " + flavor + " then " + next,
              () -> truncateWarm(flavor, StorageType.FILE_CHANNEL, versioning, UNDISTURBED, next)));
        }
      }
    }
    return cases;
  }

  private List<String> truncateWarm(final Flavor flavor, final StorageType storage, final VersioningType versioning,
      final Attempt attempt, final Next next) throws IOException {
    final FaultyFileSystem files = new FaultyFileSystem();
    final Path store = files.path(Files.createTempDirectory(workRoot, "db-").resolve("db"));
    RevisionAnswers.create(store, flavor, storage, versioning);
    final List<String> operations;
    final List<List<String>> answers;
    boolean committed = false;
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, flavor);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final Database<? extends ResourceSession<?, ?>> otherDb = FaultedStore.open(store, flavor);
        final ResourceSession<?, ?> other = otherDb.beginResourceSession(FaultedStore.RESOURCE)) {
      final NodeTrx wtx = session.beginNodeTrx();
      for (int value = 2; value <= COMMITTED; value++) {
        RevisionAnswers.commit(session, wtx, value);
      }
      final List<List<String>> before = RevisionAnswers.of(session);
      assertEquals(COMMITTED, before.size());
      assertEquals(before, RevisionAnswers.of(other), "the other handle, before the truncation");

      files.arm(attempt.operation(), attempt.fault());
      try {
        wtx.truncateTo(TARGET);
      } catch (final RuntimeException _) {
        // The resource says below which history it has.
      }
      operations = files.trace();
      files.free();
      final int kept = session.getMostRecentRevisionNumber();
      assertTrue(kept == TARGET || kept == COMMITTED, () -> "newest revision " + kept);
      assertEquals(before.subList(0, kept), RevisionAnswers.of(session), "what stays");
      assertEquals(before.subList(0, kept), RevisionAnswers.of(other), "what stays, the other handle");

      if (next != Next.NEW_PROCESS && !((InternalResourceSession<?, ?>) session).isHistoryInDoubt()) {
        if (next == Next.SAME_WRITER) {
          wtx.rollback();
          RevisionAnswers.commit(session, wtx, 100);
        } else {
          wtx.close();
          try (final NodeTrx writer = other.beginNodeTrx()) {
            RevisionAnswers.commit(other, writer, 200);
          }
        }
        committed = true;
        assertEquals(kept + 1, session.getMostRecentRevisionNumber());
        assertEquals(before.subList(0, kept), RevisionAnswers.of(session).subList(0, kept), "what is older");
      }
      answers = RevisionAnswers.of(session);
      assertEquals(answers, RevisionAnswers.of(other), "the other handle");
      wtx.close();
    }
    Databases.clearGlobalCaches();
    ProjectionIndexCatalog.clearCache();
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, flavor);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final List<List<String>> cold = RevisionAnswers.of(session);
      if (!committed && cold.size() != answers.size()) {
        // A beacon in doubt: the new process settles which history it is.
        assertEquals(TARGET, cold.size());
        assertEquals(answers.subList(0, TARGET), cold);
      } else {
        assertEquals(cold, answers, "what a new process answers, and what this one did");
      }
    }
    Databases.clearGlobalCaches();
    return operations;
  }

  /**
   * The same refusal on a device that lost the bytes of the failed barrier, and also when an earlier
   * recovery of the instance has settled the frontier: a recovery that then needs no force of its own
   * must not run either. After the power failure one of the two histories is there as a whole.
   */
  @TestFactory
  List<DynamicTest> aFailedBarrierOfATruncationAdmitsNoWriter() {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final StorageType storage : List.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED)) {
      if (storage == StorageType.MEMORY_MAPPED && OS.isWindows()) {
        continue;
      }
      for (final boolean settled : new boolean[] {false, true}) {
        for (final Next next : List.of(Next.SAME_WRITER, Next.NEW_WRITER)) {
          final String name = storage + (settled
              ? " settled frontier, "
              : " ") + next;
          cases.add(DynamicTest.dynamicTest(name, () -> {
            final int barriers = failBarrier(storage, settled, next, 0, Loss.KEPT);
            assertTrue(barriers > 0, "a truncation issues a durability barrier");
            for (int barrier = 1; barrier <= barriers; barrier++) {
              for (final Loss loss : Loss.values()) {
                failBarrier(storage, settled, next, barrier, loss);
              }
            }
          }));
        }
      }
    }
    return cases;
  }

  private int failBarrier(final StorageType storage, final boolean settled, final Next next, final int barrier,
      final Loss loss) throws IOException {
    final String when = "barrier " + barrier + " " + loss;
    final Path root = Files.createTempDirectory(workRoot, "barrier-");
    final Path store = root.resolve("db");
    final List<String> contents = new ArrayList<>(List.of("[]"));
    final int barriers;
    try (final ForceFaults faults = ForceFaults.install(root)) {
      FaultedStore.create(store, Flavor.JSON, storage);
      if (settled) {
        leaveACommitToRecover(faults, store);
      }
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        final NodeTrx wtx = session.beginNodeTrx();
        contents.clear();
        for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
          contents.add(FaultedStore.content(session, revision));
        }
        while (contents.size() < COMMITTED) {
          commit(wtx, contents, contents.size());
        }
        faults.arm(barrier, loss);
        if (barrier == 0) {
          wtx.truncateTo(TARGET);
          contents.subList(TARGET, contents.size()).clear();
        } else {
          assertThrows(RuntimeException.class, () -> wtx.truncateTo(TARGET), when);
          assertTrue(faults.fired(), when);
          final int modifications = faults.modifications();
          assertTheNextWriterIsRefused(store, session, wtx, next, contents);
          assertEquals(modifications, faults.modifications(), when);
        }
        barriers = faults.barriers();
        wtx.close();
        assertHistory(contents, session, when + ", after the close");
      }
      assertEquals(0, faults.barriersAfterFailure(), when);

      faults.powerLoss();
      faults.arm(0, Loss.KEPT);
      for (int process = 1; process <= 2; process++) {
        Databases.clearGlobalCaches();
        try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
            final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
          if (process == 1) {
            keepTheHistoryOf(session, contents);
          }
          assertHistory(contents, session, when + ", reopen " + process);
          try (final NodeTrx writer = session.beginNodeTrx()) {
            commit(writer, contents, 300 + process);
          }
          assertHistory(contents, session, when + ", after the commit of reopen " + process);
        }
      }
    }
    Databases.clearGlobalCaches();
    return barriers;
  }

  /** The owner learns that the work is lost, and the writer ends all the same. */
  @Test
  void theCloseAfterAFailedTruncationReportsUncommittedChanges() {
    final Path store = workRoot.resolve("db");
    final List<String> contents = new ArrayList<>(List.of("[]"));
    try (final ForceFaults faults = ForceFaults.install(workRoot)) {
      FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        final NodeTrx wtx = session.beginNodeTrx();
        commit(wtx, contents, 1);
        commit(wtx, contents, 2);
        FaultedStore.insert(wtx, 3);
        faults.arm(1, Loss.KEPT);
        assertThrows(RuntimeException.class, () -> wtx.truncateTo(TARGET));
        assertTrue(faults.fired());
        final SirixUsageException lost = assertThrows(SirixUsageException.class, wtx::close);
        assertTrue(lost.getMessage().contains("uncommitted changes are lost"), lost.getMessage());
        assertTrue(wtx.isClosed());
        assertFalse(session.hasRunningNodeWriteTrx());
        assertHistory(contents, session, "after the close");
      }
      assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());
    }
  }

  /** {@code spec: TXN-705} clause 3 names the storage-level writer beside the node writer. */
  @Test
  void aStorageLevelWriterRefusesEveryWriteAfterItsTruncationFailed() {
    final Path store = workRoot.resolve("db");
    final List<String> contents = new ArrayList<>(List.of("[]"));
    try (final ForceFaults faults = ForceFaults.install(workRoot)) {
      FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        try (final NodeTrx wtx = session.beginNodeTrx()) {
          commit(wtx, contents, 1);
          commit(wtx, contents, 2);
        }
        try (final StorageEngineWriter writer = session.beginStorageEngineWriter()) {
          faults.arm(1, Loss.KEPT);
          assertThrows(RuntimeException.class, () -> writer.truncateTo(TARGET));
          assertTrue(faults.fired());
          final int modifications = faults.modifications();
          assertThrows(SirixIOException.class, writer::commit);
          assertThrows(SirixIOException.class, writer::rollback);
          assertThrows(SirixIOException.class, () -> writer.truncateTo(TARGET));
          assertEquals(modifications, faults.modifications());
        }
        assertHistory(contents, session, "after the close");
        final SirixIOException refused = assertThrows(SirixIOException.class, session::beginNodeTrx);
        assertInstanceOf(InjectedBarrierFailure.class, refused.getCause(), "the first failure is the cause");
        assertTrue(refused.getMessage().contains("reopen the database"), refused.getMessage());
      }
      assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());
    }
  }

  /** The next writer admission recovers, which settles the frontier of its database instance. */
  private static void leaveACommitToRecover(final ForceFaults faults, final Path store) {
    faults.arm(1, Loss.KEPT);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx wtx = session.beginNodeTrx()) {
      FaultedStore.insert(wtx, 1);
      assertThrows(CommitOutcomeUnknownException.class, wtx::commit);
    }
    faults.arm(0, Loss.KEPT);
    Databases.clearGlobalCaches();
  }

  /**
   * Clauses 2 and 3 for the files: a truncation that is in doubt, or that could not remove
   * everything, leaves the recovery marker; the next writer that is admitted then removes what an
   * undisturbed truncation does. An undisturbed one leaves nothing to do. All cases truncate copies
   * of one store: the length of a compressed page depends on the time of its commit, so the files of
   * two stores with the same content can differ in length.
   */
  @TestFactory
  List<DynamicTest> theNextAdmittedWriterFindsWhatATruncationLeft() throws IOException {
    final Path source = committed();
    final long[] undisturbed = filesAfterTheNextAdmission(source, UNDISTURBED, null);
    final FaultyFileSystem files = new FaultyFileSystem();
    final Path store = copy(source, files);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx wtx = session.beginNodeTrx()) {
      files.arm(0, Fault.REFUSED);
      wtx.truncateTo(TARGET);
    }
    final List<String> operations = files.trace();
    final List<DynamicTest> cases = new ArrayList<>();
    for (int operation = 1; operation <= operations.size(); operation++) {
      final Attempt attempt = new Attempt(operation, operations.get(operation - 1), Fault.REFUSED);
      cases.add(
          DynamicTest.dynamicTest(attempt.name(), () -> filesAfterTheNextAdmission(source, attempt, undisturbed)));
    }
    return cases;
  }

  private Path committed() throws IOException {
    final Path store = Files.createTempDirectory(workRoot, "db-").resolve("db");
    FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx wtx = session.beginNodeTrx()) {
      for (int value = 1; value < COMMITTED; value++) {
        FaultedStore.insert(wtx, value);
        wtx.commit();
      }
    }
    return store;
  }

  /** A copy of the closed {@code store} whose file operations go through {@code files}. */
  private Path copy(final Path store, final FaultyFileSystem files) throws IOException {
    final Path copy = Files.createTempDirectory(workRoot, "copy-").resolve("db");
    try (final Stream<Path> tree = Files.walk(store)) {
      for (final Path file : tree.toList()) {
        Files.copy(file, copy.resolve(store.relativize(file).toString()));
      }
    }
    return files.path(copy);
  }

  /** The lengths of the data file and the revisions file once a writer has been admitted. */
  private long[] filesAfterTheNextAdmission(final Path source, final Attempt attempt,
      final long @Nullable [] undisturbed) throws IOException {
    final FaultyFileSystem files = new FaultyFileSystem();
    final Path store = copy(source, files);
    final boolean inDoubt;
    final int kept;
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx wtx = session.beginNodeTrx()) {
      final Path marker = ((InternalResourceSession<?, ?>) session).getCommitFile();
      assertFalse(Files.exists(marker));
      files.arm(attempt.operation(), attempt.fault());
      boolean failed = false;
      try {
        wtx.truncateTo(TARGET);
      } catch (final RuntimeException _) {
        failed = true;
      }
      files.free();
      kept = session.getMostRecentRevisionNumber();
      inDoubt = ((InternalResourceSession<?, ?>) session).isHistoryInDoubt();
      assertEquals(failed, kept == COMMITTED);
      if (inDoubt) {
        assertTrue(Files.exists(marker), "clause 2: the recovery marker");
      }
      if (attempt.operation() == 0) {
        assertFalse(Files.exists(marker), "nothing is left to recover");
      }
    }
    if (!inDoubt && kept == TARGET) {
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
          final NodeTrx _ = session.beginNodeTrx()) {
        final long[] lengths =
            {Files.size(dataFile(store, "sirix.data")), Files.size(dataFile(store, "sirix.revisions"))};
        if (undisturbed != null) {
          assertArrayEquals(undisturbed, lengths, "clause 3: what is left is removed before a write");
        }
        return lengths;
      }
    }
    return new long[0];
  }

  private static Path dataFile(final Path store, final String name) {
    return store.resolve("resources").resolve(FaultedStore.RESOURCE).resolve("data").resolve(name);
  }

  private List<String> truncate(final StorageType storage, final Attempt attempt, final Next next) throws IOException {
    final FaultyFileSystem files = new FaultyFileSystem();
    final Path store = files.path(Files.createTempDirectory(workRoot, "db-").resolve("db"));
    FaultedStore.create(store, Flavor.JSON, storage);
    final List<String> contents = new ArrayList<>(List.of("[]"));
    final List<String> operations;
    boolean committedAfterwards = false;
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final NodeTrx wtx = session.beginNodeTrx();
      while (contents.size() < COMMITTED) {
        commit(wtx, contents, contents.size());
      }
      assertHistory(contents, session, "before the truncation");

      files.arm(attempt.operation(), attempt.fault());
      RuntimeException failure = null;
      try {
        wtx.truncateTo(TARGET);
      } catch (final RuntimeException reported) {
        failure = reported;
      }
      operations = files.trace();
      assertEquals(attempt.operation() != 0, files.fired() != null, () -> "operations: " + operations);
      final List<String> published = new ArrayList<>(contents);
      keepTheHistoryOf(session, published);
      assertHistory(published, session, "with the fault, after " + failure);
      assertTrue(failure == null || published.size() == contents.size(),
          "a truncation that has truncated returns, and one that has not reports it");
      if (failure == null) {
        assertEquals(TARGET, published.size(), "a truncation that returned has truncated");
        contents.subList(TARGET, contents.size()).clear();
      }
      assertTrue(failure == null || attempt.fault() != Fault.SPLIT, "a write in two parts is no failure");
      files.free();

      if (next != Next.NEW_PROCESS) {
        if (((InternalResourceSession<?, ?>) session).isHistoryInDoubt()) {
          assertTheNextWriterIsRefused(store, session, wtx, next, published);
        } else {
          commitInTheSameProcess(session, wtx, next, published);
          contents.clear();
          contents.addAll(published);
          committedAfterwards = true;
        }
      }
      wtx.close();
    }
    for (int process = 1; process <= 2; process++) {
      Databases.clearGlobalCaches();
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        if (process == 1 && !committedAfterwards) {
          keepTheHistoryOf(session, contents);
        }
        assertHistory(contents, session, "reopen " + process);
        try (final NodeTrx writer = session.beginNodeTrx()) {
          commit(writer, contents, 300 + process);
        }
        assertHistory(contents, session, "after the commit of reopen " + process);
      }
    }
    Databases.clearGlobalCaches();
    return operations;
  }

  private static void commitInTheSameProcess(final ResourceSession<?, ?> session, final NodeTrx failed, final Next next,
      final List<String> history) {
    final int committed;
    if (next == Next.SAME_WRITER) {
      failed.rollback();
      committed = 100;
      FaultedStore.insert(failed, committed);
      failed.commit();
    } else {
      failed.close();
      committed = 200;
      try (final NodeTrx writer = session.beginNodeTrx()) {
        FaultedStore.insert(writer, committed);
        writer.commit();
      }
    }
    final List<String> expected = new ArrayList<>(history);
    append(expected, committed);
    assertHistory(expected, session, "after the commit of " + next);
    history.clear();
    history.addAll(expected);
  }

  /**
   * {@code spec: TXN-705} clause 3: every write is refused, nothing changes a file, and what was
   * readable stays readable.
   */
  private static void assertTheNextWriterIsRefused(final Path store, final ResourceSession<?, ?> session,
      final NodeTrx failed, final Next next, final List<String> history) throws IOException {
    final Path data = session.getResourceConfig().getResource().resolve(ResourcePaths.DATA.getPath());
    final Map<String, Integer> before = bytesOf(data);
    if (next == Next.SAME_WRITER) {
      assertThrows(SirixIOException.class, () -> FaultedStore.insert(failed, 100));
      assertThrows(SirixIOException.class, failed::commit);
      assertThrows(SirixIOException.class, failed::rollback);
      assertThrows(SirixIOException.class, () -> failed.truncateTo(1));
    } else {
      failed.close();
      assertThrows(SirixIOException.class, session::beginNodeTrx);
      assertThrows(SirixIOException.class, session::beginStorageEngineWriter);
    }
    assertEquals(before, bytesOf(data), "a refused write changed " + store);
    assertHistory(history, session, "after the refusal");
  }

  private static Map<String, Integer> bytesOf(final Path directory) throws IOException {
    final Map<String, Integer> contents = new HashMap<>();
    try (final Stream<Path> files = Files.list(directory)) {
      for (final Path file : files.toList()) {
        contents.put(file.getFileName().toString(), Arrays.hashCode(Files.readAllBytes(file)));
      }
    }
    assertFalse(contents.isEmpty(), () -> "no files in " + directory);
    return contents;
  }

  /** The resource says which of the two histories it kept. */
  private static void keepTheHistoryOf(final ResourceSession<?, ?> session, final List<String> contents) {
    final int newest = session.getMostRecentRevisionNumber();
    assertTrue(newest == TARGET || newest == contents.size(), () -> "newest revision " + newest);
    contents.subList(newest, contents.size()).clear();
  }

  private static void commit(final NodeTrx wtx, final List<String> contents, final int value) {
    FaultedStore.insert(wtx, value);
    wtx.commit();
    append(contents, value);
  }

  private static void append(final List<String> contents, final int value) {
    final String before = contents.getLast();
    contents.add("[" + value + (before.equals("[]")
        ? "]"
        : "," + before.substring(1)));
  }

  private static void assertHistory(final List<String> contents, final ResourceSession<?, ?> session,
      final String when) {
    assertEquals(contents.size(), session.getMostRecentRevisionNumber(), when);
    for (int revision = 1; revision <= contents.size(); revision++) {
      assertEquals(contents.get(revision - 1), FaultedStore.content(session, revision),
          when + ", revision " + revision);
    }
  }
}
