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
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.FaultyFileSystem;
import io.sirix.io.fault.FaultyFileSystem.Fault;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.InjectedBarrierFailure;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.spec.Verifies;
import io.sirix.utils.OS;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.opentest4j.AssertionFailedError;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An explicit truncation whose storage fails at any of its file operations ({@code spec: TXN-705}
 * clause 1, {@code TXN-404}): the resource holds the whole history or the truncated one, in the
 * same process and after a reopen. The next writer, of the same process or after the reopen,
 * commits on top of the one it holds. After a failed barrier the same process writes nothing more.
 */
@Isolated
@Timeout(600)
@Verifies("TXN-404")
@Verifies("TXN-705")
final class FailedTruncationConformanceTest {

  private static final int COMMITTED = 4;

  private static final int TARGET = 2;

  /**
   * Open fault, {@code spec: TXN-404}: after these ordinary failures the next commit <em>of the same
   * process</em> does not extend the history the resource showed. Either it extends the truncated
   * history although the resource showed the whole one, or the reissued revision answers with the
   * content of the revision that was truncated away until the process ends. The files hold the
   * truncated history with the new commit on top, which each case checks after a reopen. A case that
   * stops failing makes the test fail: the repair empties this list.
   */
  private static final Set<String> OPEN_FAULT_TXN_404 =
      Set.of("FILE_CHANNEL 2: WRITE sirix.data CUT_SHORT", "FILE_CHANNEL 2: WRITE sirix.data DISK_FULL",
          "FILE_CHANNEL 1: TRUNCATE sirix.data REFUSED", "FILE_CHANNEL 1: TRUNCATE sirix.data CUT_SHORT",
          "FILE_CHANNEL 1: TRUNCATE sirix.data DISK_FULL", "FILE_CHANNEL 1: TRUNCATE sirix.revisions REFUSED",
          "FILE_CHANNEL 1: TRUNCATE sirix.revisions CUT_SHORT", "FILE_CHANNEL 1: TRUNCATE sirix.revisions DISK_FULL",
          "MEMORY_MAPPED 1: TRUNCATE sirix.data REFUSED", "MEMORY_MAPPED 1: TRUNCATE sirix.data CUT_SHORT",
          "MEMORY_MAPPED 1: TRUNCATE sirix.data DISK_FULL", "MEMORY_MAPPED 1: TRUNCATE sirix.revisions REFUSED",
          "MEMORY_MAPPED 1: TRUNCATE sirix.revisions CUT_SHORT", "MEMORY_MAPPED 1: TRUNCATE sirix.revisions DISK_FULL");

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

  @TestFactory
  List<DynamicTest> aFailedTruncationLeavesAHistoryThatCanGrow() throws IOException {
    final List<DynamicTest> cases = new ArrayList<>();
    final Set<String> listed = new HashSet<>();
    for (final StorageType storage : List.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED)) {
      if (storage == StorageType.MEMORY_MAPPED && OS.isWindows()) {
        continue;
      }
      final List<String> operations = truncate(storage, 0, Fault.REFUSED, Next.NEW_PROCESS, false);
      assertFalse(operations.isEmpty(), "a truncation changes files");
      // Settings renames and directory barriers bypass the Java provider on Windows. Identify
      // storage faults by their occurrence on that file, independent of those extra POSIX calls.
      final Map<String, Integer> occurrences = new HashMap<>();
      for (int operation = 1; operation <= operations.size(); operation++) {
        final String action = operations.get(operation - 1).split(": ", 2)[1];
        final int occurrence = occurrences.merge(action, 1, Integer::sum);
        for (final Fault fault : List.of(Fault.REFUSED, Fault.CUT_SHORT, Fault.DISK_FULL)) {
          final int failed = operation;
          final String name = storage + " " + operations.get(operation - 1) + " " + fault;
          final String identity = storage + " " + occurrence + ": " + action + " " + fault;
          final boolean openFault = OPEN_FAULT_TXN_404.contains(identity);
          if (openFault) {
            listed.add(identity);
          }
          for (final Next next : Next.values()) {
            cases.add(DynamicTest.dynamicTest(name + " then " + next,
                () -> truncate(storage, failed, fault, next, openFault && next != Next.NEW_PROCESS)));
          }
        }
      }
    }
    assertEquals(OPEN_FAULT_TXN_404.stream()
                                   .filter(name -> !OS.isWindows() || name.startsWith("FILE_CHANNEL"))
                                   .collect(Collectors.toSet()),
        listed, "every listed operation still exists");
    return cases;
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
          if (faults.closeBarriers().contains(barrier)) {
            // TXN-705 clause 3: the way back forces the files that are shortened already.
            contents.subList(TARGET, contents.size()).clear();
          }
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

  private List<String> truncate(final StorageType storage, final int operation, final Fault fault, final Next next,
      final boolean openFault) throws IOException {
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

      files.arm(operation, fault);
      RuntimeException failure = null;
      try {
        wtx.truncateTo(TARGET);
      } catch (final RuntimeException reported) {
        failure = reported;
      }
      operations = files.trace();
      assertEquals(operation != 0, files.fired() != null, () -> "operations: " + operations);
      final List<String> published = new ArrayList<>(contents);
      keepTheHistoryOf(session, published);
      assertHistory(published, session, "with the fault, after " + failure);
      if (failure == null) {
        assertEquals(TARGET, published.size(), "a truncation that returned has truncated");
        contents.subList(TARGET, contents.size()).clear();
      }
      files.free();

      if (next != Next.NEW_PROCESS) {
        if (((InternalResourceSession<?, ?>) session).durabilityBarrierFailed()) {
          assertTheNextWriterIsRefused(store, session, wtx, next, published);
        } else {
          commitInTheSameProcess(session, wtx, next, published, openFault);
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
      final List<String> history, final boolean openFault) {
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
    if (openFault) {
      assertThrows(AssertionFailedError.class, () -> assertHistory(expected, session, "after the commit of " + next),
          "TXN-404 holds for this case now: remove it from OPEN_FAULT_TXN_404");
      history.subList(TARGET, history.size()).clear();
      append(history, committed);
    } else {
      assertHistory(expected, session, "after the commit of " + next);
      history.clear();
      history.addAll(expected);
    }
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
      assertThrows(SirixIOException.class, () -> FaultedStore.mutateInPlace(failed));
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
