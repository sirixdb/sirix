/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.LeakDetectionExtension;
import io.sirix.api.CommitOutcome;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceReplacement;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.spec.Verifies;
import io.sirix.io.DurableFiles;
import io.sirix.utils.OS;
import org.mockito.MockedStatic;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;

/**
 * The last session of a fenced resource closes while its database stays open. The fence stands
 * until the open database instance ends, so the next session shows what the closed one showed,
 * whatever the beacons in the operating system's cache say ({@code spec: TXN-705} clauses 3, 5 and
 * 6).
 */
@Isolated
@Timeout(300)
@ExtendWith(LeakDetectionExtension.class)
@Verifies("TXN-705")
final class RecreatedSessionFenceTest {

  /** The operation whose durability barrier fails. */
  enum Operation {
    COMMIT, TRUNCATION
  }

  private static final int TRUNCATION_TARGET = 2;

  private Path workRoot;

  private ForceFaults faults;

  @BeforeEach
  void setUp() throws IOException {
    workRoot = Files.createTempDirectory("sirix-recreated-session-").toRealPath();
    faults = ForceFaults.install(workRoot);
  }

  @AfterEach
  void tearDown() throws IOException {
    faults.close();
    FaultedStore.deleteRecursive(workRoot);
  }

  /** What a session shows of its resource. */
  @SuppressWarnings("ArrayRecordComponent") // These records are never compared.
  private record View(int head, long[] timestampsMicros, List<String> contents, int newestByTime) {

    static View of(final ResourceSession<?, ?> session) {
      final int head = session.getMostRecentRevisionNumber();
      final List<String> contents = new ArrayList<>(head);
      for (int revision = 1; revision <= head; revision++) {
        contents.add(FaultedStore.content(session, revision));
      }
      return new View(head, session.getHistoryTimestampsMicros(), contents,
          session.getRevisionNumber(Instant.now().plus(Duration.ofDays(1))));
    }

    void assertShownBy(final ResourceSession<?, ?> session) {
      assertAll(() -> assertEquals(head, session.getMostRecentRevisionNumber(), "head"),
          () -> assertEquals(newestByTime, session.getRevisionNumber(Instant.now().plus(Duration.ofDays(1))),
              "newest revision by time"),
          () -> assertArrayEquals(timestampsMicros, session.getHistoryTimestampsMicros(), "history"), () -> {
            for (int revision = 1; revision <= head; revision++) {
              assertEquals(contents.get(revision - 1), FaultedStore.content(session, revision),
                  "content of revision " + revision);
            }
          });
    }
  }

  /** The state after a barrier failed and the last session was closed. */
  private record Fenced(View published, @Nullable CommitOutcomeUnknownException unknown, boolean refusesWriters) {
  }

  @TestFactory
  List<DynamicTest> aRecreatedSessionShowsWhatTheClosedOneShowed() {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final Operation operation : Operation.values()) {
      for (final StorageType storage : List.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED)) {
        if (storage == StorageType.MEMORY_MAPPED && OS.isWindows()) {
          continue; // the reopen cannot truncate a mapped file there, see docs/KNOWN_LIMITATIONS.md
        }
        for (final Flavor flavor : Flavor.values()) {
          final int barriers = barriersOf(operation, storage, flavor);
          assertTrue(barriers > 0, "the operation issues a durability barrier");
          for (int barrier = 1; barrier <= barriers; barrier++) {
            for (final Loss loss : Loss.values()) {
              final int failed = barrier;
              cases.add(DynamicTest.dynamicTest(
                  operation + " " + storage + " " + flavor + " barrier " + barrier + " of " + barriers + " " + loss,
                  () -> recreate(operation, storage, flavor, failed, loss)));
            }
          }
        }
      }
    }
    return cases;
  }

  private void recreate(final Operation operation, final StorageType storage, final Flavor flavor, final int barrier,
      final Loss loss) throws IOException {
    final Path database = workRoot.resolve("db");
    FaultedStore.create(database, flavor, storage);
    final String readersBefore = activeReaders();
    try {
      final Fenced fenced;
      try (final Database<? extends ResourceSession<?, ?>> other = FaultedStore.open(database, flavor)) {
        try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, flavor)) {
          fenced = failAndCloseTheLastSession(db, operation, barrier, loss);
          // More than once: closing the recreated session must not end the fence either.
          assertStillFenced(db, fenced);
          assertStillFenced(db, fenced);
        }
        // Another handle keeps the open database instance alive, and with it the fence.
        assertStillFenced(other, fenced);
      }
      assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());
      assertNothingIsHeld(database, readersBefore);

      // Clause 5: the instance has ended, so recovery takes the head from the files again.
      faults.arm(0, Loss.KEPT);
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, flavor);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        final int head = session.getMostRecentRevisionNumber();
        final CommitOutcomeUnknownException unknown = fenced.unknown();
        if (unknown != null) {
          assertEquals(head == unknown.getRevision()
              ? CommitOutcome.COMMITTED
              : CommitOutcome.NOT_COMMITTED,
              session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp()));
        } else {
          assertTrue(
              head == fenced.published().head() || (operation == Operation.TRUNCATION && head == TRUNCATION_TARGET),
              () -> "head " + head);
        }
        commitOne(session, 9);
        assertEquals(head + 1, session.getMostRecentRevisionNumber());
      }
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /** A removal or a replacement of the fenced resource ends the fence and releases what it held. */
  @ParameterizedTest
  @CsvSource({"COMMIT, FILE_CHANNEL, false", "COMMIT, FILE_CHANNEL, true", "COMMIT, MEMORY_MAPPED, false",
      "COMMIT, MEMORY_MAPPED, true", "TRUNCATION, FILE_CHANNEL, false", "TRUNCATION, FILE_CHANNEL, true",
      "TRUNCATION, MEMORY_MAPPED, false", "TRUNCATION, MEMORY_MAPPED, true"})
  void removingOrReplacingTheResourceReleasesIt(final Operation operation, final StorageType storage,
      final boolean replace) throws IOException {
    assumeFalse(storage == StorageType.MEMORY_MAPPED && OS.isWindows(), "a mapped file cannot be moved there");
    final Path database = workRoot.resolve("db");
    // The last barrier follows the write of the beacons; a close-time one follows the commit point.
    final int barriers = barriersOf(operation, storage, Flavor.JSON);
    final int beaconBarrier =
        barriers - (int) faults.closeBarriers().stream().filter(atClose -> atClose <= barriers).count();
    FaultedStore.create(database, Flavor.JSON, storage);
    final String readersBefore = activeReaders();
    try {
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON)) {
        final Fenced fenced = failAndCloseTheLastSession(db, operation, beaconBarrier, Loss.KEPT);
        assertTrue(fenced.refusesWriters());
        assertStillFenced(db, fenced);
        assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());
        // From here on another resource uses the name; its barriers are its own.
        faults.arm(0, Loss.KEPT);
        if (replace) {
          try (final ResourceReplacement replacement = db.beginResourceReplacement(FaultedStore.RESOURCE)) {
            createEmpty(db, replacement.stagedResourceName(), storage);
            replacement.publish();
          }
        } else {
          db.removeResource(FaultedStore.RESOURCE);
          assertFalse(db.existsResource(FaultedStore.RESOURCE));
          assertNothingIsHeld(database, readersBefore);
          createEmpty(db, FaultedStore.RESOURCE, storage);
        }
        // Nothing of the fenced resource shows through the one that took its name and its path.
        try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
          assertEquals(1, session.getMostRecentRevisionNumber());
          assertEquals(1, session.getHistoryTimestampsMicros().length);
          assertEquals("[]", FaultedStore.content(session, 1));
        }
        try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
          final int head = session.getMostRecentRevisionNumber();
          commitOne(session, 9);
          assertEquals(head + 1, session.getMostRecentRevisionNumber());
        }
      }
      assertNothingIsHeld(database, readersBefore);
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /**
   * Clause 5: a removal or a replacement that fails and leaves the resource under its name does not
   * end the fence, so the published head stays what it was.
   */
  @ParameterizedTest
  @CsvSource({"COMMIT, FILE_CHANNEL, false", "COMMIT, FILE_CHANNEL, true", "COMMIT, MEMORY_MAPPED, false",
      "COMMIT, MEMORY_MAPPED, true", "TRUNCATION, FILE_CHANNEL, false", "TRUNCATION, FILE_CHANNEL, true",
      "TRUNCATION, MEMORY_MAPPED, false", "TRUNCATION, MEMORY_MAPPED, true"})
  void aFailedRemovalOrReplacementKeepsThePublishedHead(final Operation operation, final StorageType storage,
      final boolean replace) throws IOException {
    assumeFalse(storage == StorageType.MEMORY_MAPPED && OS.isWindows(), "a mapped file cannot be moved there");
    final Path database = workRoot.resolve("db");
    final int barriers = barriersOf(operation, storage, Flavor.JSON);
    final int beaconBarrier =
        barriers - (int) faults.closeBarriers().stream().filter(atClose -> atClose <= barriers).count();
    FaultedStore.create(database, Flavor.JSON, storage);
    final String readersBefore = activeReaders();
    try {
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON)) {
        final Fenced fenced = failAndCloseTheLastSession(db, operation, beaconBarrier, Loss.KEPT);
        assertTrue(fenced.refusesWriters());
        try (final ResourceReplacement replacement = replace
            ? db.beginResourceReplacement(FaultedStore.RESOURCE)
            : null) {
          if (replacement != null) {
            createEmpty(db, replacement.stagedResourceName(), storage);
          }
          final String moved = replacement == null
              ? FaultedStore.RESOURCE
              : replacement.stagedResourceName();
          try (final MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
            files.when(
                () -> DurableFiles.rename(argThat(from -> from != null && from.endsWith(moved)), any(Path.class)))
                 .thenThrow(new IOException("injected rename failure"));
            final Executable change = replacement == null
                ? () -> db.removeResource(FaultedStore.RESOURCE)
                : replacement::publish;
            assertThrows(SirixIOException.class, change);
          }
        }
        assertTrue(db.existsResource(FaultedStore.RESOURCE));
        assertStillFenced(db, fenced);
      }
      assertNothingIsHeld(database, readersBefore);
    } finally {
      Databases.removeDatabase(database);
    }
  }

  /** A database close that fails leaves the instance open, and with it the fence. */
  @ParameterizedTest
  @EnumSource(Operation.class)
  void aFailedDatabaseCloseKeepsThePublishedHead(final Operation operation) throws Exception {
    final Path database = workRoot.resolve("db");
    final int barriers = barriersOf(operation, StorageType.FILE_CHANNEL, Flavor.JSON);
    FaultedStore.create(database, Flavor.JSON, StorageType.FILE_CHANNEL);
    final String readersBefore = activeReaders();
    try {
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON)) {
        final Fenced fenced = failAndCloseTheLastSession(db, operation, barriers, Loss.KEPT);
        final Field ownerField = DatabaseHandle.class.getDeclaredField("owner");
        ownerField.setAccessible(true);
        final LocalDatabase<?, ?> instance = ((Databases.OpenDatabase<?>) ownerField.get(db)).localDatabase;
        final Field storeField = LocalDatabase.class.getDeclaredField("resourceStore");
        storeField.setAccessible(true);
        final Object store = storeField.get(instance);
        final ResourceStore<?> failing = mock(ResourceStore.class);
        doThrow(new IllegalStateException("injected close failure")).when(failing).close();
        storeField.set(instance, failing);
        try {
          assertThrows(IllegalStateException.class, db::close);
        } finally {
          storeField.set(instance, store);
        }
        assertTrue(db.isOpen());
        assertStillFenced(db, fenced);
      }
      assertNothingIsHeld(database, readersBefore);
    } finally {
      Databases.removeDatabase(database);
    }
  }

  private static void createEmpty(final Database<? extends ResourceSession<?, ?>> db, final String name,
      final StorageType storage) {
    db.createResource(ResourceConfiguration.newBuilder(name).storageType(storage).build());
    try (final ResourceSession<?, ?> session = db.beginResourceSession(name);
        final NodeTrx wtx = session.beginNodeTrx()) {
      ((JsonNodeTrx) wtx).insertArrayAsFirstChild();
      wtx.commit();
    }
  }

  private Fenced failAndCloseTheLastSession(final Database<? extends ResourceSession<?, ?>> db,
      final Operation operation, final int barrier, final Loss loss) {
    CommitOutcomeUnknownException unknown = null;
    boolean refusesWriters = true;
    final View published;
    try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final NodeTrx wtx = threeCommits(session);
      final int head = session.getMostRecentRevisionNumber();
      if (operation == Operation.COMMIT) {
        FaultedStore.insert(wtx, 7);
      }
      faults.arm(barrier, loss);
      if (operation == Operation.TRUNCATION) {
        assertThrows(RuntimeException.class, () -> wtx.truncateTo(TRUNCATION_TARGET));
      } else {
        try {
          wtx.commit();
          // The barrier follows the commit point: the commit stays acknowledged (clause 1).
          refusesWriters = false;
        } catch (final CommitOutcomeUnknownException reported) {
          unknown = reported;
        }
      }
      assertTrue(faults.fired(), "the armed barrier was never reached");
      try {
        wtx.close();
      } catch (final RuntimeException reported) {
        assertTrue(wtx.isClosed(), () -> "the close did not complete: " + reported);
      }
      published = View.of(session);
      final int expected;
      if (operation == Operation.TRUNCATION && faults.closeBarriers().contains(barrier)) {
        // TXN-705 clause 3: the way back forces the files that are shortened already.
        expected = TRUNCATION_TARGET;
      } else {
        expected = refusesWriters
            ? head
            : head + 1;
      }
      assertEquals(expected, published.head(), "the session of the failed writer");
    }
    return new Fenced(published, unknown, refusesWriters);
  }

  private void assertStillFenced(final Database<? extends ResourceSession<?, ?>> db, final Fenced fenced) {
    final int written = faults.modifications();
    try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      assertAll(() -> fenced.published().assertShownBy(session), () -> {
        final CommitOutcomeUnknownException unknown = fenced.unknown();
        if (unknown != null) {
          assertEquals(CommitOutcome.UNKNOWN,
              session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp()));
          final CommitOutcomeUnknownException refusal =
              assertThrows(CommitOutcomeUnknownException.class, session::beginNodeTrx);
          assertTrue(refusal.isRefusal());
          assertEquals(unknown.getRevision(), refusal.getRevision());
        } else if (fenced.refusesWriters()) {
          assertThrows(SirixIOException.class, session::beginNodeTrx);
        }
      }, () -> assertEquals(written, faults.modifications(), "the files were changed"),
          () -> assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace()));
    }
  }

  private int barriersOf(final Operation operation, final StorageType storage, final Flavor flavor) {
    final Path database = workRoot.resolve("reference");
    final int barriers;
    FaultedStore.create(database, flavor, storage);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, flavor);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx wtx = threeCommits(session)) {
      if (operation == Operation.COMMIT) {
        FaultedStore.insert(wtx, 7);
      }
      faults.arm(0, Loss.KEPT);
      if (operation == Operation.COMMIT) {
        wtx.commit();
      } else {
        wtx.truncateTo(TRUNCATION_TARGET);
      }
      barriers = faults.barriers();
    } finally {
      Databases.removeDatabase(database);
    }
    return barriers;
  }

  private static NodeTrx threeCommits(final ResourceSession<?, ?> session) {
    final NodeTrx wtx = session.beginNodeTrx();
    for (int value = 0; value < 3; value++) {
      FaultedStore.insert(wtx, value);
      wtx.commit();
    }
    return wtx;
  }

  private static void commitOne(final ResourceSession<?, ?> session, final int value) {
    try (final NodeTrx wtx = session.beginNodeTrx()) {
      FaultedStore.insert(wtx, value);
      wtx.commit();
    }
  }

  /** No file of the store stays open or mapped, and no reader stays registered. */
  private static void assertNothingIsHeld(final Path database, final String readersBefore) throws IOException {
    assertEquals(readersBefore, activeReaders(), "registered readers");
    if (!Files.isDirectory(Path.of("/proc/self/fd"))) {
      return;
    }
    assertEquals(List.of(),
        Files.readAllLines(Path.of("/proc/self/maps"))
             .stream()
             .filter(mapping -> mapping.contains(database.toString()))
             .toList(),
        "mapped files");
    try (final Stream<Path> descriptors = Files.list(Path.of("/proc/self/fd"))) {
      assertEquals(List.of(),
          descriptors.map(RecreatedSessionFenceTest::target)
                     .filter(file -> file.startsWith(database.toString()) && file.contains("sirix."))
                     .toList(),
          "open files");
    }
  }

  /** The registered readers, without the counters that every commit moves. */
  private static String activeReaders() {
    final String diagnostics = Databases.getGlobalEpochTracker().getDiagnostics();
    return diagnostics.substring(0, diagnostics.indexOf("capacity="));
  }

  private static String target(final Path descriptor) {
    try {
      return Files.readSymbolicLink(descriptor).toString();
    } catch (final IOException _) {
      return ""; // closed meanwhile
    }
  }
}
