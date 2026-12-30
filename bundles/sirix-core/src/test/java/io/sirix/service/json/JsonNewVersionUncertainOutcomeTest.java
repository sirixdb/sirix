/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.service.json;

import com.google.gson.stream.JsonReader;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.CommitOutcome;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.diff.service.JsonFMSEImport;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.InjectedBarrierFailure;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import io.sirix.utils.OS;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * JAPI-118 on a storage whose force fails: what a call reports, and whether the next one works, for
 * every durability barrier of the call, those of the staged document included (TXN-705).
 */
@Isolated
@Timeout(120)
@Verifies("JAPI-118")
@Verifies("TXN-705")
final class JsonNewVersionUncertainOutcomeTest {

  private static final String RESOURCE = "orders";

  private static final String FIRST = "{\"id\":1,\"price\":100,\"items\":[{\"n\":1},{\"n\":2}]}";

  private static final String FAILED = "{\"id\":1,\"price\":95,\"items\":[{\"n\":2},{\"n\":3}],\"x\":null}";

  private static final String LAST = "{\"id\":1,\"price\":90,\"items\":[]}";

  @TempDir
  Path directory;

  private Path root;

  private ForceFaults faults;

  @BeforeEach
  void install() throws IOException {
    root = directory.toRealPath();
    faults = ForceFaults.install(root);
  }

  @AfterEach
  void uninstall() {
    faults.close();
  }

  @TestFactory
  List<DynamicTest> everyFailedBarrierIsReportedForWhatItMeans() throws IOException {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final StorageType storage : List.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED)) {
      if (storage == StorageType.MEMORY_MAPPED && OS.isWindows()) {
        continue; // the reopen cannot truncate a mapped file there, see docs/KNOWN_LIMITATIONS.md
      }
      final int stagingBarriers = stagingBarriers(storage);
      final Path reference = create("reference-" + storage, storage);
      final int barriers;
      try (final var database = Databases.openJsonDatabase(reference);
          final var session = database.beginResourceSession(RESOURCE)) {
        faults.arm(0, Loss.KEPT);
        JsonNewVersion.store(session, FAILED);
        barriers = faults.barriers();
      }
      assertTrue(stagingBarriers > 0 && stagingBarriers < barriers, "both databases issue durability barriers");
      for (int barrier = 1; barrier <= barriers; barrier++) {
        for (final Loss loss : Loss.values()) {
          final int failed = barrier;
          final String name = storage + "-" + barrier + "-" + loss;
          cases.add(DynamicTest.dynamicTest(name + " of " + barriers,
              () -> failBarrier(name, storage, failed, loss, failed <= stagingBarriers)));
        }
      }
    }
    return cases;
  }

  private void failBarrier(final String name, final StorageType storage, final int barrier, final Loss loss,
      final boolean staged) throws IOException {
    final Path path = create(name, storage);
    CommitOutcomeUnknownException unknown = null;
    final int published;
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      faults.arm(barrier, loss);
      RuntimeException failure = null;
      try {
        JsonNewVersion.store(session, FAILED);
      } catch (final RuntimeException reported) {
        failure = reported;
      }
      assertTrue(faults.fired(), "the armed barrier was never reached");
      // The close of the target's writer comes after the commit point: that commit stands.
      final boolean committed = !staged && faults.trace().getLast().endsWith("(close)");
      published = failure == null || committed
          ? 2
          : 1;
      checkNothingRemains(path, session, published);
      assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());

      if (staged) {
        // The call removed the staged document, so nothing is in question: an ordinary failure.
        if (failure != null) {
          assertInstanceOf(SirixIOException.class, failure);
          assertNull(CommitOutcomeUnknownException.findIn(failure), "the target's outcome is known");
          assertInstanceOf(InjectedBarrierFailure.class, rootOf(failure));
        }
        faults.arm(0, Loss.KEPT);
        JsonNewVersion.store(session, LAST);
        assertEquals(published + 1, session.getMostRecentRevisionNumber());
        assertEquals(LAST, text(session, published + 1));
        return;
      }

      if (committed) {
        assertTrue(failure == null || CommitOutcomeUnknownException.findIn(failure) == null,
            "the outcome of a commit that stands is known");
        // The next writer would have to issue the failed barrier again, so it is refused.
        final RuntimeException refused =
            assertThrows(SirixIOException.class, () -> JsonNewVersion.store(session, LAST));
        assertInstanceOf(InjectedBarrierFailure.class, rootOf(refused));
        assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());
        checkNothingRemains(path, session, published);
      } else if (failure != null) {
        unknown = assertInstanceOf(CommitOutcomeUnknownException.class, failure);
        assertFalse(unknown.isRefusal());
        assertEquals(name, unknown.getDatabaseName());
        assertEquals(RESOURCE, unknown.getResourceName());
        assertEquals(2, unknown.getRevision());
        final int written = faults.modifications();
        final CommitOutcomeUnknownException refusal =
            assertThrows(CommitOutcomeUnknownException.class, () -> session.beginNodeTrx());
        assertTrue(refusal.isRefusal());
        assertEquals(written, faults.modifications(), "the refusal changed the files");
        final CommitOutcomeUnknownException refusedCall =
            assertThrows(CommitOutcomeUnknownException.class, () -> JsonNewVersion.store(session, LAST));
        assertTrue(refusedCall.isRefusal());
        assertEquals(RESOURCE, refusedCall.getResourceName());
        checkNothingRemains(path, session, published);
        assertEquals(CommitOutcome.UNKNOWN,
            session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp()));
      }
    }

    faults.arm(0, Loss.KEPT);
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      final int head = session.getMostRecentRevisionNumber();
      if (unknown != null) {
        assertEquals(head == 2
            ? CommitOutcome.COMMITTED
            : CommitOutcome.NOT_COMMITTED,
            session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp()));
      } else {
        assertEquals(published, head);
      }
      JsonNewVersion.store(session, LAST);
      assertEquals(head + 1, session.getMostRecentRevisionNumber());
      assertEquals(FIRST, text(session, 1));
      if (head == 2) {
        assertEquals(FAILED, text(session, 2));
      }
      assertEquals(LAST, text(session, head + 1));
    }
  }

  /** A failed truncation leaves the history in doubt; no commit is in question. */
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void aHistoryInDoubtRefusesTheCallUntilTheReopen(final StorageType storage) throws IOException {
    assumeFalse(storage == StorageType.MEMORY_MAPPED && OS.isWindows(), "a mapped file cannot be truncated there");
    final Path path = create("truncated", storage);
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      JsonNewVersion.store(session, FAILED);
      try (final var writer = session.beginNodeTrx()) {
        faults.arm(1, Loss.KEPT);
        assertThrows(RuntimeException.class, () -> writer.truncateTo(1));
        assertTrue(faults.fired(), "the armed barrier was never reached");
      }
      final RuntimeException refused = assertThrows(SirixIOException.class, () -> JsonNewVersion.store(session, LAST));
      assertInstanceOf(InjectedBarrierFailure.class, rootOf(refused));
      assertTrue(session.getNodeTrx().isEmpty(), "no write transaction stays open");
      assertEquals(2, session.getMostRecentRevisionNumber());
      assertEquals(FAILED, text(session, 2));
      checkNoStagedFile(path);
    }
    faults.arm(0, Loss.KEPT);
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      final int head = session.getMostRecentRevisionNumber();
      JsonNewVersion.store(session, LAST);
      assertEquals(FIRST, text(session, 1));
      assertEquals(LAST, text(session, head + 1));
    }
  }

  /** The barriers of building the staged document, which come before every barrier of the target. */
  private int stagingBarriers(final StorageType storage) throws IOException {
    faults.arm(0, Loss.KEPT);
    try (final JsonReader reader = JsonShredder.createStringReader(FAILED)) {
      new JsonFMSEImport().shredder(reader, root.resolve("staging-" + storage));
    }
    return faults.barriers();
  }

  private Path create(final String name, final StorageType storage) {
    faults.arm(0, Loss.KEPT);
    final Path path = root.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(storage).build());
      try (final var session = database.beginResourceSession(RESOURCE)) {
        JsonNewVersion.store(session, FIRST);
      }
    }
    return path;
  }

  private static void checkNothingRemains(final Path path, final JsonResourceSession session, final int revisions)
      throws IOException {
    assertTrue(session.getNodeTrx().isEmpty(), "no write transaction stays open");
    assertEquals(revisions, session.getMostRecentRevisionNumber());
    assertEquals(revisions == 1
        ? FIRST
        : FAILED, text(session, revisions));
    checkNoStagedFile(path);
  }

  private static void checkNoStagedFile(final Path path) throws IOException {
    try (final Stream<Path> files = Files.walk(path)) {
      assertEquals(List.of(), files.filter(file -> file.toString().contains("import")).toList());
    }
  }

  private static Throwable rootOf(final Throwable failure) {
    Throwable root = failure;
    while (root.getCause() != null) {
      root = root.getCause();
    }
    return root;
  }

  private static String text(final JsonResourceSession session, final int revision) {
    final StringWriter text = new StringWriter();
    new JsonSerializer.Builder(session, text, revision).build().call();
    return text.toString();
  }
}
