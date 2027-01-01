/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration.ResourcePaths;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.InjectedBarrierFailure;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Acknowledged revisions after a failed force of the revisions file (TXN-705, TXN-204).
 *
 * <p>
 * The counterexample comes from {@code docs/model-checking/commit/Commit.tla}.
 */
@Isolated
final class RevisionRecordsAfterFailedForceTest {

  /**
   * The first revision whose record lies in the second page of records. The commit of it forces the
   * records before it, which complete the first page: no later record writes that page again.
   */
  private static final int FIRST_OF_NEXT_PAGE = ForceFaults.PAGE_BYTES / IOStorage.REVISIONS_FILE_RECORD_SIZE;

  private Path workRoot;

  private ForceFaults faults;

  @BeforeEach
  void setUp() throws IOException {
    workRoot = Files.createTempDirectory("sirix-records-failed-force-").toRealPath();
    faults = ForceFaults.install(workRoot);
  }

  @AfterEach
  void tearDown() throws IOException {
    faults.close();
    FaultedStore.deleteRecursive(workRoot);
  }

  /**
   * The force that makes records durable before they leave the tail log fails. Its records stay
   * readable and are clean for the kernel. The store is reopened and commits on; the same force now
   * succeeds and covers nothing. After a power loss every acknowledged revision must still be there,
   * however many commits came before it.
   */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, IOStorage.REVISION_RECORD_TAIL_LOG_CAPACITY + 1})
  @Verifies("TXN-705")
  void recordsOfAFailedForceSurviveTheirEvictionFromTheTailLog(final int commitsAfter) throws IOException {
    final Path store = workRoot.resolve("db");
    final Path revisions;
    FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      revisions = revisionsFile(session);
      final NodeTrx writer = session.beginNodeTrx();
      commitUpTo(FIRST_OF_NEXT_PAGE - 1, session, writer);
      FaultedStore.insert(writer, FIRST_OF_NEXT_PAGE);
      faults.arm(1, Loss.KEPT);
      assertThrows(CommitOutcomeUnknownException.class, writer::commit);
      assertEquals("force " + IOStorage.REVISIONS_FILENAME, faults.failedBarrier());
      try {
        writer.close();
      } catch (final RuntimeException reported) {
        assertTrue(writer.isClosed(), () -> "the close did not complete: " + reported);
      }
    }

    assertTrue(isTheFirstPageOfRecordsInDoubt(revisions), "the device lacks records");
    assertEveryRevisionSurvives(store, commitsAfter);
  }

  /**
   * The close of the storage forces what no commit has forced yet. It reports nothing when that
   * fails, so nobody but the next writer can write those records again.
   */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, IOStorage.REVISION_RECORD_TAIL_LOG_CAPACITY + 1})
  @Verifies("TXN-705")
  void recordsOfAForceThatFailedAtTheCloseSurviveTheirEviction(final int commitsAfter) throws IOException {
    int inDoubt = 0;
    boolean fired = true;
    for (int barrier = 1; fired; barrier++) {
      final Path store = workRoot.resolve("db" + barrier);
      final Path revisions;
      FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        revisions = revisionsFile(session);
        try (final NodeTrx writer = session.beginNodeTrx()) {
          commitUpTo(FIRST_OF_NEXT_PAGE - 1, session, writer);
        }
        faults.arm(barrier, Loss.KEPT);
      }
      fired = faults.fired();
      if (isTheFirstPageOfRecordsInDoubt(revisions)) {
        inDoubt++;
      }
      assertEveryRevisionSurvives(store, commitsAfter);
    }
    assertTrue(inDoubt > 0, "no force of the close left records in doubt");
  }

  /**
   * As long as the database stays open, recovery could not force what it writes: a writer is refused
   * and writes nothing, readers go on.
   */
  @Test
  @Verifies("TXN-705")
  void untilTheReopenAWriterIsRefusedAndReadersGoOn() throws IOException {
    final Path store = workRoot.resolve("db");
    FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
    final String content;
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON)) {
      final Path revisions;
      try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        revisions = revisionsFile(session);
        try (final NodeTrx writer = session.beginNodeTrx()) {
          commitUpTo(3, session, writer);
        }
        content = FaultedStore.content(session, 3);
        faults.arm(1, Loss.KEPT);
      }
      assertTrue(faults.fired(), "the close forced nothing");
      final Path data = revisions.resolveSibling(IOStorage.FILENAME);
      final byte[] dataBefore = Files.readAllBytes(data);
      final byte[] revisionsBefore = Files.readAllBytes(revisions);
      try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        final SirixIOException refused = assertThrows(SirixIOException.class, session::beginNodeTrx);

        assertInstanceOf(InjectedBarrierFailure.class, refused.getCause());
        assertTrue(refused.getMessage().contains("reopen the database"), refused::getMessage);
        assertEquals(content, FaultedStore.content(session, 3));
      }
      assertArrayEquals(dataBefore, Files.readAllBytes(data));
      assertArrayEquals(revisionsBefore, Files.readAllBytes(revisions));
    }
    assertEveryRevisionSurvives(store, 1);
  }

  private boolean isTheFirstPageOfRecordsInDoubt(final Path revisions) {
    return faults.isInDoubt(revisions, IOStorage.revisionsFileOffset(FIRST_OF_NEXT_PAGE - 1) / ForceFaults.PAGE_BYTES);
  }

  private static Path revisionsFile(final ResourceSession<?, ?> session) {
    return session.getResourceConfig().resourcePath.resolve(ResourcePaths.DATA.getPath())
                                                   .resolve(IOStorage.REVISIONS_FILENAME);
  }

  private static void commitUpTo(final int last, final ResourceSession<?, ?> session, final NodeTrx writer) {
    for (int revision = session.getMostRecentRevisionNumber() + 1; revision <= last; revision++) {
      FaultedStore.insert(writer, revision);
      writer.commit();
    }
  }

  /** Opens the store, commits on, and takes the power away. */
  private void assertEveryRevisionSurvives(final Path store, final int commitsAfter) throws IOException {
    faults.arm(0, Loss.KEPT);
    final List<String> contents = new ArrayList<>();
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        for (int commit = 0; commit < commitsAfter; commit++) {
          FaultedStore.insert(writer, 1000 + commit);
          writer.commit();
        }
      }
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        contents.add(FaultedStore.content(session, revision));
      }
    }

    faults.powerLoss();
    Databases.clearGlobalCaches();
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      assertEquals(contents.size(), session.getMostRecentRevisionNumber());
      for (int revision = 1; revision <= contents.size(); revision++) {
        assertEquals(contents.get(revision - 1), FaultedStore.content(session, revision));
      }
    }
  }
}
