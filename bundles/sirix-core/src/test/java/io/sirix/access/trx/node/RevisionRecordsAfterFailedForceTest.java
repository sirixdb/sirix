/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Acknowledged revisions after a failed force of the revisions file (TXN-705, TXN-204).
 *
 * <p>
 * The counterexample comes from {@code docs/model-checking/commit/Commit.tla}. The test states the
 * requirement and fails on the present code; set {@code SIRIX_OPEN_FAULTS=true} to run it.
 */
@Isolated
@EnabledIfEnvironmentVariable(named = "SIRIX_OPEN_FAULTS", matches = "true",
    disabledReason = "open fault, see docs/model-checking/README.md")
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
   * succeeds and covers nothing. After a power loss every acknowledged revision must still be there.
   */
  @Test
  @Verifies("TXN-705")
  void recordsOfAFailedForceSurviveTheirEvictionFromTheTailLog() throws IOException {
    final Path store = workRoot.resolve("db");
    FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final NodeTrx writer = session.beginNodeTrx();
      for (int revision = session.getMostRecentRevisionNumber() + 1; revision < FIRST_OF_NEXT_PAGE; revision++) {
        FaultedStore.insert(writer, revision);
        writer.commit();
      }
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

    faults.arm(0, Loss.KEPT);
    final List<String> contents = new ArrayList<>();
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        for (int commit = 0; commit <= IOStorage.REVISION_RECORD_TAIL_LOG_CAPACITY; commit++) {
          FaultedStore.insert(writer, 1000 + commit);
          writer.commit();
        }
      }
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        contents.add(FaultedStore.content(session, revision));
      }
    }

    assertTrue(faults.powerLoss() > 0, "the device lacks records");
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
