/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Files;
import java.nio.file.Path;

import static io.sirix.budget.EngineWorkCounters.REPLAY;
import static io.sirix.budget.EngineWorkCounters.REPLAY_SIDECAR_IDENTITY_REFUSALS;
import static io.sirix.budget.EngineWorkCounters.REPLAY_SIDECAR_READS;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Work budget for the update-diff sidecar's identity check (FMT-218, TXN-404): serving one
 * revision's diff attempts at most one sidecar read, and the route it ends up on is visible.
 *
 * <p>
 * Every way of getting the stale-sidecar fix wrong keeps the answer plausible, so only the route
 * tells them apart. Reading a resource that was never truncated must stay on the cached route, with
 * no refusal; after a truncate the stale file must be gone, so there is nothing to refuse; and a
 * file that survives the removal, as a crash between the frontier publication and the removal
 * leaves it, must be refused exactly once and recomputed. A fix that refused every sidecar would
 * answer correctly and show up here as a refusal on the proven path.
 *
 * <p>
 * Measured on the fixed branch: proven path 1 read and 0 refusals; after truncate and reissue 1
 * read (the attempt is counted before the file is opened) and 0 refusals; with the file restored 1
 * read and 1 refusal. On the defective branch the proven path and the truncated resource are
 * indistinguishable: 1 read, 0 refusals, and the destroyed timeline's operations in the answer.
 */
@Isolated
final class JsonDiffSidecarIdentityWorkBudgetTest {

  private static final String RESOURCE = "resource";

  private static final String DESTROYED_TIMELINE = "ORIGINAL-TIMELINE";

  private static final String REISSUED_TIMELINE = "NEW-TIMELINE";

  private static final long FIRST_VALUE_KEY = 2L;

  @TempDir
  Path directory;

  @Test
  @DisplayName("FMT-218: one diff read attempts one sidecar read, and only a foreign one is refused")
  void oneDiffReadAttemptsOneSidecarReadAndRefusesOnlyAForeignOne() throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath()));
    try (final var database = Databases.openJsonDatabase(databasePath())) {
      database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).useDeweyIDs(true).build());
      try (final var session = database.beginResourceSession(RESOURCE)) {
        buildTwoRevisions(session);
        final Path sidecar = sidecar(session);
        final byte[] destroyed = Files.readAllBytes(sidecar);

        final var proven = WorkCapture.of(REPLAY).call(() -> servedDiff(session));
        proven.work()
              .assertExactly(REPLAY_SIDECAR_READS, 1, "the proven path reads one sidecar, not none and not two")
              .assertZero(REPLAY_SIDECAR_IDENTITY_REFUSALS,
                  "a resource that was never truncated must stay on the cached route");
        assertTrue(proven.result().contains(DESTROYED_TIMELINE), "the cached route must answer from the sidecar");

        truncateTo(session, 1);
        reissueRevisionTwoWithoutASidecar(session);
        assertFalse(Files.exists(sidecar), "the truncate must have dropped the sidecar above its frontier");

        final var reissued = WorkCapture.of(REPLAY).call(() -> servedDiff(session));
        reissued.work()
                .assertExactly(REPLAY_SIDECAR_READS, 1, "the reader still probes the cache once before recomputing")
                .assertZero(REPLAY_SIDECAR_IDENTITY_REFUSALS,
                    "an absent sidecar is a cache miss, not a refused identity");
        assertTrue(reissued.result().contains(REISSUED_TIMELINE), "the computed diff of the new timeline is served");

        // The removal needs no durability barrier: a crash can publish the frontier and lose it.
        Files.write(sidecar, destroyed);
        final var survivor = WorkCapture.of(REPLAY).call(() -> servedDiff(session));
        survivor.work()
                .assertExactly(REPLAY_SIDECAR_READS, 1, "a surviving sidecar is read once, not re-probed")
                .assertExactly(REPLAY_SIDECAR_IDENTITY_REFUSALS, 1,
                    "a sidecar of the ended incarnation must be refused exactly once, and the refusal counted");
        assertFalse(survivor.result().contains(DESTROYED_TIMELINE),
            "the refused route must not leak the destroyed timeline: " + survivor.result());
        assertTrue(survivor.result().contains(REISSUED_TIMELINE), "the request is still answered");
      }
    }
  }

  @Test
  @DisplayName("FMT-218: retained history stays on the cached route after truncate")
  void retainedHistoryStaysOnTheCachedRouteAfterTruncate() throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath()));
    try (final var database = Databases.openJsonDatabase(databasePath())) {
      database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).useDeweyIDs(true).build());
      try (final var session = database.beginResourceSession(RESOURCE)) {
        buildTwoRevisions(session);
        try (final var writer = session.beginNodeTrx()) {
          assertTrue(writer.moveTo(FIRST_VALUE_KEY));
          writer.setStringValue("THIRD-REVISION");
          writer.commit();
        }
        truncateTo(session, 2);

        final var retained = WorkCapture.of(REPLAY).call(() -> servedDiff(session));
        retained.work()
                .assertExactly(REPLAY_SIDECAR_READS, 1, "retained history reads its sidecar once")
                .assertZero(REPLAY_SIDECAR_IDENTITY_REFUSALS, "retained history must not fall back after truncate");
        assertTrue(retained.result().contains(DESTROYED_TIMELINE));
        assertFalse(retained.result().contains("THIRD-REVISION"));
      }
    }
  }

  private Path databasePath() {
    return directory.resolve("database");
  }

  private static String servedDiff(final JsonResourceSession session) {
    try (final var reader = session.beginNodeReadOnlyTrx(2)) {
      return reader.getUpdateOperations().toString();
    }
  }

  private static void buildTwoRevisions(final JsonResourceSession session) {
    try (final var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[\"bar\",\"baz\"]"), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
    try (final var writer = session.beginNodeTrx()) {
      assertTrue(writer.moveTo(FIRST_VALUE_KEY));
      writer.setStringValue(DESTROYED_TIMELINE);
      writer.commit();
    }
  }

  private static void truncateTo(final JsonResourceSession session, final int revision) {
    try (final var writer = session.beginNodeTrx()) {
      writer.truncateTo(revision);
    }
  }

  private static void reissueRevisionTwoWithoutASidecar(final JsonResourceSession session) {
    try (final var writer = session.beginNodeTrx()) {
      final var internal = (InternalNodeTrx<?>) writer;
      internal.setBulkInsertion(true);
      assertTrue(writer.moveTo(FIRST_VALUE_KEY));
      writer.setStringValue(REISSUED_TIMELINE);
      writer.commit();
      internal.setBulkInsertion(false);
    }
  }

  private static Path sidecar(final JsonResourceSession session) {
    return session.getResourceConfig()
                  .getResource()
                  .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath())
                  .resolve("diffFromRev1toRev2.json");
  }
}
