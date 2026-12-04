/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.diff;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.backup.BackupManager;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Update-diff sidecar identity: a served diff always belongs to the incarnation of the resource it
 * is served from (FMT-218, TXN-404).
 *
 * <p>
 * A sidecar's file name identifies a revision pair of a resource and nothing more. {@code
 * truncateTo(r)} ends the timeline above r and the next commits reissue its revision numbers over
 * different content, so that pair stopped being an identity the moment the first truncate ran. The
 * defect this guards was reported on 26 November 2026 and is pre-existing rather than
 * crash-related: truncate left every sidecar above the new frontier on disk, a reissued revision
 * whose commit publishes no sidecar of its own found one waiting under exactly the name its reader
 * resolves, and the destroyed timeline's operations were served as that revision's diff.
 *
 * <p>
 * The three things that have to coincide are kept apart here on purpose. The <em>trigger</em> is a
 * truncate followed by a reissue of the removed revision numbers; the proven path, a resource that
 * was never truncated, is the control in
 * {@link #liveIncarnationSidecarIsServedAndNamesItsIncarnation()}. The <em>masking condition</em>
 * is a reissued revision whose commit publishes no sidecar, which is why
 * {@link #aReissuedRevisionWithItsOwnSidecarIsServedFromIt()} must keep passing: a commit that does
 * publish one overwrites the stale file and was never affected. The <em>symptom</em> is the wrong
 * diff, asserted by content rather than by a file's existence.
 */
final class JsonDiffSidecarIdentityTest {

  private static final String RESOURCE = "resource";

  private static final String SIBLING_RESOURCE = "sibling";

  /** The fixture: revision 1 is {@code ["bar","baz"]}, so node 2 is the first string value. */
  private static final String FIXTURE = "[\"bar\",\"baz\"]";

  private static final long FIRST_VALUE_KEY = 2L;

  /** What the destroyed timeline's revision 2 did; it must never appear in a served diff again. */
  private static final String DESTROYED_TIMELINE = "ORIGINAL-TIMELINE";

  /** What the reissued revision 2 does instead. */
  private static final String REISSUED_TIMELINE = "NEW-TIMELINE";

  /** One way of ending up with a sidecar that does not name the resource's live incarnation. */
  @FunctionalInterface
  interface Corruption {
    void apply(JsonObject document, long liveIncarnationId);
  }

  @TempDir
  Path directory;

  @Test
  @DisplayName("FMT-218: a sidecar of the live incarnation is served, and names that incarnation")
  void liveIncarnationSidecarIsServedAndNamesItsIncarnation() throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath()));
    try (final var database = Databases.openJsonDatabase(databasePath())) {
      createResource(database, RESOURCE);
      try (final var session = database.beginResourceSession(RESOURCE)) {
        buildTwoRevisions(session);

        final JsonObject sidecar = read(sidecar(session, 1, 2));
        assertTrue(sidecar.has(JsonDiffSidecar.INCARNATION_ID_FIELD),
            "a published sidecar must carry its incarnation id, but was: " + sidecar);
        assertEquals(ResourceConfiguration.formatIncarnationId(session.getResourceConfig().getIncarnationId()),
            sidecar.get(JsonDiffSidecar.INCARNATION_ID_FIELD).getAsString(),
            "the writer must stamp the incarnation its operations belong to");

        final String served = servedOperations(session, 2).toString();
        assertEquals(sidecar.getAsJsonArray("diffs").toString(), served,
            "a sidecar of the live incarnation is the diff of its revision");
        assertTrue(served.contains(DESTROYED_TIMELINE),
            "control: the proven path serves exactly what the commit recorded");
      }
    }
  }

  @Test
  @DisplayName("FMT-218/TXN-404: a revision reissued after a truncate is not served the destroyed timeline's diff")
  void reissuedRevisionIsNotServedTheDestroyedTimelinesDiff() throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath()));
    try (final var database = Databases.openJsonDatabase(databasePath())) {
      createResource(database, RESOURCE);
      try (final var session = database.beginResourceSession(RESOURCE)) {
        buildTwoRevisions(session);
        assertTrue(servedOperations(session, 2).toString().contains(DESTROYED_TIMELINE),
            "control: before the truncate, revision 2's diff is the destroyed timeline's");

        truncateTo(session, 1);
        reissueRevisionTwoWithoutASidecar(session);

        assertEquals(2, session.getMostRecentRevisionNumber(), "the reissue must reuse revision number 2");
        final String served = servedOperations(session, 2).toString();
        assertFalse(served.contains(DESTROYED_TIMELINE),
            "a reissued revision must never be served the destroyed timeline's diff, but was: " + served);
        assertTrue(served.contains(REISSUED_TIMELINE),
            "the computed diff of the new timeline must be served instead, but was: " + served);
      }
    }
  }

  @Test
  @DisplayName("FMT-218/TXN-404: every revision an auto-committing bulk insert reissues is served its own diff")
  void everyRevisionReissuedByABulkInsertIsServedTheNewTimelinesDiff() throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath()));
    try (final var database = Databases.openJsonDatabase(databasePath())) {
      createResource(database, RESOURCE);
      try (final var session = database.beginResourceSession(RESOURCE)) {
        buildTwoRevisions(session);
        try (final var writer = session.beginNodeTrx()) {
          assertTrue(writer.moveTo(FIRST_VALUE_KEY + 1));
          writer.setStringValue("DESTROYED-THIRD");
          writer.commit();
        }
        assertTrue(servedOperations(session, 3).toString().contains("DESTROYED-THIRD"),
            "control: before the truncate, revision 3's diff is the destroyed timeline's");

        truncateTo(session, 1);
        // One public bulk insert that auto-commits every two mutations reissues several revision
        // numbers at once, and only its last commit publishes a sidecar: the earlier revisions are
        // exactly the masking condition, reached through the ordinary API.
        try (final var writer = session.beginNodeTrx(2)) {
          assertTrue(writer.moveTo(1));
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,2,3,4,5,6,7,8]"));
        }

        final int head = session.getMostRecentRevisionNumber();
        assertTrue(head > 3, "the bulk insert must reissue more than one revision number, but the head was " + head);
        for (int revision = 2; revision <= head; revision++) {
          final String served = servedOperations(session, revision).toString();
          assertFalse(served.contains(DESTROYED_TIMELINE),
              "revision " + revision + " was served the destroyed timeline's diff: " + served);
          assertFalse(served.contains("DESTROYED-THIRD"),
              "revision " + revision + " was served the destroyed timeline's diff: " + served);
        }
      }
    }
  }

  @Test
  @DisplayName("TXN-404: truncate removes the sidecars above its frontier and keeps the rest")
  void truncateRemovesOnlyTheSidecarsAboveItsFrontier() throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath()));
    try (final var database = Databases.openJsonDatabase(databasePath())) {
      createResource(database, RESOURCE);
      createResource(database, SIBLING_RESOURCE);
      try (final var sibling = database.beginResourceSession(SIBLING_RESOURCE)) {
        buildTwoRevisions(sibling);
        assertTrue(Files.exists(sidecar(sibling, 1, 2)));
      }
      try (final var session = database.beginResourceSession(RESOURCE)) {
        buildTwoRevisions(session);
        for (int revision = 3; revision <= 4; revision++) {
          try (final var writer = session.beginNodeTrx()) {
            assertTrue(writer.moveTo(FIRST_VALUE_KEY));
            writer.setStringValue("revision" + revision);
            writer.commit();
          }
        }
        assertTrue(Files.exists(sidecar(session, 1, 2)));
        assertTrue(Files.exists(sidecar(session, 2, 3)));
        assertTrue(Files.exists(sidecar(session, 3, 4)));

        final var retainedOperations = read(sidecar(session, 1, 2)).getAsJsonArray("diffs");
        truncateTo(session, 2);

        assertEquals(retainedOperations, JsonParser.parseString(servedOperations(session, 2).toString()),
            "FMT-218: the retained pair still serves its sidecar operations");
        assertEquals(ResourceConfiguration.formatIncarnationId(session.getResourceConfig().getIncarnationId()),
            read(sidecar(session, 1, 2)).get(JsonDiffSidecar.INCARNATION_ID_FIELD).getAsString());
        assertTrue(Files.exists(sidecar(session, 1, 2)),
            "a revision pair at or below the frontier describes retained history");
        assertFalse(Files.exists(sidecar(session, 2, 3)), "the sidecar of a removed revision must be gone");
        assertFalse(Files.exists(sidecar(session, 3, 4)), "the sidecar of a removed revision must be gone");
      }
      try (final var sibling = database.beginResourceSession(SIBLING_RESOURCE)) {
        assertTrue(Files.exists(sidecar(sibling, 1, 2)), "a truncate must not touch another resource's cache");
      }
    }
  }

  @Test
  @DisplayName("FMT-218: a sidecar that survives the truncate is refused, and the computed diff is served")
  void aSidecarSurvivingTheTruncateIsRefusedAndTheComputedDiffIsServed() throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath()));
    try (final var database = Databases.openJsonDatabase(databasePath())) {
      createResource(database, RESOURCE);
      try (final var session = database.beginResourceSession(RESOURCE)) {
        buildTwoRevisions(session);
        final byte[] destroyed = Files.readAllBytes(sidecar(session, 1, 2));

        truncateTo(session, 1);
        reissueRevisionTwoWithoutASidecar(session);
        // The removal needs no durability barrier, so a crash can lose it while the frontier is
        // already published. Put the file back byte for byte: that is the surviving-sidecar state,
        // and the identity check is the only thing left between it and the API.
        Files.write(sidecar(session, 1, 2), destroyed);

        final var config = session.getResourceConfig();
        assertThrows(
            IllegalStateException.class, () -> JsonDiffSidecar.read(sidecar(session, 1, 2), RESOURCE,
                config.getIncarnationId(), 1, 2, config.areDeweyIDsStored),
            "a sidecar of another incarnation must be refused by the reader");

        final String served = servedOperations(session, 2).toString();
        assertFalse(served.contains(DESTROYED_TIMELINE), "a surviving sidecar must not be served, but was: " + served);
        assertTrue(served.contains(REISSUED_TIMELINE),
            "the request must still be answered, from the computed diff: " + served);
      }
    }
  }

  @Test
  @DisplayName("FMT-218: a revision reissued by a commit that publishes its own sidecar is served from it")
  void aReissuedRevisionWithItsOwnSidecarIsServedFromIt() throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath()));
    try (final var database = Databases.openJsonDatabase(databasePath())) {
      createResource(database, RESOURCE);
      try (final var session = database.beginResourceSession(RESOURCE)) {
        buildTwoRevisions(session);
        truncateTo(session, 1);
        try (final var writer = session.beginNodeTrx()) {
          assertTrue(writer.moveTo(FIRST_VALUE_KEY));
          writer.setStringValue(REISSUED_TIMELINE);
          writer.commit();
        }

        final Path sidecar = sidecar(session, 1, 2);
        assertTrue(Files.exists(sidecar), "an ordinary commit publishes the reissued revision's own sidecar");
        final JsonObject document = read(sidecar);
        assertTrue(document.has(JsonDiffSidecar.INCARNATION_ID_FIELD),
            "a published sidecar must carry its incarnation id, but was: " + document);
        assertEquals(ResourceConfiguration.formatIncarnationId(session.getResourceConfig().getIncarnationId()),
            document.get(JsonDiffSidecar.INCARNATION_ID_FIELD).getAsString(),
            "the sidecar of the reissued revision names the incarnation the truncate published");
        assertEquals(document.getAsJsonArray("diffs").toString(), servedOperations(session, 2).toString(),
            "the identity check must not refuse a sidecar of the live incarnation after a truncate");
      }
    }
  }

  static Stream<Arguments> foreignIdentities() {
    return Stream.of(
        Arguments.of("absent", (Corruption) (document, live) -> document.remove(JsonDiffSidecar.INCARNATION_ID_FIELD)),
        Arguments.of("too short",
            (Corruption) (document, live) -> document.addProperty(JsonDiffSidecar.INCARNATION_ID_FIELD,
                "0123456789abcde")),
        Arguments.of("too long",
            (Corruption) (document, live) -> document.addProperty(JsonDiffSidecar.INCARNATION_ID_FIELD,
                "0123456789abcdef0")),
        // A fixed literal, not the live id upper-cased: an id whose 16 digits happen to carry no
        // letter would upper-case to itself and make the case degenerate into the control.
        Arguments.of("upper case",
            (Corruption) (document, live) -> document.addProperty(JsonDiffSidecar.INCARNATION_ID_FIELD,
                "0123456789ABCDEF")),
        Arguments.of("not hexadecimal",
            (Corruption) (document, live) -> document.addProperty(JsonDiffSidecar.INCARNATION_ID_FIELD,
                "0123456789abcdeg")),
        Arguments.of("not a string",
            (Corruption) (document, live) -> document.add(JsonDiffSidecar.INCARNATION_ID_FIELD, new JsonPrimitive(1))),
        Arguments.of("another incarnation",
            (Corruption) (document, live) -> document.addProperty(JsonDiffSidecar.INCARNATION_ID_FIELD,
                ResourceConfiguration.formatIncarnationId(live + 1))));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("foreignIdentities")
  @DisplayName("FMT-218: an absent, malformed or foreign incarnation id is refused")
  void everyForeignOrMalformedIncarnationMemberIsRefused(final String name, final Corruption corruption)
      throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath()));
    try (final var database = Databases.openJsonDatabase(databasePath())) {
      createResource(database, RESOURCE);
      try (final var session = database.beginResourceSession(RESOURCE)) {
        buildTwoRevisions(session);
        final Path sidecar = sidecar(session, 1, 2);
        final long incarnation = session.getResourceConfig().getIncarnationId();
        final boolean dewey = session.getResourceConfig().areDeweyIDsStored;

        // Control: the file is accepted before the member is touched, so each refusal below is
        // caused by that member and by nothing else in the envelope.
        final JsonObject document = read(sidecar);
        JsonDiffSidecar.read(sidecar, RESOURCE, incarnation, 1, 2, dewey);

        corruption.apply(document, incarnation);
        Files.write(sidecar, document.toString().getBytes(StandardCharsets.UTF_8));

        assertThrows(IllegalStateException.class,
            () -> JsonDiffSidecar.read(sidecar, RESOURCE, incarnation, 1, 2, dewey),
            "an incarnation id that is " + name + " must be refused");
        // This resource was never truncated, so the computed diff describes the same change: the
        // refusal changes the route, never the answer, and it never fails the request.
        assertTrue(servedOperations(session, 2).toString().contains(DESTROYED_TIMELINE),
            "the request must still be answered from the computed diff");
      }
    }
  }

  @Test
  @DisplayName("FMT-218/TXN-613: a restore drops the sidecars it copied")
  void restoreDropsTheSidecarsItCopied() throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath()));
    try (final var database = Databases.openJsonDatabase(databasePath())) {
      createResource(database, RESOURCE);
      try (final var session = database.beginResourceSession(RESOURCE)) {
        buildTwoRevisions(session);
        assertTrue(Files.exists(sidecar(session, 1, 2)));
      }
    }

    final Path restored = directory.resolve("restored");
    BackupManager.restoreDatabase(databasePath(), restored);
    try (final var database = Databases.openJsonDatabase(restored);
        final var session = database.beginResourceSession(RESOURCE)) {
      assertFalse(Files.exists(sidecar(session, 1, 2)),
          "a restored resource is a new incarnation, so its copied cache could never be served again");
      assertTrue(servedOperations(session, 2).toString().contains(DESTROYED_TIMELINE),
          "the restored resource must still answer with the computed diff of its copied history");
    }
  }

  private Path databasePath() {
    return directory.resolve("database");
  }

  private static void createResource(final Database<JsonResourceSession> database, final String name) {
    database.createResource(
        ResourceConfiguration.newBuilder(name).storageType(StorageType.FILE_CHANNEL).useDeweyIDs(true).build());
  }

  /** Revision 1 holds the fixture document, revision 2 the destroyed timeline's only change. */
  private static void buildTwoRevisions(final JsonResourceSession session) {
    try (final var writer = session.beginNodeTrx()) {
      // Commit.NO: the implicit commit of a subtree insertion would publish revision 1 on its own
      // and turn the explicit commit below into an empty revision 2.
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(FIXTURE), JsonNodeTrx.Commit.NO);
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

  /**
   * Reissues revision 2 through the streaming-import seam, whose commits publish no sidecar: that is
   * the masking condition, and the shape a streaming shredder commits in.
   */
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

  private static List<JsonObject> servedOperations(final JsonResourceSession session, final int revision) {
    try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
      return new ArrayList<>(reader.getUpdateOperations());
    }
  }

  private static JsonObject read(final Path sidecar) throws Exception {
    return JsonParser.parseString(Files.readString(sidecar)).getAsJsonObject();
  }

  private static Path sidecar(final JsonResourceSession session, final int oldRevision, final int newRevision) {
    return session.getResourceConfig()
                  .getResource()
                  .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath())
                  .resolve("diffFromRev" + oldRevision + "toRev" + newRevision + ".json");
  }
}
