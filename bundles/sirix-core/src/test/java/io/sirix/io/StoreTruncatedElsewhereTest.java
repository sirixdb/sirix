package io.sirix.io;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-404 when another process truncates a store that this one has closed. The caches stay warm
 * over a close, so what they know of the removed revisions must not answer when the store opens
 * again. The other process is played on a copy of the store, whose files then take the place of the
 * old ones.
 */
final class StoreTruncatedElsewhereTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  @AfterEach
  void forgetEverything() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  @Verifies("TXN-404")
  void theRevisionsAreThoseOfTheStoreAsItIs(final StorageType storage) throws IOException {
    final Path here = directory.resolve("here");
    final Path elsewhere = directory.resolve("elsewhere");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(here)));
    final ResourceConfiguration[] configuration = new ResourceConfiguration[1];
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(here)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(storage).build()));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        configuration[0] = session.getResourceConfig();
        commit(session, "[1]");
        for (int i = 2; i <= 5; i++) {
          commit(session, "[" + i + ",\"" + "x".repeat(100 * i) + "\"]");
        }
        assertEquals(List.of(1, 2, 3, 4, 5), newestRecords(session));
      }
    }
    // A writer claims this once its log of the latest records is full, which takes more commits.
    durabilityOf(here, configuration[0]).advance(5);
    final var metadataBefore = StorageType.CACHE_REPOSITORY.get(filesOf(here).resolve(IOStorage.FILENAME));
    assertFalse(metadataBefore.asMap().isEmpty());
    replace(here, elsewhere);

    final List<Instant> expected;
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(elsewhere);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      try (JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.truncateTo(2);
      }
      commit(session, "[7]");
      commit(session, "[8,\"longer than the removed one" + "y".repeat(3000) + "\"]");
      commit(session, "[9]");
      assertEquals(List.of(1, 2, 7, 8, 9), newestRecords(session));
      expected = timestamps(session);
    }
    replace(elsewhere, here);

    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(here);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEquals(-1, durabilityOf(here, configuration[0]).highestDurable(),
          "nothing vouches for records written elsewhere");
      assertTrue(metadataBefore.asMap().isEmpty(), "what nobody can ask for any more is released");
      assertEquals(List.of(1, 2, 7, 8, 9), newestRecords(session));
      assertEquals(expected, timestamps(session));
      for (int revision = 1; revision <= 5; revision++) {
        assertEquals(revision, session.getRevisionNumber(expected.get(revision - 1)));
      }
      commit(session, "[10]");
      assertEquals(List.of(1, 2, 7, 8, 9, 10), newestRecords(session));
    }
  }

  /** The directory with the data and the revisions of the resource. */
  private static Path filesOf(final Path database) {
    return database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                   .resolve(RESOURCE)
                   .resolve(ResourceConfiguration.ResourcePaths.DATA.getPath());
  }

  private static RevisionRecordDurability durabilityOf(final Path database, final ResourceConfiguration configuration) {
    final Path revisions = filesOf(database).resolve(IOStorage.REVISIONS_FILENAME);
    assertTrue(Files.exists(revisions));
    return RevisionRecordDurability.forFile(revisions, configuration.resourceUuid.getMostSignificantBits(),
        configuration.resourceUuid.getLeastSignificantBits());
  }

  /** The number that each revision put first. */
  private static List<Integer> newestRecords(final JsonResourceSession session) {
    final List<Integer> records = new ArrayList<>();
    for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        reader.moveToDocumentRoot();
        assertTrue(reader.moveToFirstChild());
        assertTrue(reader.moveToFirstChild());
        while (reader.isArray()) {
          assertTrue(reader.moveToFirstChild());
        }
        records.add(reader.getNumberValue().intValue());
      }
    }
    return records;
  }

  private static List<Instant> timestamps(final JsonResourceSession session) {
    final List<Instant> timestamps = new ArrayList<>();
    for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        timestamps.add(reader.getRevisionTimestamp());
      }
    }
    return timestamps;
  }

  private static void commit(final JsonResourceSession session, final String json) {
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
  }

  private static void replace(final Path from, final Path to) throws IOException {
    if (Files.exists(to)) {
      SirixFiles.recursiveRemove(to);
    }
    try (Stream<Path> files = Files.walk(from)) {
      for (final Path file : files.toList()) {
        Files.copy(file, to.resolve(from.relativize(file)));
      }
    }
  }
}
