package io.sirix.index.aggregate;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseNotifications;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import io.sirix.utils.OS;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.time.Duration;

import static io.sirix.index.aggregate.DerivedIndexMaintainerHistoryTest.assertSum;
import static io.sirix.index.aggregate.DerivedIndexMaintainerHistoryTest.await;
import static io.sirix.index.aggregate.DerivedIndexMaintainerHistoryTest.declareSimple;
import static io.sirix.index.aggregate.DerivedIndexMaintainerHistoryTest.setNumber;
import static io.sirix.index.aggregate.DerivedIndexMaintainerHistoryTest.state;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * TXN-404 for a source with derived indexes: refused truncations, and the rewind that follows one.
 */
@Verifies("TXN-404")
@Timeout(60)
final class DerivedIndexTruncateFenceTest {

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED", "IN_MEMORY"})
  void aRefusedTruncationKeepsPendingIndexMaintenance(final StorageType storage) {
    try (Database<JsonResourceSession> database = create(storage);
        JsonResourceSession session = database.beginResourceSession("records");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      declareSimple(session, writer);
      final DerivedIndexMaintainer.Resource resource = state(session);
      writer.commit();
      await(resource, 1);
      setNumber(writer, 20);
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(1)) {
        // Neither memory nor, on Windows, a mapped file can be shortened.
        final boolean unsupported =
            storage == StorageType.IN_MEMORY || storage == StorageType.MEMORY_MAPPED && OS.isWindows();
        final Class<? extends RuntimeException> refusal = unsupported
            ? UnsupportedOperationException.class
            : SirixRevisionInUseException.class;
        assertThrows(refusal, () -> writer.truncateTo(0));
        assertEquals(1, reader.getRevisionNumber());
      }
      writer.commit();
      await(resource, 2);
      assertSum(session, 1, 10);
      assertSum(session, 2, 20);
    }
  }

  @Test
  void aDerivedReaderPostponesTheRewindInsteadOfFailingMaintenance() throws Exception {
    try (Database<JsonResourceSession> database = create(StorageType.FILE_CHANNEL);
        JsonResourceSession session = database.beginResourceSession("records")) {
      final DerivedIndexMaintainer.Resource resource;
      final StorageEngineReader derived;
      try (JsonNodeTrx writer = session.beginNodeTrx()) {
        declareSimple(session, writer);
        resource = state(session);
        resource.pause();
        writer.commit();
        resource.drain();
        setNumber(writer, 20);
        writer.commit();
        resource.drain();
        derived = resource.openSummaryReader();
        writer.truncateTo(1);
      }
      try (derived) {
        assertThrows(SirixRevisionInUseException.class, resource::drain);
        assertNull(resource.failure());
        assertEquals(-1, resource.poisonedRevision());
        assertEquals(1, resource.maintainedRevision());
        assertNotNull(derived.getActualRevisionRootPage());
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          setNumber(writer, 30);
          writer.commit();
        }
        assertThrows(SirixRevisionInUseException.class, resource::foldNextSummaryBatch);
        assertNull(resource.failure());
        // The background worker meets the same reader and retries on its own once it is gone.
        resource.resume();
        assertFalse(resource.advance(false), "a postponed rewind is no progress, so the worker must wait");
        resource.pause();
        assertNull(resource.failure());
      }
      resource.resume();
      await(resource, 2);
      assertSum(session, 1, 10);
      assertSum(session, 2, 30);
    }
  }

  /** The maintainer only has to learn that a revision exists, so its signal opens no reader. */
  @Test
  void theMaintenanceSignalOfACommitHoldsNoReader() {
    try (Database<JsonResourceSession> database = create(StorageType.FILE_CHANNEL)) {
      createResource(database, "plain", StorageType.FILE_CHANNEL);
      try (JsonResourceSession plain = database.beginResourceSession("plain");
          JsonNodeTrx plainWriter = plain.beginNodeTrx();
          JsonResourceSession indexed = database.beginResourceSession("records");
          JsonNodeTrx writer = indexed.beginNodeTrx()) {
        plainWriter.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"n\":10}]"), JsonNodeTrx.Commit.NO);
        plainWriter.commit();
        declareSimple(indexed, writer);
        state(indexed).pause();
        writer.commit();
        assertEquals(idsTakenByACommit(plain, plainWriter), idsTakenByACommit(indexed, writer));
      }
    }
  }

  @Test
  void aClosedDerivedResourceIsNotToldOfLaterCommits() {
    try (Database<JsonResourceSession> database = create(StorageType.FILE_CHANNEL);
        JsonResourceSession session = database.beginResourceSession("records");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      declareSimple(session, writer);
      writer.commit();
      final DatabaseNotifications notifications = ((AbstractResourceSession<?, ?>) session).getNotifications();
      state(session).close();
      notifications.awaitIdle(Duration.ofSeconds(30));
      try (var held = notifications.retire()) {
        setNumber(writer, 20);
        writer.commit();
        // What the commit announced would be held back here, and the wait would time out.
        assertDoesNotThrow(() -> notifications.awaitIdle(Duration.ofMillis(1)));
      }
    }
  }

  /** Transaction IDs come from one counter per resource, so they count what a commit opened. */
  private static int idsTakenByACommit(final JsonResourceSession session, final JsonNodeTrx writer) {
    final DatabaseNotifications notifications = ((AbstractResourceSession<?, ?>) session).getNotifications();
    notifications.awaitIdle(Duration.ofSeconds(30));
    final int before = nextId(session);
    setNumber(writer, 20);
    writer.commit();
    notifications.awaitIdle(Duration.ofSeconds(30));
    return nextId(session) - before;
  }

  private static int nextId(final JsonResourceSession session) {
    try (StorageEngineReader probe = session.beginStorageEngineReader(1)) {
      return probe.getTrxId();
    }
  }

  private Database<JsonResourceSession> create(final StorageType storage) {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    createResource(database, "records", storage);
    return database;
  }

  private static void createResource(final Database<JsonResourceSession> database, final String name,
      final StorageType storage) {
    database.createResource(ResourceConfiguration.newBuilder(name)
                                                 .storageType(storage)
                                                 .validTimePaths("lo", "hi")
                                                 .storeDiffs(false)
                                                 .build());
  }
}
