package io.sirix.access.trx.node;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-105 clause 6: the timer of a writer starts once the writer is open. Opening one binds a
 * listener for each index, and the store has so many that a timer of a millisecond runs out
 * meanwhile.
 */
@Verifies("TXN-105")
final class TimedWriterOpeningTest {

  private static final int INDEXES = 60;

  private static final int OPENINGS = 25;

  @TempDir
  Path directory;

  @AfterEach
  void dropCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void aTimerThatIsFasterThanTheOpeningStartsAfterIt() throws InterruptedException {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").buildPathSummary(true).build());
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        createIndexes(session);
        for (int opening = 1; opening <= OPENINGS; opening++) {
          final int before = session.getMostRecentRevisionNumber();
          try (JsonNodeTrx writer = session.beginNodeTrx(1, TimeUnit.MILLISECONDS)) {
            while (session.getMostRecentRevisionNumber() == before) {
              Thread.sleep(1);
            }
            assertTrue(writer.getRevisionNumber() > before, "opening " + opening);
          }
        }
      }
    }
  }

  @Test
  void aTimeBelowOneMillisecondIsRefusedAndLeavesNoWriter() {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").build());
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        assertThrows(IllegalArgumentException.class, () -> session.beginNodeTrx(999, TimeUnit.MICROSECONDS));
        assertTrue(session.getNodeTrx().isEmpty());
        session.beginNodeTrx(1_000, TimeUnit.MICROSECONDS).close();
        session.beginNodeTrx().close();
      }
    }
  }

  private static void createIndexes(final JsonResourceSession session) {
    final StringBuilder json = new StringBuilder("{\"m0\":0");
    final IndexDef[] definitions = new IndexDef[INDEXES];
    for (int index = 0; index < INDEXES; index++) {
      if (index > 0) {
        json.append(",\"m").append(index).append("\":").append(index);
      }
      definitions[index] = IndexDefs.createCASIdxDef(false, Type.INR, Set.of(parse("/m" + index, PathParser.Type.JSON)),
          index, IndexDef.DbType.JSON);
    }
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append('}').toString()),
          JsonNodeTrx.Commit.NO);
      final var controller = session.getWtxIndexController(writer.getRevisionNumber());
      controller.createIndexes(new HashSet<>(List.of(definitions)), writer);
      writer.commit();
    }
  }
}
