package io.sirix.index.projection;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.budget.WorkCapture;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static io.sirix.budget.EngineWorkCounters.REPLAY_PROJECTION_RECORD_READS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Isolated
final class ProjectionIndexChangeListenerWorkBudgetTest {
  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    ProjectionIndexRegistry.clear();
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
  }

  @Test
  void recordSetArrayNotificationStopsAtTheArray() throws Exception {
    final Path path = directory.resolve("database");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (final var database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder("resource")
                                                              .storageType(StorageType.FILE_CHANNEL)
                                                              .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                              .hashType(HashType.ROLLING)
                                                              .useDeweyIDs(true)
                                                              .buildPathStatistics(true)
                                                              .build()));
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        final var definition = IndexDefs.createProjectionIdxDef(parse("/a/b/c/rows/[]", PathParser.Type.JSON),
            List.of(parse("/a/b/c/rows/[]/score", PathParser.Type.JSON)), List.of(Type.LON), 0, IndexDef.DbType.JSON);
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":{\"b\":{\"c\":{}}}}"),
            JsonNodeTrx.Commit.NO);
        final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
        controller.createIndexes(Set.of(definition), writer);
        writer.commit();
        writer.moveToDocumentRoot();
        for (int level = 0; level < 4; level++) {
          assertTrue(writer.moveToFirstChild());
        }
        WorkCapture.of(REPLAY_PROJECTION_RECORD_READS)
                   .run(() -> writer.insertObjectRecordAsFirstChild("rows", new ArrayValue()))
                   .assertExactly(REPLAY_PROJECTION_RECORD_READS, 1,
                       "confirm the array's stored path once without walking its ancestors");
        writer.commit();
        final var handle = ProjectionIndexCatalog.load(session, 2, definition);
        assertNotNull(handle);
        assertEquals(0, handle.rowGroupCount());
      }
    }
  }

}
