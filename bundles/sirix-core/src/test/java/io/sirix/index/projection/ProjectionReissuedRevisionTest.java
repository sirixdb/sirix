/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * TXN-404: a truncate frees revision numbers and the next commit takes them again. A projection that was read
 * under such a number, and is still in memory, does not answer for the new revision.
 */
@Verifies("TXN-404")
final class ProjectionReissuedRevisionTest {

  private static final IndexDef DEFINITION =
      IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
          List.of(Path.parse("/[]/v", PathParser.Type.JSON)), List.of(Type.LON), 0, IndexDef.DbType.JSON);

  @TempDir
  File directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void aRevisionNumberAnswersWithTheContentThatTookItLast() {
    final var path = directory.toPath().resolve("reissued");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("rows").build());
      try (JsonResourceSession session = database.beginResourceSession("rows")) {
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"v\":1},{\"v\":2}]"),
              JsonNodeTrx.Commit.NO);
          session.<JsonIndexController>getWtxIndexController(writer.getRevisionNumber())
                 .createIndexes(Set.of(DEFINITION), writer);
          writer.commit();
        }
        for (final long last : new long[] {20, 300, 4_000}) {
          try (JsonNodeTrx writer = session.beginNodeTrx()) {
            writer.moveToDocumentRoot();
            writer.moveToFirstChild();
            writer.moveToLastChild();
            writer.moveToLastChild();
            writer.setNumberValue(last);
            writer.commit();
          }
          assertEquals(2, session.getMostRecentRevisionNumber());
          assertEquals(List.of(1L, 2L), values(session, 1));
          assertEquals(List.of(1L, last), values(session, 2));
          try (JsonNodeTrx writer = session.beginNodeTrx()) {
            writer.truncateTo(1);
          }
        }
      }
    }
  }

  /** What the catalogue answers, out of its memory if it has the projection. */
  private static List<Long> values(final JsonResourceSession session, final int revision) {
    final ProjectionIndexRegistry.Handle handle = ProjectionIndexCatalog.load(session, revision, DEFINITION);
    assertNotNull(handle, "revision " + revision);
    final List<Long> values = new ArrayList<>();
    for (final byte[] payload : handle.rowGroupPayloads(
        ProjectionIndexCatalog.rowGroupMaterializer(session, revision, DEFINITION.getID(), handle.rowGroupCount()))) {
      final ProjectionIndexRowGroupPage rows = ProjectionIndexRowGroupPage.deserialize(payload);
      for (int row = 0; row < rows.getRowCount(); row++) {
        values.add(rows.numericColumn(0)[row]);
      }
    }
    return values;
  }
}
