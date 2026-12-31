/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.Indexes;
import io.sirix.index.path.JsonPathText;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A projection is found and kept up by the paths it was declared with, empty member names included
 * (CONF-116).
 */
@Verifies("CONF-116")
final class ProjectionDefinitionTextTest {

  private static final String RESOURCE = "r";
  private static final Path<QNm> ROOT = JsonPathText.parse("/[]");

  @TempDir
  java.nio.file.Path directory;

  @ParameterizedTest
  @CsvSource(nullValues = "none",
      value = {"/[],/[]/a,a", "/[],/[]/a/b,a/b", "/[],/[]/a/[],a", "/[],/[]/a/[]/[],a", "/[],/[]/,''", "/[],/[]//[],''",
          "/[],/[],none", "/r,/r,none", "/r,/rs,none", "/r,/s/a,none", "/r/s,/r/,none", "/r/s,/r,none", "none,/a,none",
          "'',/a,none", "/r,none,none"})
  void aFieldIsNamedByItsPathBelowTheRecord(final String root, final String field, final String name) {
    assertEquals(name, ProjectionIndexMetadata.relativeFieldChain(root, field));
  }

  @ParameterizedTest
  @ValueSource(strings = {"/[]/a", "/[]/", "/[]/.\"\"/a"})
  void aProjectionIsFoundByItsRootAndFieldsOnly(final String field) {
    final List<Path<QNm>> fields = List.of(JsonPathText.parse(field), JsonPathText.parse("/[]/n"));
    final List<Type> types = List.of(Type.STR, Type.LON);
    final Indexes indexes = new Indexes();
    indexes.add(IndexDefs.createPathIdxDef(Set.of(ROOT), 0, IndexDef.DbType.JSON));
    final IndexDef projection = IndexDefs.createProjectionIdxDef(ROOT, fields, types, 0, IndexDef.DbType.JSON);
    indexes.add(projection);
    assertEquals(projection, indexes.findProjectionIndex(ROOT, fields, types).orElseThrow());
    assertTrue(indexes.findProjectionIndex(JsonPathText.parse("/r/[]"), fields, types).isEmpty());
    assertTrue(indexes.findProjectionIndex(ROOT, List.of(fields.get(1), fields.get(0)), null).isEmpty());
    assertTrue(indexes.findProjectionIndex(ROOT, List.of(fields.get(0), JsonPathText.parse("/[]/m")), types).isEmpty());
    assertTrue(indexes.findProjectionIndex(ROOT, List.of(fields.get(0)), null).isEmpty());
  }

  @ParameterizedTest
  @ValueSource(strings = {"a", ""})
  void aChangeIsRefusedWhenTheStoredColumnsAreOthers(final String name) {
    final java.nio.file.Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final String field = "/[]/" + name;
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(
              JsonShredder.createStringReader("[{\"" + name + "\":1,\"n\":2},{\"" + name + "\":3,\"n\":4}]"),
              JsonNodeTrx.Commit.NO);
          final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
          controller.createIndexes(Set.of(
              IndexDefs.createProjectionIdxDef(ROOT, List.of(JsonPathText.parse(field), JsonPathText.parse("/[]/n")),
                  List.of(Type.LON, Type.LON), 0, IndexDef.DbType.JSON)),
              writer);
          writer.commit();
        }
        changeFirstRecord(session, field, true);
        changeFirstRecord(session, "/[]/other", false);
        changeFirstRecord(session, field, true);
      }
    }
  }

  /**
   * Stores the metadata anew, with {@code field} as the path of the first column, and changes a
   * record. A change is accepted for the declared columns only.
   */
  private static void changeFirstRecord(final JsonResourceSession session, final String field, final boolean own) {
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      final ProjectionIndexHOTStorage storage = new ProjectionIndexHOTStorage(writer.getStorageEngineWriter(), 0);
      final ProjectionIndexMetadata stored = ProjectionIndexMetadata.requireReady(writer.getStorageEngineWriter(), 0);
      final String[] fields = {field, "/[]/n"};
      final ProjectionIndexMetadata written =
          new ProjectionIndexMetadata(stored.rootPath(), fields, stored.fieldNames(), stored.columnKinds(),
              stored.rowGroupCount(), stored.buildRevision(), stored.setValueRowCounts());
      storage.putBlob(0, written.withSlotLayout(stored.slotLayout()).serialize());
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.setNumberValue(writer.getNumberValue().intValue() + 1);
      if (own) {
        writer.commit();
      } else {
        assertThrows(IllegalStateException.class, writer::commit);
        writer.rollback();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"tags", ""})
  void theCountsOfAnArrayColumnAreThoseOfItsOwnDefinition(final String name) {
    final java.nio.file.Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(
              JsonShredder.createStringReader(
                  "[{\"" + name + "\":\"x\"},{\"" + name + "\":\"y\"},{\"" + name + "\":\"x\"}]"),
              JsonNodeTrx.Commit.NO);
          session.getWtxIndexController(writer.getRevisionNumber())
                 .createIndexes(Set.of(IndexDefs.createProjectionIdxDef(ROOT,
                     List.of(JsonPathText.parse("/[]/" + name)), List.of(Type.STR), 0, IndexDef.DbType.JSON)), writer);
          writer.commit();
        }
        assertEquals(Map.of("x", 2L, "y", 1L), counts(session, 1, name));
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          final ProjectionIndexMetadata stored =
              ProjectionIndexMetadata.requireReady(writer.getStorageEngineWriter(), 0);
          new ProjectionIndexHOTStorage(writer.getStorageEngineWriter(), 0).putBlob(0,
              new ProjectionIndexMetadata("/other", stored.fieldPaths(), stored.fieldNames(), stored.columnKinds(),
                  stored.rowGroupCount(), stored.buildRevision(), stored.setValueRowCounts()).serialize());
          writer.commit();
        }
        assertNull(counts(session, 2, name));
      }
    }
  }

  private static Map<String, Long> counts(final JsonResourceSession session, final int revision, final String field) {
    return ProjectionIndexCatalog.lookupScalarValueRowCounts(session,
        session.getResourceConfig().resourcePath.toString(), revision, new String[] {"[]"}, field);
  }
}
