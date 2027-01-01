package io.sirix.access.trx.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.path.JsonPathText;
import io.sirix.io.TextFileChecksum;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CONF-115: a valid-time index whose entries are written in a form this version does not know is
 * not used. The document and the other indexes stay readable, and the resource is not written.
 */
@Verifies("CONF-115")
final class ValidTimeIndexOfAnotherFormatTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  @AfterEach
  void forgetEverything() {
    Databases.clearGlobalCaches();
  }

  @Test
  @DisplayName("a reader gets the other indexes and not the one of an unknown form")
  void aReaderIsNotOfferedIt() throws IOException {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Path catalogues;
    final int revision;
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).validTimePaths("from", "to").build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader("[{\"from\":\"2020-01-01T00:00:00Z\",\"to\":\"2021-01-01T00:00:00Z\"}]"),
            JsonNodeTrx.Commit.NO);
        session.getWtxIndexController(writer.getRevisionNumber())
               .createIndexes(
                   Set.of(IndexDefs.createValidTimeIdxDef(
                       Set.of(JsonPathText.parse("/[]/from"), JsonPathText.parse("/[]/to")), 0, IndexDef.DbType.JSON),
                       IndexDefs.createPathIdxDef(Set.of(JsonPathText.parse("/[]/from")), 0, IndexDef.DbType.JSON)),
                   writer);
        writer.commit();
        revision = session.getMostRecentRevisionNumber();
        final JsonIndexController reader = session.getRtxIndexController(revision);
        assertTrue(reader.hasValidTimeIndex());
        assertNotNull(reader.getIndexes().getIndexDef(0, IndexType.VALIDTIME));
        catalogues =
            session.getResourceConfig().getResource().resolve(ResourceConfiguration.ResourcePaths.INDEXES.getPath());
      }
    }
    Databases.clearGlobalCaches();
    giveTheValidTimeIndexAnotherFormat(catalogues);

    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      final JsonIndexController reader = session.getRtxIndexController(revision);
      assertNull(reader.getIndexes().getIndexDef(0, IndexType.VALIDTIME));
      assertFalse(reader.hasValidTimeIndex());
      assertNotNull(reader.getIndexes().getIndexDef(0, IndexType.PATH));
      assertTrue(reader.hasPathIndex());
      try (var document = session.beginNodeReadOnlyTrx(revision)) {
        assertTrue(document.moveToFirstChild());
        assertEquals(1, document.getChildCount());
      }
      assertThrows(UnsupportedOperationException.class, session::beginNodeTrx);
    }
  }

  private static void giveTheValidTimeIndexAnotherFormat(final Path catalogues) throws IOException {
    final List<Path> files;
    try (Stream<Path> all = Files.list(catalogues)) {
      files = all.filter(file -> file.toString().endsWith(".xml")).toList();
    }
    assertEquals(1, files.size());
    final Path file = files.getFirst();
    final String catalogue =
        new String(TextFileChecksum.openXml(Files.readAllBytes(file), file), StandardCharsets.UTF_8);
    final String changed = catalogue.replaceFirst("validTimeFormat=\"[^\"]*\"", "validTimeFormat=\"7\"");
    assertNotEquals(catalogue, changed);
    Files.write(file, TextFileChecksum.sealXml(changed.getBytes(StandardCharsets.UTF_8)));
  }
}
