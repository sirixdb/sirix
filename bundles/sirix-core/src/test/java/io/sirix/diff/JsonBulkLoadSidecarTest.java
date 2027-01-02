package io.sirix.diff;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.BulkJsonTreeAssembler;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-218: the change file of a commit holds what a bulk import has built. */
final class JsonBulkLoadSidecarTest {

  private static final String RESOURCE = "resource";

  @TempDir
  private Path directory;

  private int databases;

  @ParameterizedTest
  @ValueSource(strings = {"[1,2]", "[]", "{}", "{\"a\":{\"b\":[1,null]}}", "7", "\"text\"", "null"})
  void theDocumentOfABulkImportIsOneInsertion(final String json) {
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.commit();
        ParallelBulkJsonImporter.assemble(trx, new StringReader(json));
        final long cursor = trx.getNodeKey();
        trx.commit();
        assertEquals(cursor, trx.getNodeKey());
      }
      assertOneInsertion(session, 1, 2);
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"[1,2]", "{\"a\":{\"b\":[1,null]}}", "7"})
  void theImportLeavesTheCursorWhereItDoesWithoutAChangeFile(final String json) {
    final long[] cursors = new long[2];
    for (int i = 0; i < 2; i++) {
      final int run = i;
      withSession(settings().storeDiffs(i == 0), session -> {
        try (JsonNodeTrx trx = session.beginNodeTrx()) {
          trx.commit();
          ParallelBulkJsonImporter.assemble(trx, new StringReader(json));
          cursors[run] = trx.getNodeKey();
          trx.commit();
        }
      });
    }
    assertEquals(cursors[1], cursors[0]);
  }

  @Test
  void theSequentialAssemblerEntersItsDocumentToo() {
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.commit();
        BulkJsonTreeAssembler.assemble(trx, new StringReader("[{\"a\":1}]"));
        trx.commit();
      }
      assertOneInsertion(session, 1, 2);
    });
  }

  @Test
  void anImportThatKeepsNodeHistoryEntersItsDocumentOnce() {
    withSession(settings().storeNodeHistory(true), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.commit();
        ParallelBulkJsonImporter.assemble(trx, new StringReader("{\"a\":1}"));
        trx.commit();
      }
      assertOneInsertion(session, 1, 2);
    });
  }

  @Test
  void manyChunksAreOneInsertion() {
    final String json = IntStream.range(0, 5_000).mapToObj(i -> "{\"number\":" + i + "}").toList().toString();
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.commit();
        ParallelBulkJsonImporter.assemble(trx, new StringReader(json), 64, 2);
        trx.commit();
      }
      assertOneInsertion(session, 1, 2);
    });
  }

  @Test
  void whatWasRemovedBeforeTheImportIsInTheSameFile() {
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"old\":1}"), JsonNodeTrx.Commit.NO).commit();
        trx.moveToDocumentRoot();
        trx.moveToFirstChild();
        trx.remove();
        ParallelBulkJsonImporter.assemble(trx, new StringReader("[1]"));
        trx.commit();
      }
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(2)) {
        final List<JsonObject> recorded = reader.getUpdateOperations();
        assertEquals(2, recorded.size(), recorded::toString);
        assertEquals(1, recorded.stream().filter(operation -> operation.has("delete")).count());
        assertEquals(1, recorded.stream().filter(operation -> operation.has("insert")).count());
      }
    });
  }

  @Test
  void aChangeAfterTheImportIsInTheSameFile() {
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.commit();
        ParallelBulkJsonImporter.assemble(trx, new StringReader("[1]"));
        trx.commit();
        trx.moveToDocumentRoot();
        trx.moveToFirstChild();
        trx.moveToFirstChild();
        trx.setNumberValue(2);
        trx.commit();
      }
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(3)) {
        final List<JsonObject> recorded = reader.getUpdateOperations();
        assertEquals(1, recorded.size(), recorded::toString);
        assertTrue(recorded.getFirst().has("update"), recorded::toString);
      }
    });
  }

  @Test
  void theFirstContentOfAResourceHasNoFile() {
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        ParallelBulkJsonImporter.assemble(trx, new StringReader("[1]"));
        trx.commit();
      }
      assertFalse(Files.exists(sidecar(session, 0, 1)));
    });
  }

  @Test
  void aResourceWithoutChangeFilesGetsNone() {
    withSession(settings().storeDiffs(false), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.commit();
        ParallelBulkJsonImporter.assemble(trx, new StringReader("[1]"));
        trx.commit();
      }
      assertFalse(Files.exists(sidecar(session, 1, 2)));
      assertEquals(1, computed(session, 1, 2).size());
    });
  }

  @Test
  void aFailedImportLeavesNothingForTheNextCommit() {
    withSession(settings(), session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.commit();
        final StringReader broken = new StringReader("[1,");
        assertThrows(RuntimeException.class, () -> ParallelBulkJsonImporter.assemble(trx, broken));
        trx.rollback();
        trx.commit();
      }
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(2)) {
        assertEquals(List.of(), reader.getUpdateOperations());
      }
    });
  }

  private static void assertOneInsertion(final JsonResourceSession session, final int from, final int to) {
    assertTrue(Files.exists(sidecar(session, from, to)));
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(to)) {
      final List<JsonObject> recorded = reader.getUpdateOperations();
      assertEquals(1, recorded.size(), recorded::toString);
      final JsonArray diffs = computed(session, from, to);
      assertEquals(1, diffs.size(), diffs::toString);
      final JsonObject insertion = recorded.getFirst().getAsJsonObject("insert");
      final JsonObject expected = diffs.get(0).getAsJsonObject().getAsJsonObject("insert");
      for (final String member : List.of("nodeKey", "insertPositionNodeKey", "insertPosition", "type", "path")) {
        assertEquals(expected.get(member), insertion.get(member), member);
      }
    }
  }

  /** The diff of a session whose change file is gone. */
  private static JsonArray computed(final JsonResourceSession session, final int from, final int to) {
    try {
      Files.deleteIfExists(sidecar(session, from, to));
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
    return JsonParser.parseString(new BasicJsonDiff("database").generateDiff(session, from, to))
                     .getAsJsonObject()
                     .getAsJsonArray("diffs");
  }

  private static Path sidecar(final JsonResourceSession session, final int from, final int to) {
    return session.getResourceConfig()
                  .getResource()
                  .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath())
                  .resolve("diffFromRev" + from + "toRev" + to + ".json");
  }

  private static ResourceConfiguration.Builder settings() {
    return ResourceConfiguration.newBuilder(RESOURCE).hashType(HashType.NONE).storeNodeHistory(false);
  }

  private void withSession(final ResourceConfiguration.Builder settings, final Consumer<JsonResourceSession> work) {
    final Path path = directory.resolve("database" + databases++);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(settings.build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        work.accept(session);
      }
    }
  }
}
