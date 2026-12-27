package io.sirix.diff;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * JAPI-306 clause 1 for the computed diff: a node that keeps its place is updated, not moved, also
 * when a node before it moved away in the same step.
 */
@Verifies("JAPI-306")
class JsonDiffChangedSiblingTest {
  private static final String DATABASE = "db";
  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  private JsonObject updateBehindAMovedNode(final HashType hash, final String document,
      final Consumer<JsonNodeTrx> change) {
    final Path path = directory.resolve(DATABASE);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).hashType(hash).descendantCounts(hash != HashType.NONE).build());
      try (final var session = database.beginResourceSession(RESOURCE)) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
          writer.commit();
          writer.moveTo(2);
          writer.moveSubtreeToFirstChild(3);
          writer.moveTo(4);
          change.accept(writer);
          writer.commit();
        }
        final JsonArray operations = JsonDiffReplay.operations(new BasicJsonDiff(DATABASE).generateDiff(session, 1, 2));
        JsonDiffReplay.assertYields(JsonDiffReplay.read(session, 1), JsonDiffReplay.read(session, 2), operations, true);
        assertEquals(3, operations.size(), "the move is a delete and an insert, the change one update: " + operations);
        for (final var operation : operations) {
          if (operation.getAsJsonObject().has("update")) {
            return operation.getAsJsonObject().getAsJsonObject("update");
          }
        }
        throw new AssertionError("no update: " + operations);
      }
    }
  }

  @ParameterizedTest
  @EnumSource(value = HashType.class, names = {"NONE", "ROLLING"})
  void aNewValueBehindANodeThatMovedAwayIsAnUpdate(final HashType hash) {
    final JsonObject update = updateBehindAMovedNode(hash, "[[],1,2]", writer -> writer.setNumberValue(9));
    assertEquals(4, update.get("nodeKey").getAsLong());
    assertEquals(9, update.get("value").getAsInt());
  }

  @ParameterizedTest
  @EnumSource(value = HashType.class, names = {"NONE", "ROLLING"})
  void aNewNameBehindANodeThatMovedAwayIsAnUpdate(final HashType hash) {
    final JsonObject update = updateBehindAMovedNode(hash, "{\"a\":{},\"b\":1,\"c\":{\"d\":2}}",
        writer -> writer.setObjectKeyName("renamed"));
    assertEquals(4, update.get("nodeKey").getAsLong());
    assertEquals("renamed", update.get("name").getAsString());
  }
}
