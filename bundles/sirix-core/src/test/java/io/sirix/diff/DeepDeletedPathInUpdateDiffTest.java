package io.sirix.diff;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class DeepDeletedPathInUpdateDiffTest {
  private static final int DEPTH = 12_000;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @CsvSource({"KEEP_OPEN,false", "KEEP_OPEN,true", "KEEP_OPEN_ASYNC_COMMIT,false", "KEEP_OPEN_ASYNC_COMMIT,true"})
  void deepDeletionKeepsItsOldPath(final AfterCommitState afterCommitState, final boolean retainedPath)
      throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("data")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .hashKind(HashType.NONE)
                                                   .descendantCounts(false)
                                                   .useDeweyIDs(false)
                                                   .buildPathSummary(true)
                                                   .storeDiffs(true)
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession("data")) {
        final long leaf;
        final long root;
        try (final JsonNodeTrx trx = session.beginNodeTrx()) {
          trx.insertArrayAsFirstChild();
          root = trx.getNodeKey();
          leaf = insertBranch(trx);
          if (retainedPath) {
            assertTrue(trx.moveTo(root));
            insertBranch(trx);
          }
          trx.commit();
        }
        try (final JsonNodeTrx trx = session.beginNodeTrx(1, afterCommitState)) {
          assertTrue(trx.moveTo(leaf));
          trx.remove();
          if (afterCommitState == AfterCommitState.KEEP_OPEN_ASYNC_COMMIT) {
            assertTrue(trx.moveTo(root));
            trx.insertNumberValueAsLastChild(9);
          }
          trx.commit();
        }
        final Path sidecar = session.getResourceConfig()
                                    .getResource()
                                    .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath())
                                    .resolve("diffFromRev1toRev2.json");
        final JsonArray diffs = JsonParser.parseString(Files.readString(sidecar))
                                          .getAsJsonObject()
                                          .getAsJsonArray("diffs");
        assertEquals(1, diffs.size());
        final JsonObject deletion = diffs.get(0).getAsJsonObject().getAsJsonObject("delete");
        assertEquals(leaf, deletion.get("nodeKey").getAsLong());
        assertEquals("/[0]" + "/n".repeat(DEPTH) + "/v", deletion.get("path").getAsString(),
            "JAPI-114: an accepted insertion depth must retain its old deletion path");
        try (final JsonNodeReadOnlyTrx old = session.beginNodeReadOnlyTrx(1);
            final JsonNodeReadOnlyTrx deleted = session.beginNodeReadOnlyTrx(2)) {
          assertTrue(old.moveTo(leaf));
          assertEquals(1, old.getNumberValue().intValue());
          assertFalse(deleted.moveTo(leaf));
        }
      }
    }
  }

  private static long insertBranch(final JsonNodeTrx trx) {
    trx.insertObjectAsLastChild();
    for (int level = 0; level < DEPTH; level++) {
      trx.insertObjectRecordAsFirstChild("n", new ObjectValue());
    }
    trx.insertObjectRecordAsFirstChild("v", new NumberValue(1));
    return trx.getNodeKey();
  }
}
