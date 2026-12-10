package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A write transaction reads its path summary once, not once per commit.
 *
 * <p>
 * Between two commits of one transaction nobody else can change the resource's path summary, and
 * the transaction already holds every path node as it committed it. Reading the summary again after
 * each commit is work in proportion to the number of paths, paid by every commit of a long-lived
 * writer however small its change. The budget is therefore stated as an invariance: the
 * path-summary work of a small change and its commit is the same for a resource with few paths and
 * one with many.
 *
 * <p>
 * The update diff a commit writes names the path of everything inserted and of everything deleted.
 * The inserted paths are those of the new revision and the deleted ones those of the revision
 * before; the transaction holds the first and knows what it removed and renamed since the second,
 * so neither needs a summary read from the storage.
 */
@Isolated
final class CarriedPathSummaryWorkBudgetTest {

  private static final WorkCapture PATH_WORK = WorkCapture.of(EngineWorkCounters.REPLAY_PATH_STEPS);

  private static final int FEW_PATHS = 4;

  private static final int MANY_PATHS = 64;

  private static final int ROUNDS = 3;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /**
   * With the update-diff sidecar on, a commit also resolves the path of what it inserted in the new
   * revision; that must not read the new revision's summary a second time either.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void anInsertAndItsCommitCostTheSamePathWorkForFewAndManyPaths(final boolean storeDiffs) throws Exception {
    assertSamePathWorkForFewAndManyPaths(Change.INSERT_A_FIELD, storeDiffs);
  }

  /**
   * A commit that deletes a field reports the path the field had in the revision before. With the
   * update-diff sidecar on, that must not read the summary of the revision before.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aDeletionAndItsCommitCostTheSamePathWorkForFewAndManyPaths(final boolean storeDiffs) throws Exception {
    assertSamePathWorkForFewAndManyPaths(Change.DELETE_A_FIELD, storeDiffs);
  }

  /**
   * The deleted field's old path differs from anything the new revision holds once the field above it
   * was renamed in the same commit; working the old path out still reads no summary.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRenameWithADeletionBelowItCostTheSamePathWorkForFewAndManyPaths(final boolean storeDiffs) throws Exception {
    assertSamePathWorkForFewAndManyPaths(Change.RENAME_A_FIELD_AND_DELETE_BELOW_IT, storeDiffs);
  }

  /** What one measured round does to the document before it commits. */
  private enum Change {
    INSERT_A_FIELD, DELETE_A_FIELD, RENAME_A_FIELD_AND_DELETE_BELOW_IT
  }

  private void assertSamePathWorkForFewAndManyPaths(final Change change, final boolean storeDiffs) throws Exception {
    final long[] few = pathStepsPerRound("few", FEW_PATHS, storeDiffs, change);
    final long[] many = pathStepsPerRound("many", MANY_PATHS, storeDiffs, change);

    for (int round = 0; round < ROUNDS; round++) {
      assertTrue(few[round] > 0, change + " must move the path summary cursor, or nothing is counted");
      assertEquals(few[round], many[round],
          "round " + round + ": the path-summary work of " + change + " and its commit grew with the number of paths ("
              + FEW_PATHS + " fields: " + few[round] + " steps, " + MANY_PATHS + " fields: " + many[round]
              + " steps), so a path summary was read from the storage again");
    }
  }

  private long[] pathStepsPerRound(final String name, final int fields, final boolean storeDiffs, final Change change)
      throws Exception {
    final Path databasePath = directory.resolve(name + (storeDiffs
        ? "-diffs"
        : "-plain"));
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    final long[] steps = new long[ROUNDS];
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder("data")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .buildPathSummary(true)
                                                   .storeDiffs(storeDiffs)
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession("data");
          final JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(objectWithObjectFields(fields)),
            JsonNodeTrx.Commit.NO);
        trx.commit();
        moveToField(trx, "f0");
        final long object = trx.getNodeKey();
        // One round outside the measurement: the first commit after the import settles what the
        // transaction holds.
        trx.insertObjectRecordAsFirstChild("settle", new NumberValue(-1));
        trx.commit();

        for (int round = 0; round < ROUNDS; round++) {
          final int value = round;
          // Fields f1, f2, ... are untouched so far: each round takes the next one.
          final String field = "f" + (round + 1);
          steps[round] = PATH_WORK.run(() -> {
            switch (change) {
              case INSERT_A_FIELD -> {
                assertTrue(trx.moveTo(object));
                // A name no path has yet: the summary gains a path node in every round.
                trx.insertObjectRecordAsFirstChild("round" + value, new NumberValue(value));
              }
              case DELETE_A_FIELD -> {
                // The field's path and the one below it leave the summary.
                moveToField(trx, field);
                trx.remove();
              }
              case RENAME_A_FIELD_AND_DELETE_BELOW_IT -> {
                // The nested field is renamed, not the outer one: a rename looks through the paths
                // beside the renamed one for a path of the new name, and the nested field has none
                // beside it however many fields the document has.
                moveToField(trx, field);
                assertTrue(trx.moveToFirstChild());
                trx.setObjectKeyName("renamed" + value);
                assertTrue(trx.moveToFirstChild());
                trx.remove();
              }
            }
            trx.commit();
          }).of(EngineWorkCounters.REPLAY_PATH_STEPS);
        }
        switch (change) {
          case INSERT_A_FIELD -> {
            assertTrue(trx.moveTo(object));
            assertEquals(ROUNDS + 2, trx.getChildCount(), "every round must have inserted and committed its field");
            assertEquals(fields * 3 + ROUNDS + 1, trx.getPathSummary().getMaxNodeKey(),
                "path node keys must run up to three per field and one per inserted field");
          }
          case DELETE_A_FIELD -> {
            trx.moveToDocumentRoot();
            assertTrue(trx.moveToFirstChild());
            assertEquals(fields - ROUNDS, trx.getChildCount(), "every round must have deleted and committed its field");
          }
          case RENAME_A_FIELD_AND_DELETE_BELOW_IT -> {
            for (int round = 0; round < ROUNDS; round++) {
              moveToField(trx, "f" + (round + 1));
              assertTrue(trx.moveToFirstChild());
              assertEquals("renamed" + round, trx.getName().getLocalName(), "every round must have renamed its field");
              assertEquals(0, trx.getChildCount(), "every round must have emptied the field it renamed");
            }
          }
        }
      }
    }
    return steps;
  }

  private static String objectWithObjectFields(final int fields) {
    final StringBuilder json = new StringBuilder("{");
    for (int field = 0; field < fields; field++) {
      if (field > 0) {
        json.append(',');
      }
      json.append("\"f").append(field).append("\":{\"x\":{\"y\":0}}");
    }
    return json.append('}').toString();
  }

  private static void moveToField(final JsonNodeTrx trx, final String name) {
    trx.moveToDocumentRoot();
    assertTrue(trx.moveToFirstChild());
    assertTrue(trx.moveToFirstChild());
    while (!name.equals(trx.getName().getLocalName())) {
      assertTrue(trx.moveToRightSibling(), "no field named " + name);
    }
  }
}
