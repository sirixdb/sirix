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
 * path-summary work of inserting a new field and committing it is the same for a resource with few
 * paths and one with many.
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
    final long[] few = pathStepsPerRound("few", FEW_PATHS, storeDiffs);
    final long[] many = pathStepsPerRound("many", MANY_PATHS, storeDiffs);

    for (int round = 0; round < ROUNDS; round++) {
      assertTrue(few[round] > 0,
          "inserting a field with a new name must move the path summary cursor, or nothing is counted");
      assertEquals(few[round], many[round],
          "round " + round + ": the path-summary work of one new field and its commit grew with the number of paths ("
              + FEW_PATHS + " fields: " + few[round] + " steps, " + MANY_PATHS + " fields: " + many[round]
              + " steps), so the transaction read its path summary again after a commit");
    }
  }

  private long[] pathStepsPerRound(final String name, final int fields, final boolean storeDiffs) throws Exception {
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
          steps[round] = PATH_WORK.run(() -> {
            assertTrue(trx.moveTo(object));
            // A name no path has yet: the summary gains a path node in every round.
            trx.insertObjectRecordAsFirstChild("round" + value, new NumberValue(value));
            trx.commit();
          }).of(EngineWorkCounters.REPLAY_PATH_STEPS);
        }
        assertTrue(trx.moveTo(object));
        assertEquals(ROUNDS + 2, trx.getChildCount(), "every round must have inserted and committed its field");
        assertEquals(fields * 2 + ROUNDS + 1, trx.getPathSummary().getMaxNodeKey(),
            "path node keys must run up to one per field, per nested field and per inserted field");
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
      json.append("\"f").append(field).append("\":{\"x\":0}");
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
