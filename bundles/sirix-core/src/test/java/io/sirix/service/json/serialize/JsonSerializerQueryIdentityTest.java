package io.sirix.service.json.serialize;

import io.sirix.JsonTestHelper;
import io.sirix.JsonTestHelper.PATHS;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonShredder;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

/** Verifies the JSON result wrapper's selected node identity (REST-405). */
public final class JsonSerializerQueryIdentityTest {
  @Before
  @After
  public void deleteTestData() {
    JsonTestHelper.deleteEverything();
  }

  @Test
  public void queryResultIdentityUsesTheSelectedNodeKey() {
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE)) {
      try (final var trx = manager.beginNodeTrx()) {
        new JsonShredder.Builder(trx, JsonShredder.createStringReader("[" + "0,".repeat(99) + "0]"),
            InsertPosition.AS_FIRST_CHILD).commitAfterwards().build().call();
      }

      for (final long nodeKey : new long[] {0, 9, 10, 100, 101}) {
        final var baseline = new StringBuilder();
        new JsonSerializer.Builder(manager, baseline, 1).startNodeKey(nodeKey)
                                                        .serializeTimestamp(true)
                                                        .isXQueryResultSequence()
                                                        .build()
                                                        .call();
        final var output = new StringBuilder();
        new JsonSerializer.Builder(manager, output, 1).startNodeKey(nodeKey)
                                                      .serializeTimestamp(true)
                                                      .withQueryResultNodeIdentity(database.getName())
                                                      .build()
                                                      .call();

        final String identity = "\"database\":" + JSONObject.quote(database.getName()) + ",\"resource\":"
            + JSONObject.quote(JsonTestHelper.RESOURCE) + ",\"nodeKey\":" + nodeKey + ",";
        assertEquals(baseline.toString().replace("\"revision\":", identity + "\"revision\":"), output.toString());
      }
    }
  }
}
