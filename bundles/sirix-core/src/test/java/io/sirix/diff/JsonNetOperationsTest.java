package io.sirix.diff;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-306 clauses 1, 2, 4 and 5 on the operations one commit records: what is served is what the
 * commit changed, not what its transaction did on the way.
 */
@Verifies("JAPI-306")
class JsonNetOperationsTest {
  private static final String DATABASE = "db";
  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  @FunctionalInterface
  private interface Check {
    void accept(JsonResourceSession session, JsonArray recorded) throws IOException;
  }

  private void afterCommit(final String document, final Consumer<JsonNodeTrx> edits, final Check check)
      throws IOException {
    final Path path = directory.resolve(DATABASE);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(true).storeDiffs(true).build());
      try (final var session = database.beginResourceSession(RESOURCE)) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
          writer.commit();
          edits.accept(writer);
          writer.commit();
        }
        check.accept(session,
            JsonDiffReplay.operations(Files.readString(path.resolve("resources")
                                                           .resolve(RESOURCE)
                                                           .resolve("update-operations")
                                                           .resolve("diffFromRev1toRev2.json"))));
      }
    }
  }

  private static JsonDiffSerializer serializer(final JsonResourceSession session) {
    return new JsonDiffSerializer(DATABASE, session, 1, 2, List.of());
  }

  /**
   * The served operations as sorted "kind key", because their order carries no meaning. They must
   * also lead from the first revision to the second.
   */
  private static List<String> net(final JsonResourceSession session, final JsonArray recorded) {
    final JsonArray net = serializer(session).netOperations(recorded);
    JsonDiffReplay.assertYields(JsonDiffReplay.read(session, 1), JsonDiffReplay.read(session, 2), net, false);
    return names(net).stream().sorted().toList();
  }

  private static List<String> names(final JsonArray operations) {
    final List<String> names = new ArrayList<>();
    for (final JsonElement element : operations) {
      final var operation = element.getAsJsonObject().entrySet().iterator().next();
      final var payload = operation.getValue().getAsJsonObject();
      names.add(operation.getKey() + ' ' + (operation.getKey().equals("replace")
          ? payload.get("oldNodeKey").getAsLong() + "->" + payload.get("newNodeKey").getAsLong()
          : payload.get("nodeKey").getAsString()));
    }
    return names;
  }

  // The keys of [[1,2,3],[4]]: root 1, first array 2 with 3, 4, 5, second array 6 with 7.
  private static final String ARRAYS = "[[1,2,3],[4]]";

  @Test
  void operationsThatAllStandAreServedAsRecorded() throws IOException {
    afterCommit(ARRAYS, writer -> {
      writer.moveTo(3);
      writer.setNumberValue(9);
      writer.moveTo(7);
      writer.remove();
    }, (session, recorded) -> {
      assertSame(recorded, serializer(session).netOperations(recorded));
      assertEquals(List.of("delete 7", "update 3"), net(session, recorded));
    });
  }

  @Test
  void anInsertInsideAnInsertedNodeIsPartOfIt() throws IOException {
    afterCommit(ARRAYS, writer -> {
      writer.moveTo(6);
      writer.insertArrayAsRightSibling();
      writer.insertNumberValueAsFirstChild(8);
    }, (session, recorded) -> assertEquals(List.of("insert 8"), net(session, recorded)));
  }

  @Test
  void aChangeInsideARemovedNodeIsPartOfTheRemoval() throws IOException {
    afterCommit(ARRAYS, writer -> {
      writer.moveTo(3);
      writer.setNumberValue(9);
      writer.moveTo(4);
      writer.remove();
      writer.moveTo(2);
      writer.remove();
    }, (session, recorded) -> assertEquals(List.of("delete 2"), net(session, recorded)));
  }

  @Test
  void aChangeInsideAMovedNodeIsPartOfTheMove() throws IOException {
    afterCommit(ARRAYS, writer -> {
      writer.moveTo(3);
      writer.setNumberValue(9);
      writer.moveTo(6);
      writer.moveSubtreeToFirstChild(2);
    }, (session, recorded) -> assertEquals(List.of("delete 2", "insert 2"), net(session, recorded)));
  }

  @Test
  void aMoveThatWasUndoneIsNoChange() throws IOException {
    afterCommit(ARRAYS, writer -> {
      writer.moveTo(6);
      writer.moveSubtreeToFirstChild(4);
      writer.moveTo(3);
      writer.moveSubtreeToRightSibling(4);
    }, (session, recorded) -> assertEquals(List.of(), net(session, recorded)));
  }

  @Test
  void anUndoneMoveKeepsTheNewValueOfTheNode() throws IOException {
    afterCommit(ARRAYS, writer -> {
      writer.moveTo(4);
      writer.setNumberValue(9);
      writer.moveTo(6);
      writer.moveSubtreeToFirstChild(4);
      writer.moveTo(3);
      writer.moveSubtreeToRightSibling(4);
    }, (session, recorded) -> assertEquals(List.of("update 4"), net(session, recorded)));
  }

  @Test
  void aNodeMovedBackBehindAnInsertedOneKeepsItsNewValue() throws IOException {
    afterCommit("[1]", writer -> {
      writer.moveTo(2);
      writer.setNumberValue(9);
      writer.moveTo(1);
      writer.insertObjectAsFirstChild();
      final long inserted = writer.getNodeKey();
      writer.moveTo(1);
      writer.moveSubtreeToFirstChild(2);
      writer.moveTo(inserted);
      writer.moveSubtreeToRightSibling(2);
    }, (session, recorded) -> assertEquals(List.of("insert 3", "update 2"), net(session, recorded)));
  }

  @Test
  void anUndoneMoveInsideAMovedNodeIsPartOfThatMove() throws IOException {
    afterCommit(ARRAYS, writer -> {
      writer.moveTo(4);
      writer.setNumberValue(9);
      writer.moveTo(6);
      writer.moveSubtreeToFirstChild(4);
      writer.moveTo(3);
      writer.moveSubtreeToRightSibling(4);
      writer.moveTo(6);
      writer.moveSubtreeToRightSibling(2);
    }, (session, recorded) -> assertEquals(List.of("delete 2", "insert 2"), net(session, recorded)));
  }

  @Test
  void aValueSetBackIsNoChange() throws IOException {
    afterCommit("{\"a\":1,\"b\":2}", writer -> {
      writer.moveTo(2);
      writer.setNumberValue(9);
      writer.setNumberValue(1);
      writer.moveTo(3);
      writer.setObjectKeyName("c");
      writer.setNumberValue(9);
      writer.setNumberValue(2);
    }, (session, recorded) -> {
      final JsonArray net = serializer(session).netOperations(recorded);
      assertEquals(List.of("update 3"), names(net));
      final var update = net.get(0).getAsJsonObject().getAsJsonObject("update");
      assertEquals("c", update.get("name").getAsString());
      assertTrue(!update.has("value") && !update.has("type"), "an unchanged value is not reported: " + update);
    });
  }

  /** An earlier build compared the notation of numbers, and its files stay as they are. */
  @Test
  @Verifies("JAPI-307")
  void aFileThatRecordsAnEqualNumberAsUpdateIsServedWithoutIt() throws IOException {
    afterCommit("{\"a\":1,\"b\":2,\"c\":3}", writer -> {
      writer.moveTo(2);
      writer.setNumberValue(new BigDecimal("1.0"));
      writer.moveTo(3);
      writer.setNumberValue(new BigDecimal("2.0"));
      writer.setObjectKeyName("renamed");
      writer.moveTo(4);
      writer.setNumberValue(9);
    }, (session, recorded) -> {
      final JsonArray ofAnEarlierBuild = JsonDiffReplay.operations("""
          {"diffs": [
            {"update": {"nodeKey": 2, "type": "number", "value": 1.0}},
            {"update": {"nodeKey": 3, "name": "renamed", "type": "number", "value": 2.0}},
            {"update": {"nodeKey": 4, "type": "number", "value": 9}}
          ]}""");
      assertEquals(List.of("update 3", "update 4"), net(session, ofAnEarlierBuild));
    });
  }

  @Test
  void anUndoneMoveKeepsTheNewNameOfTheNode() throws IOException {
    // The keys: first object 2 with 3, 4, 5, second object 6.
    afterCommit("[{\"a\":1,\"b\":2,\"c\":3},{}]", writer -> {
      writer.moveTo(4);
      writer.setObjectKeyName("renamed");
      writer.moveTo(6);
      writer.moveSubtreeToFirstChild(4);
      writer.moveTo(4);
      writer.moveSubtreeToRightSibling(5);
      writer.moveTo(3);
      writer.moveSubtreeToRightSibling(4);
      writer.moveTo(4);
      writer.moveSubtreeToRightSibling(5);
    }, (session, recorded) -> assertEquals(List.of("update 4"), net(session, recorded)));
  }

  @Test
  void undoneMovesInSeveralChildListsAreNoChange() throws IOException {
    // The keys of [[1,2],3,4,[5,6]]: first array 2 with 3 and 4, then 5 and 6, second array 7 with 8
    // and 9. Each pair changes places twice, before a list's first child and behind another node.
    afterCommit("[[1,2],3,4,[5,6]]", writer -> {
      for (final long first : new long[] {3, 5, 8}) {
        writer.moveTo(first + 1);
        writer.moveSubtreeToRightSibling(first);
        writer.moveTo(first);
        writer.moveSubtreeToRightSibling(first + 1);
      }
    }, (session, recorded) -> assertEquals(List.of(), net(session, recorded)));
  }

  @Test
  void aReplacementMovedAwayIsADeleteAndAnInsert() throws IOException {
    afterCommit("[{\"a\":1},{}]", writer -> {
      writer.moveTo(3);
      writer.replaceObjectRecordValue(new StringValue("x"));
      final long replacing = writer.getNodeKey();
      writer.moveTo(4);
      writer.moveSubtreeToFirstChild(replacing);
    }, (session, recorded) -> assertEquals(List.of("delete 3", "insert 5"), net(session, recorded)));
  }

  @Test
  void onlyTheFewestMovedSiblingsAreReported() throws IOException {
    // The last child to the front and each other one behind it again: only the first step changes
    // anything.
    afterCommit("[1,2,3,4]", writer -> {
      writer.moveTo(1);
      writer.moveSubtreeToFirstChild(5);
      for (long child = 2; child < 5; child++) {
        writer.moveTo(child == 2
            ? 5
            : child - 1);
        writer.moveSubtreeToRightSibling(child);
      }
    }, (session, recorded) -> assertEquals(List.of("delete 5", "insert 5"), net(session, recorded)));
  }

  @Test
  void ofTwoMovedSiblingsThatChangedPlacesOneIsReported() throws IOException {
    afterCommit("[1,2,3,4]", writer -> {
      writer.moveTo(4);
      writer.moveSubtreeToRightSibling(3);
      writer.moveTo(5);
      writer.moveSubtreeToRightSibling(2);
      for (final long child : new long[] {2, 3}) {
        writer.moveTo(1);
        writer.moveSubtreeToFirstChild(child);
      }
    }, (session, recorded) -> assertEquals(2, net(session, recorded).size()));
  }

  @Test
  void aSelectionHoldsTheOperationsOfItsSubtreeInDocumentOrder() throws IOException {
    afterCommit(ARRAYS, writer -> {
      writer.moveTo(7);
      writer.setNumberValue(9);
      writer.moveTo(5);
      writer.setNumberValue(8);
      writer.moveTo(3);
      writer.remove();
      writer.moveTo(6);
      writer.insertStringValueAsRightSibling("x");
    }, (session, recorded) -> {
      final var serializer = serializer(session);
      assertEquals(List.of("delete 3", "update 5", "update 7", "insert 8"),
          names(serializer.netOperations(recorded.deepCopy(), 0, Long.MAX_VALUE, false)));
      assertEquals(List.of("delete 3", "update 5"),
          names(serializer.netOperations(recorded.deepCopy(), 2, Long.MAX_VALUE, false)));
      assertEquals(List.of("insert 8"), names(serializer.netOperations(recorded.deepCopy(), 1, 1, false)));
      assertEquals(List.of("insert 8"), names(serializer.netOperations(recorded.deepCopy(), 8, 1, false)));
      assertEquals(List.of("update 7"), names(serializer.netOperations(recorded.deepCopy(), 7, 1, false)));
      assertEquals(List.of(), names(serializer.netOperations(recorded.deepCopy(), 4, 1, false)));
    });
  }

  @Test
  void aSelectionTheOperationsCannotAnswerIsRefused() throws IOException {
    afterCommit(ARRAYS, writer -> {
      writer.moveTo(6);
      writer.moveSubtreeToFirstChild(2);
      writer.moveTo(7);
      writer.insertArrayAsRightSibling();
      writer.insertNumberValueAsFirstChild(5);
    }, (session, recorded) -> {
      final var serializer = serializer(session);
      for (final long start : new long[] {2, 9, 99}) {
        assertThrows(IllegalStateException.class,
            () -> serializer.netOperations(recorded.deepCopy(), start, Long.MAX_VALUE, false), "start node " + start);
      }
    });
  }

  /** The start node moves and gets the DeweyID back that it had, so its ID alone does not tell. */
  @Test
  void aSelectionInsideAMovedNodeThatKeptItsDeweyIdIsRefused() throws IOException {
    // The keys of [5,[[1]]]: 5 is 2, then array 3 with array 4 with 5.
    afterCommit("[5,[[1]]]", writer -> {
      writer.moveTo(5);
      writer.setNumberValue(9);
      writer.moveTo(1);
      writer.moveSubtreeToFirstChild(3);
      writer.moveTo(2);
      writer.moveSubtreeToRightSibling(3);
      writer.moveTo(3);
      writer.moveSubtreeToRightSibling(2);
    }, (session, recorded) -> {
      final var serializer = serializer(session);
      assertEquals(deweyId(session, 1, 4), deweyId(session, 2, 4), "the move keeps the ID, or this test shows nothing");
      assertEquals(List.of("delete 3", "insert 3"), net(session, recorded));
      for (final long start : new long[] {3, 4, 5}) {
        assertThrows(IllegalStateException.class,
            () -> serializer.netOperations(recorded.deepCopy(), start, Long.MAX_VALUE, false), "start node " + start);
      }
      assertEquals(List.of("delete 3", "insert 3"),
          names(serializer.netOperations(recorded.deepCopy(), 1, Long.MAX_VALUE, false)).stream().sorted().toList());
    });
  }

  private static String deweyId(final JsonResourceSession session, final int revision, final long key) {
    try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
      assertTrue(reader.moveTo(key));
      return reader.getDeweyID().toString();
    }
  }

  @Test
  void anOperationOnANodeTheRevisionLacksIsRefused() throws IOException {
    afterCommit(ARRAYS, writer -> {
      writer.moveTo(3);
      writer.remove();
    }, (session, recorded) -> {
      recorded.get(0).getAsJsonObject().getAsJsonObject("delete").addProperty("nodeKey", 99);
      assertThrows(IllegalStateException.class, () -> serializer(session).netOperations(recorded));
    });
  }

  /** A rename carries no value to compare, and is refused for an absent node all the same. */
  @Test
  void aRenameOfANodeTheRevisionLacksIsRefused() throws IOException {
    afterCommit("{\"a\":1}", writer -> {
      writer.moveTo(2);
      writer.setObjectKeyName("b");
    }, (session, recorded) -> {
      final var update = recorded.get(0).getAsJsonObject().getAsJsonObject("update");
      assertEquals("b", update.get("name").getAsString());
      assertTrue(!update.has("type"), "a rename carries no value: " + update);
      update.addProperty("nodeKey", 99);
      assertThrows(IllegalStateException.class, () -> serializer(session).netOperations(recorded));
    });
  }
}
