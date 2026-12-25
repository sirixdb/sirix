package io.sirix.service.validtime;

import static io.sirix.service.validtime.JsonSplitExample.expand;
import static io.sirix.service.validtime.JsonSplitExample.portion;
import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.google.gson.JsonObject;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The diff column of the examples, the diff applied to the old revision, and the history of the
 * pieces.
 */
@Verifies("VTP-304")
final class ValidTimeSplitDiffTest {

  @TempDir
  Path directory;

  static List<JsonSplitExample> examples() {
    return JsonSplitExample.all();
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("examples")
  void theDiffHasTheEntriesOfTheExample(final JsonSplitExample example) {
    try (JsonRecords records = store(example, HashType.ROLLING)) {
      example.run(records.wtx);
      records.wtx.commit();
      final List<String> entries = new ArrayList<>();
      diffs(records).forEach(diff -> entries.add(summary(diff)));
      assertEquals(example.diff(), entries);
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("examples")
  void theDiffTurnsTheOldRevisionIntoTheNewOne(final JsonSplitExample example) {
    try (JsonRecords records = store(example, HashType.NONE)) {
      example.run(records.wtx);
      records.wtx.commit();
      assertDiffApplies(records);
    }
  }

  /**
   * The stored operations name the same changes as the comparison, apart from what an insert
   * contains.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("examples")
  void theStoredOperationsNameTheSameChanges(final JsonSplitExample example) {
    try (JsonRecords records = store(example, HashType.ROLLING)) {
      if (example.run(records.wtx).getRecords().isEmpty()) {
        return;
      }
      records.wtx.commit();
      try (JsonNodeReadOnlyTrx rtx = records.session.beginNodeReadOnlyTrx(2)) {
        final Set<String> stored = new HashSet<>();
        for (final JsonObject operation : rtx.getUpdateOperations()) {
          if (!isInsideAnInsertedRecord(rtx, operation)) {
            stored.add(summary(StoredJson.parse(operation.toString())));
          }
        }
        final Set<String> expected = new HashSet<>();
        for (final String entry : example.diff()) {
          final String[] words = entry.split(" ");
          // The comparison joins the end of one record and the start of another one in its place.
          if (example.city() == null && words[0].equals("replace")) {
            expected.add("delete " + words[1]);
            expected.add("insert " + words[3]);
          } else {
            expected.add(entry);
          }
        }
        assertEquals(expected, stored);
      }
    }
  }

  private static boolean isInsideAnInsertedRecord(final JsonNodeReadOnlyTrx rtx, final JsonObject operation) {
    final JsonObject insert = operation.getAsJsonObject("insert");
    if (insert == null || !rtx.moveTo(insert.get("nodeKey").getAsLong())) {
      return false;
    }
    return rtx.moveToParent() && rtx.isObject() && rtx.getNodeKey() != 2;
  }

  /** A record in the middle of an array, the last one, and two that are neighbours. */
  @ParameterizedTest
  @EnumSource(HashType.class)
  void aDiffOfManyRecordsApplies(final HashType hashType) {
    final String record = "{'validFrom':'Jan','validTo':'Jul','city':'Berlin','x':[1,{'y':2}]}";
    try (JsonRecords records = new JsonRecords(directory.resolve("database"),
        expand("[0," + record + "," + record + ",{'l':[" + record + "]}," + record + "]"),
        builder -> builder.hashType(hashType))) {
      final Map<String, Long> keys = new HashMap<>();
      StoredJson.read(records.wtx, 1, "", keys);
      final long[] selected = {keys.get("/4"), keys.get("/1"), keys.get("/2"), keys.get("/3/l/0")};
      ValidTimeSplit.update(records.wtx, selected, 0, 4, portion("Mar", "Jun"), ValidTimeSplitPatch.forJson(expand(
          "[{'op':'replace','path':'/x','value':{'n':null}},{'op':'remove','path':'/city'},{'op':'add','path':'/z','value':1}]")));
      records.wtx.commit();
      assertDiffApplies(records);
    }
  }

  @Test
  void theHistoryOfTheChangedPieceContinuesAndANewPieceStartsWithTheSplit() {
    final JsonSplitExample middle = JsonSplitExample.all().get(1);
    try (JsonRecords records = new JsonRecords(directory.resolve("database"), expand("[" + middle.before() + "]"),
        builder -> builder.storeNodeHistory(true))) {
      middle.run(records.wtx);
      records.wtx.commit();
      try (JsonNodeReadOnlyTrx rtx = records.session.beginNodeReadOnlyTrx()) {
        assertEquals(List.of(1, 2), revisions(rtx, 5));
        assertEquals(List.of(1, 2), revisions(rtx, 6));
        assertEquals(List.of(1), revisions(rtx, 3));
        for (final long created : new long[] {7, 11, 12, 16}) {
          assertEquals(List.of(2), revisions(rtx, created));
          assertTrue(rtx.moveTo(created));
          assertEquals(2, rtx.getLastModifiedRevisionNumber());
        }
      }
      try (JsonNodeReadOnlyTrx rtx = records.session.beginNodeReadOnlyTrx(1)) {
        assertTrue(rtx.moveTo(2));
      }
    }
  }

  private static List<Integer> revisions(final JsonNodeReadOnlyTrx rtx, final long nodeKey) {
    return Arrays.stream(RecordRevisionsLookup.revisionsFor(rtx, nodeKey)).boxed().toList();
  }

  private JsonRecords store(final JsonSplitExample example, final HashType hashType) {
    return new JsonRecords(directory.resolve("database"), expand("[" + example.before() + "]"),
        builder -> builder.hashType(hashType).storeDiffs(true));
  }

  private static List<JsonNode> diffs(final JsonRecords records) {
    final int newest = records.session.getMostRecentRevisionNumber();
    if (newest == 1) {
      return List.of();
    }
    final List<JsonNode> diffs = new ArrayList<>();
    StoredJson.parse(new BasicJsonDiff("database").generateDiff(records.session, 1, newest))
              .get("diffs")
              .forEach(diffs::add);
    return diffs;
  }

  private static String summary(final JsonNode diff) {
    final String operation = diff.fieldNames().next();
    final JsonNode content = diff.get(operation);
    return operation.equals("replace")
        ? "replace " + content.get("oldNodeKey") + " by " + content.get("newNodeKey")
        : operation + " " + content.get("nodeKey");
  }

  private static void assertDiffApplies(final JsonRecords records) {
    try (JsonNodeReadOnlyTrx before = records.session.beginNodeReadOnlyTrx(1);
        JsonNodeReadOnlyTrx after = records.session.beginNodeReadOnlyTrx()) {
      final Map<Long, Node> nodes = new HashMap<>();
      final Node document = Node.read(before, 1, nodes);
      for (final JsonNode diff : diffs(records)) {
        final String operation = diff.fieldNames().next();
        apply(operation, diff.get(operation), nodes);
      }
      assertEquals(StoredJson.read(after, 1).toString(), document.toString());
    }
  }

  private static void apply(final String operation, final JsonNode diff, final Map<Long, Node> nodes) {
    switch (operation) {
      case "insert" -> {
        final Node anchor = node(nodes, diff, "insertPositionNodeKey");
        final Node inserted = Node.of(diff, anchor, nodes, diff.get("nodeKey").asLong());
        switch (diff.get("insertPosition").asText()) {
          case "asFirstChild" -> anchor.add(0, inserted);
          case "asLeftSibling" -> anchor.parent().add(anchor.position(), inserted);
          default -> anchor.parent().add(anchor.position() + 1, inserted);
        }
      }
      case "update" -> node(nodes, diff, "nodeKey").value = diff.get("value").toString();
      case "replace" -> {
        final Node replaced = node(nodes, diff, "oldNodeKey");
        final Node replacement = Node.of(diff, replaced, nodes, diff.get("newNodeKey").asLong());
        replaced.parent().add(replaced.position(), replacement);
        replaced.parent().children.remove(replaced);
      }
      default -> {
        final Node deleted = node(nodes, diff, "nodeKey");
        deleted.parent().children.remove(deleted);
      }
    }
  }

  /** The node that a field of an entry names; an entry names only nodes that exist. */
  private static Node node(final Map<Long, Node> nodes, final JsonNode diff, final String field) {
    return requireNonNull(nodes.get(diff.get(field).asLong()), field);
  }

  /** A plain tree of the old revision that the entries of a diff are applied to. */
  private static final class Node {
    private @Nullable Node parent;
    private @Nullable String name;
    /** The JSON text of a value without content, or the brackets of an object or an array. */
    private String value = "";
    private final List<Node> children = new ArrayList<>();

    static Node read(final JsonNodeReadOnlyTrx rtx, final long nodeKey, final Map<Long, Node> nodes) {
      rtx.moveTo(nodeKey);
      final Node node = new Node();
      nodes.put(nodeKey, node);
      node.name = rtx.getName() == null
          ? null
          : rtx.getName().getLocalName();
      if (rtx.isObject() || rtx.isArray()) {
        node.value = rtx.isObject()
            ? "{}"
            : "[]";
        for (final long child : StoredJson.childKeys(rtx, nodeKey)) {
          node.add(node.children.size(), read(rtx, child, nodes));
        }
      } else {
        node.value = StoredJson.read(rtx, nodeKey).toString();
      }
      return node;
    }

    /** The node of an entry; a member comes as an object that holds only it. */
    static Node of(final JsonNode diff, final Node anchor, final Map<Long, Node> nodes, final long nodeKey) {
      final boolean isMember =
          anchor.name != null && !diff.path("insertPosition").asText().equals("asFirstChild") || anchor.name == null
              && anchor.value.equals("{}") && diff.path("insertPosition").asText().equals("asFirstChild");
      final JsonNode data = diff.get("type").asText().equals("jsonFragment")
          ? StoredJson.parse(diff.get("data").asText())
          : diff.get("data");
      final Node node = new Node();
      if (isMember) {
        node.name = data.fieldNames().next();
        node.value = data.elements().next().toString();
      } else {
        node.value = data.toString();
      }
      nodes.put(nodeKey, node);
      return node;
    }

    void add(final int position, final Node child) {
      child.parent = this;
      children.add(position, child);
    }

    Node parent() {
      return requireNonNull(parent, "the root has no parent");
    }

    int position() {
      return parent().children.indexOf(this);
    }

    @Override
    public String toString() {
      if (children.isEmpty()) {
        return value;
      }
      final StringBuilder json = new StringBuilder();
      for (final Node child : children) {
        json.append(json.isEmpty()
            ? ""
            : ",");
        if (child.name != null) {
          json.append(TextNode.valueOf(child.name)).append(':');
        }
        json.append(child);
      }
      return value.charAt(0) + json.toString() + value.charAt(1);
    }
  }
}
