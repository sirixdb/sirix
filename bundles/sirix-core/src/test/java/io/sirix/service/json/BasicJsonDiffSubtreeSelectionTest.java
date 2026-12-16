package io.sirix.service.json;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.SirixDeweyID;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-208: the subtree and depth selectors of the flat diff. With a start node, the diff holds
 * exactly the changes inside that node's subtree at most {@code maxDepth} levels below it, the
 * start node being level 0; without one the document node is the start, so the root value is level
 * 1. A start node that exists in one revision only contributes only its own insert or delete. The
 * computed diff and the one served from the revision's update operations must select the same
 * changes.
 */
final class BasicJsonDiffSubtreeSelectionTest {
  @TempDir
  Path directory;

  /** A chain of nested containers below the start node {@code s}, one change per level. */
  enum Shape {
    /** {@code [[[[[1]]]],0]}: {@code s} is the root array's first element. */
    ARRAYS,
    /** {@code {"a":{"b":{"c":{"d":{"e":1}}}},"z":0}}: {@code s} is the member {@code a}. */
    OBJECTS
  }

  /**
   * The start node, the depth below it and the key of every change inside its subtree, and the change
   * outside it. The start node and the outside change are children of the root value, so both are
   * level 2 below the document node.
   */
  private record Changes(long start, List<long[]> depthAndKey, long outside) {
    static final int START_LEVEL = 2;
  }

  static List<Arguments> shapesAndHashes() {
    final List<Arguments> cases = new ArrayList<>();
    for (final Shape shape : Shape.values()) {
      for (final HashType hash : new HashType[] {HashType.NONE, HashType.ROLLING}) {
        cases.add(Arguments.of(shape, hash));
      }
    }
    return cases;
  }

  /**
   * A depth cap below a start node keeps every change at most that many levels below it, also the
   * deepest allowed level, and no deeper one; computed and recorded diffs agree at every cap.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("shapesAndHashes")
  void aDepthCapBelowAStartNodeKeepsChangesUpToThatLevel(final Shape shape, final HashType hash) {
    try (var database = database()) {
      database.createResource(configuration(hash));
      try (var session = database.beginResourceSession("resource")) {
        final Changes changes = chain(session, shape);
        for (int cap = 1; cap <= 5; cap++) {
          final Set<String> expected = new TreeSet<>();
          for (final long[] change : changes.depthAndKey()) {
            if (change[0] <= cap) {
              expected.add(String.valueOf(change[1]));
            }
          }
          assertEquals(expected, keys(computed(session, 1, 2, changes.start(), cap)),
              shape + " computed, maxDepth " + cap);
          assertEquals(expected, keys(recorded(session, 2, changes.start(), cap)),
              shape + " recorded, maxDepth " + cap);
        }
      }
    }
  }

  /**
   * Without a start node the document node is the start: the root value is level 1, so a cap of
   * {@code n} keeps the changes at most {@code n} levels below the document node.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("shapesAndHashes")
  void aDepthCapWithoutAStartNodeCountsTheRootValueAsLevelOne(final Shape shape, final HashType hash) {
    try (var database = database()) {
      database.createResource(configuration(hash));
      try (var session = database.beginResourceSession("resource")) {
        final Changes changes = chain(session, shape);
        for (int cap = 1; cap <= 7; cap++) {
          final Set<String> expected = new TreeSet<>();
          for (final long[] change : changes.depthAndKey()) {
            if (change[0] + Changes.START_LEVEL <= cap) {
              expected.add(String.valueOf(change[1]));
            }
          }
          if (Changes.START_LEVEL <= cap) {
            expected.add(String.valueOf(changes.outside()));
          }
          assertEquals(expected, keys(computed(session, 1, 2, 0, cap)), shape + " computed, maxDepth " + cap);
          assertEquals(expected, keys(recorded(session, 2, 0, cap)), shape + " recorded, maxDepth " + cap);
        }
      }
    }
  }

  /**
   * A start node deleted in the new revision contributes only its own delete, one inserted in it only
   * its own insert, and one that exists in neither revision selects no change; the recorded update
   * operations select the same.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(value = HashType.class, names = {"NONE", "ROLLING"})
  void aStartNodeInOneRevisionOnlyContributesOnlyItsOwnInsertOrDelete(final HashType hash) {
    try (var database = database()) {
      database.createResource(configuration(hash));
      try (var session = database.beginResourceSession("resource")) {
        final long removed;
        final long added;
        try (var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[\"bar\",{\"k\":[1,2]}]"),
              JsonNodeTrx.Commit.NO);
          writer.commit();
          assertTrue(writer.moveToDocumentRoot());
          assertTrue(writer.moveToFirstChild());
          assertTrue(writer.moveToFirstChild());
          assertTrue(writer.moveToRightSibling());
          removed = writer.getNodeKey();
          writer.remove();
          writer.commit();
          assertTrue(writer.moveToDocumentRoot());
          assertTrue(writer.moveToFirstChild());
          assertTrue(writer.moveToFirstChild());
          writer.insertSubtreeAsRightSibling(JsonShredder.createStringReader("{\"q\":[3,4]}"), JsonNodeTrx.Commit.NO);
          added = writer.getNodeKey();
          writer.commit();
        }

        assertEquals(List.of("delete " + removed), changes(computed(session, 1, 2, removed, Long.MAX_VALUE)));
        assertEquals(List.of("delete " + removed),
            changes(recordedFromOldRevision(session, 2, removed, Long.MAX_VALUE)));

        assertEquals(List.of("insert " + added), changes(computed(session, 2, 3, added, Long.MAX_VALUE)));
        assertEquals(List.of("insert " + added), changes(recorded(session, 3, added, Long.MAX_VALUE)));

        assertEquals(List.of(), changes(computed(session, 1, 2, added, Long.MAX_VALUE)),
            "a start node in neither revision has an empty subtree in both");
      }
    }
  }

  private Database<JsonResourceSession> database() {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    return Databases.openJsonDatabase(path);
  }

  private static ResourceConfiguration configuration(final HashType hash) {
    return ResourceConfiguration.newBuilder("resource").hashKind(hash).useDeweyIDs(true).storeDiffs(true).build();
  }

  /**
   * Commits the chain and one revision that changes it at depths 1 to 4 below the start node and once
   * outside the start node's subtree.
   */
  private static Changes chain(final JsonResourceSession session, final Shape shape) {
    try (var writer = session.beginNodeTrx()) {
      final String document = shape == Shape.ARRAYS
          ? "[[[[[1]]]],0]"
          : "{\"a\":{\"b\":{\"c\":{\"d\":{\"e\":1}}}},\"z\":0}";
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
      writer.commit();
      // levels[i] is the key of the container i levels below the start node; levels[4] is the leaf.
      final long[] levels = new long[5];
      assertTrue(writer.moveToDocumentRoot());
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToFirstChild());
      for (int level = 0; level < levels.length; level++) {
        levels[level] = writer.getNodeKey();
        if (level < levels.length - 1) {
          assertTrue(writer.moveToFirstChild());
        }
      }
      assertTrue(writer.moveTo(levels[0]));
      assertTrue(writer.moveToRightSibling());
      final long outside = writer.getNodeKey();

      final List<long[]> changes = new ArrayList<>();
      for (int depth = 1; depth <= 3; depth++) {
        assertTrue(writer.moveTo(levels[depth - 1]));
        if (shape == Shape.ARRAYS) {
          writer.insertNumberValueAsFirstChild(10 + depth);
        } else {
          writer.insertObjectRecordAsFirstChild("x" + depth, new NumberValue(10 + depth));
        }
        changes.add(new long[] {depth, writer.getNodeKey()});
      }
      assertTrue(writer.moveTo(levels[4]));
      writer.setNumberValue(2);
      changes.add(new long[] {4, levels[4]});
      assertTrue(writer.moveTo(outside));
      writer.setNumberValue(1);
      writer.commit();
      return new Changes(levels[0], changes, outside);
    }
  }

  private static List<JsonObject> computed(final JsonResourceSession session, final int oldRevision,
      final int newRevision, final long start, final long maxDepth) {
    final JsonObject body = JsonParser
                                      .parseString(new BasicJsonDiff("db").generateDiff(session, oldRevision,
                                          newRevision, start, maxDepth, false))
                                      .getAsJsonObject();
    final List<JsonObject> operations = new ArrayList<>();
    for (final JsonElement operation : body.getAsJsonArray("diffs")) {
      operations.add(operation.getAsJsonObject());
    }
    return operations;
  }

  /**
   * The recorded update operations of {@code revision}, anchored at the start node in that revision.
   */
  private static List<JsonObject> recorded(final JsonResourceSession session, final int revision, final long start,
      final long maxDepth) {
    try (var reader = session.beginNodeReadOnlyTrx(revision)) {
      assertTrue(reader.moveTo(start));
      return reader.getUpdateOperationsInSubtreeOfNode(reader.getDeweyID(), maxDepth);
    }
  }

  /** The same, for a start node that only the revision before {@code revision} holds. */
  private static List<JsonObject> recordedFromOldRevision(final JsonResourceSession session, final int revision,
      final long start, final long maxDepth) {
    final SirixDeweyID anchor;
    try (var reader = session.beginNodeReadOnlyTrx(revision - 1)) {
      assertTrue(reader.moveTo(start));
      anchor = reader.getDeweyID();
    }
    try (var reader = session.beginNodeReadOnlyTrx(revision)) {
      return reader.getUpdateOperationsInSubtreeOfNode(anchor, maxDepth);
    }
  }

  /** Node keys of the operations, whatever their kind. */
  private static Set<String> keys(final List<JsonObject> operations) {
    final Set<String> keys = new TreeSet<>();
    for (final JsonObject operation : operations) {
      keys.add(String.valueOf(payload(operation).get("nodeKey").getAsLong()));
    }
    return keys;
  }

  /** Kind and node key of each operation, in order. */
  private static List<String> changes(final List<JsonObject> operations) {
    final List<String> changes = new ArrayList<>(operations.size());
    for (final JsonObject operation : operations) {
      final String kind = operation.keySet().iterator().next();
      changes.add(kind + " " + payload(operation).get("nodeKey").getAsLong());
    }
    return changes;
  }

  private static JsonObject payload(final JsonObject operation) {
    assertEquals(1, operation.size(), "one operation per entry: " + operation);
    return operation.entrySet().iterator().next().getValue().getAsJsonObject();
  }
}
