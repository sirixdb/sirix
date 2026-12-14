package io.sirix.diff;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.io.StorageType;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The differences a JSON diff reports must not depend on whether it takes the hash shortcut
 * ({@link DiffOptimized#HASHED}): a subtree whose root has the same key and the same ROLLING hash
 * in both revisions is skipped, so every change inside it must have changed that hash.
 *
 * <p>
 * A move keeps the node keys, and a parent's hash adds its children's hashes, which is commutative.
 * An edit therefore shows in the hashes only through the own hash of some record. Every own hash
 * covers the record's left sibling key and no right sibling key (TXN-909); before that, the own
 * hash of an array element that is a string, number, boolean or null covered no sibling key at all,
 * and moving such an element between two others, away from both ends of the array, changed no hash.
 */
final class JsonHashedDiffReorderTest {

  private static final String RESOURCE = "resource";

  private static final String SCALARS = "{\"keep\":\"x\",\"arr\":[\"a\",\"b\",\"c\",\"d\"],\"tail\":1}";

  @TempDir
  private Path directory;

  /** One reported difference; the unchanged verdicts SAME and SAMEHASH are not differences. */
  private record Difference(DiffType type, long newNodeKey, long oldNodeKey) {
  }

  private static final class Recorder implements DiffObserver {
    private final List<Difference> differences = new ArrayList<>();
    private int sameHashes;

    @Override
    public void diffListener(final DiffType diffType, final long newNodeKey, final long oldNodeKey,
        final DiffDepth depth) {
      if (diffType == DiffType.SAMEHASH) {
        sameHashes++;
      } else if (diffType != DiffType.SAME && diffType != DiffType.REPLACEDOLD) {
        differences.add(new Difference(diffType, newNodeKey, oldNodeKey));
      }
    }

    @Override
    public void diffDone() {
      // Nothing to release: the collected verdicts are read after the diff returns.
    }
  }

  // ------------------------------------------------------------------ the defect

  /** Trigger: [a,b,c,d] becomes [a,c,b,d]. Symptom: the hashed diff reports no difference. */
  @Test
  void hashedDiffReportsAnInteriorReorderOfAScalarArray() {
    assertHashedDiffEqualsFullDiff(SCALARS, writer -> moveAfter(writer, "arr", 1, 2));
  }

  /** The same with numbers, and with every scalar kind in one array. */
  @Test
  void hashedDiffReportsAnInteriorReorderOfNumbersAndMixedScalars() {
    assertHashedDiffEqualsFullDiff("{\"arr\":[1,2,3,4]}", writer -> moveAfter(writer, "arr", 1, 2));
    assertHashedDiffEqualsFullDiff("{\"arr\":[true,false,null,7,\"z\"]}", writer -> moveAfter(writer, "arr", 1, 3));
  }

  /**
   * The reorder sits inside a subtree that is otherwise unchanged while another part of the document
   * changes. The document's hash changes, the traversal reaches the array, finds its key and hash
   * unchanged and skips it: the unrelated update is reported, the reorder is not.
   */
  @Test
  void hashedDiffReportsAReorderInsideAnOtherwiseUnchangedSubtree() {
    assertHashedDiffEqualsFullDiff(SCALARS, writer -> {
      moveAfter(writer, "arr", 1, 2);
      field(writer, "tail");
      writer.setNumberValue(2);
    });
  }

  /** The public JSON diff ({@code jn:diff}, REST {@code /diff} without a recorded diff file). */
  @Test
  void publicJsonDiffReportsAnInteriorReorderOfAScalarArray() {
    try (final var database = database("public", HashType.ROLLING);
        final var session = database.beginResourceSession(RESOURCE)) {
      twoRevisions(session, SCALARS, writer -> moveAfter(writer, "arr", 1, 2));
      assertNotEquals(serialize(session, 1), serialize(session, 2), "the edit must change the document");
      final String diff = new BasicJsonDiff("database").generateDiff(session, 1, 2);
      assertFalse(diff.contains("\"diffs\":[]"), "the public diff of two different revisions is empty: " + diff);
    }
  }

  // ------------------------------------------------------------------ neighbouring cases that hold
  // today

  /**
   * The array's own hash covers its first and its last child key, so a reorder at either end is seen.
   */
  @Test
  void hashedDiffReportsAReorderAtEitherEndOfAScalarArray() {
    assertHashedDiffEqualsFullDiff(SCALARS, writer -> moveAfter(writer, "arr", 0, 1));
    assertHashedDiffEqualsFullDiff(SCALARS, writer -> moveAfter(writer, "arr", 3, 1));
  }

  /** A container's and an object member's own hash covers its left sibling key. */
  @Test
  void hashedDiffReportsAReorderOfContainersAndOfObjectMembers() {
    assertHashedDiffEqualsFullDiff("{\"arr\":[{\"i\":1},{\"i\":2},{\"i\":3},{\"i\":4}]}",
        writer -> moveAfter(writer, "arr", 1, 2));
    assertHashedDiffEqualsFullDiff("{\"o\":{\"p\":1,\"q\":2,\"r\":3,\"s\":4}}", writer -> moveAfter(writer, "o", 1, 2));
    assertHashedDiffEqualsFullDiff("{\"arr\":[\"a\",\"b\",{\"o\":1},\"d\",\"e\"]}",
        writer -> moveAfter(writer, "arr", 1, 2));
  }

  /** Every own hash covers the parent key, so a move to another parent at the same depth is seen. */
  @Test
  void hashedDiffReportsASameDepthMoveToAnotherParent() {
    assertHashedDiffEqualsFullDiff("{\"x\":[\"a\",\"b\",\"c\"],\"y\":[\"d\",\"e\",\"f\"]}", writer -> {
      final long moved = child(writer, "x", 1);
      child(writer, "y", 0);
      writer.moveSubtreeToRightSibling(moved);
    });
  }

  // ------------------------------------------------------------------ the left sibling key is enough

  private static final String MATRIX = "{\"keep\":\"x\",\"arr\":[\"a\",\"b\",\"c\",\"d\"],"
      + "\"objs\":[{\"i\":1},[2],{\"i\":3},[4]],\"obj\":{\"p\":1,\"q\":{\"z\":2},\"r\":[3],\"s\":null},"
      + "\"other\":[\"e\",true,7],\"spare\":{\"t\":1,\"u\":2,\"v\":3},\"tail\":1}";

  /**
   * Every edit that changes the order or the membership of a container, at its first, a middle and
   * its last position, for scalars, containers and object members: moves inside one parent and to
   * another parent, inserts, appends, removals and renames. No own hash covers a right sibling key,
   * so this is the evidence that the left sibling key alone shows each of them (TXN-909).
   */
  static Stream<Arguments> editMatrix() {
    final List<Arguments> edits = new ArrayList<>();
    for (final String container : new String[] {"arr", "objs", "obj"}) {
      for (int from = 0; from < 4; from++) {
        for (int to = 0; to < 4; to++) {
          if (from != to) {
            final int source = from;
            final int target = to;
            edits.add(edit("move " + container + "[" + from + "] to position " + to,
                writer -> moveTo(writer, container, source, container, target)));
          }
        }
      }
      for (int index = 0; index < 4; index++) {
        final int removed = index;
        edits.add(edit("remove " + container + "[" + index + "]", writer -> {
          child(writer, container, removed);
          writer.remove();
        }));
      }
    }
    for (int from = 0; from < 4; from += 3) {
      for (int to = 0; to < 4; to++) {
        final int source = from;
        final int target = to;
        edits.add(edit("move arr[" + from + "] to other[" + to + "]",
            writer -> moveTo(writer, "arr", source, "other", target)));
        edits.add(edit("move objs[" + from + "] to other[" + to + "]",
            writer -> moveTo(writer, "objs", source, "other", target)));
        edits.add(edit("move obj[" + from + "] to spare[" + to + "]",
            writer -> moveTo(writer, "obj", source, "spare", target)));
      }
    }
    edits.add(edit("insert a scalar first", writer -> {
      field(writer, "arr");
      writer.insertStringValueAsFirstChild("new");
    }));
    edits.add(edit("insert a scalar in the middle", writer -> {
      child(writer, "arr", 1);
      writer.insertNumberValueAsRightSibling(9);
    }));
    edits.add(edit("append a scalar", writer -> {
      field(writer, "arr");
      writer.insertNullValueAsLastChild();
    }));
    edits.add(edit("insert a container first", writer -> {
      field(writer, "objs");
      writer.insertObjectAsFirstChild();
    }));
    edits.add(edit("insert a container in the middle", writer -> {
      child(writer, "objs", 2);
      writer.insertArrayAsLeftSibling();
    }));
    edits.add(edit("append a container", writer -> {
      field(writer, "objs");
      writer.insertArrayAsLastChild();
    }));
    edits.add(edit("insert a member first", writer -> {
      field(writer, "obj");
      writer.insertObjectRecordAsFirstChild("new", new StringValue("v"));
    }));
    edits.add(edit("insert a member in the middle", writer -> {
      child(writer, "obj", 1);
      writer.insertObjectRecordAsRightSibling("new", new StringValue("v"));
    }));
    edits.add(edit("append a member", writer -> {
      field(writer, "obj");
      writer.insertObjectRecordAsLastChild("new", new StringValue("v"));
    }));
    for (int index = 0; index < 4; index++) {
      final int renamed = index;
      edits.add(edit("rename obj[" + index + "]", writer -> {
        child(writer, "obj", renamed);
        writer.setObjectKeyName("renamed");
      }));
    }
    edits.add(edit("swap the ends of an array and move both back", writer -> {
      moveTo(writer, "arr", 0, "arr", 3);
      moveTo(writer, "arr", 3, "arr", 0);
      moveTo(writer, "arr", 1, "arr", 2);
    }));
    return edits.stream();
  }

  private static Arguments edit(final String name, final Consumer<JsonNodeTrx> edit) {
    return Arguments.of(name, edit);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("editMatrix")
  void hashedDiffReportsEveryEditOfTheMatrix(final String name, final Consumer<JsonNodeTrx> edit) {
    assertHashedDiffEqualsFullDiff(MATRIX, edit);
  }

  /**
   * An array's own hash covers its first and last child key: an append changes it, no sibling does.
   */
  @Test
  void anAppendLeavesTheHashOfThePreviousSiblingAsItIs() {
    try (final var database = database("append", HashType.ROLLING);
        final var session = database.beginResourceSession(RESOURCE)) {
      twoRevisions(session, MATRIX, writer -> {
        field(writer, "objs");
        writer.insertStringValueAsLastChild("appended");
        field(writer, "arr");
        writer.insertStringValueAsLastChild("appended");
        field(writer, "obj");
        writer.insertObjectRecordAsLastChild("appended", new StringValue("v"));
      });
      try (final var writer = session.beginNodeTrx();
          final var before = session.beginNodeReadOnlyTrx(1);
          final var after = session.beginNodeReadOnlyTrx(2)) {
        for (final String container : new String[] {"arr", "objs", "obj"}) {
          final long formerLast = child(writer, container, 3);
          assertTrue(before.moveTo(formerLast));
          assertTrue(after.moveTo(formerLast));
          assertTrue(after.hasRightSibling(), "the append must have given " + container + "[3] a right sibling");
          assertEquals(before.getHash(), after.getHash(),
              "the hash of " + container + "[3] must not depend on what is appended behind it");
          assertTrue(after.moveToParent());
          assertTrue(before.moveToParent());
          assertNotEquals(before.getHash(), after.getHash(), "the hash of " + container + " must show the append");
        }
      }
    }
  }

  /** The hash of the array and of every ancestor changes with the order of the array's elements. */
  @Test
  void interiorReorderOfAScalarArrayChangesTheHashOfTheArrayAndOfItsAncestors() {
    try (final var database = database("hashes", HashType.ROLLING);
        final var session = database.beginResourceSession(RESOURCE)) {
      twoRevisions(session, SCALARS, writer -> moveAfter(writer, "arr", 1, 2));
      assertNotEquals(serialize(session, 1), serialize(session, 2), "the edit must change the document");
      try (final var before = session.beginNodeReadOnlyTrx(1); final var after = session.beginNodeReadOnlyTrx(2)) {
        final long array = arrayKey(before);
        for (long key = array; key >= 0; key = before.getParentKey()) {
          assertTrue(before.moveTo(key));
          assertTrue(after.moveTo(key));
          assertNotEquals(before.getHash(), after.getHash(), "hash of node " + key + " (" + before.getKind()
              + ") is the same although the order of the array's elements changed");
        }
      }
    }
  }

  // ------------------------------------------------------------------ harness

  /**
   * Builds revision 1 from {@code document} and revision 2 with {@code edit}, on a ROLLING resource,
   * and requires the hashed diff to report exactly the differences of the full comparison.
   */
  private void assertHashedDiffEqualsFullDiff(final String document, final Consumer<JsonNodeTrx> edit) {
    try (final var database = database("db" + System.nanoTime(), HashType.ROLLING);
        final var session = database.beginResourceSession(RESOURCE)) {
      twoRevisions(session, document, edit);
      assertNotEquals(serialize(session, 1), serialize(session, 2), "the edit must change the document");
      final Recorder full = diff(session, DiffOptimized.NO);
      final Recorder hashed = diff(session, DiffOptimized.HASHED);
      assertFalse(full.differences.isEmpty(), "the full comparison must report the edit");
      assertEquals(0, full.sameHashes, "the full comparison must not take the hash shortcut");
      assertEquals(full.differences, hashed.differences,
          "the hashed diff must report the differences of the full comparison (it skipped " + hashed.sameHashes
              + " subtree(s) as SAMEHASH) for " + serialize(session, 1) + " -> " + serialize(session, 2));
    }
  }

  private static Recorder diff(final JsonResourceSession session, final DiffOptimized optimized) {
    final Recorder recorder = new Recorder();
    DiffFactory.invokeJsonDiff(new DiffFactory.Builder<JsonNodeReadOnlyTrx, JsonNodeTrx>(session, 2, 1, optimized,
        Set.of(recorder)).skipSubtrees(true));
    return recorder;
  }

  private static void twoRevisions(final JsonResourceSession session, final String document,
      final Consumer<JsonNodeTrx> edit) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
      writer.commit();
      edit.accept(writer);
      writer.commit();
    }
  }

  /**
   * Moves the {@code from}-th child (0-based) of the member {@code source} so that it becomes the
   * {@code to}-th child of the member {@code target}.
   */
  private static void moveTo(final JsonNodeTrx writer, final String source, final int from, final String target,
      final int to) {
    final long moved = child(writer, source, from);
    if (to == 0) {
      field(writer, target);
      writer.moveSubtreeToFirstChild(moved);
    } else {
      // The child that precedes the new position once the moved one has left its old place.
      child(writer, target, source.equals(target) && to - 1 >= from
          ? to
          : to - 1);
      writer.moveSubtreeToRightSibling(moved);
    }
  }

  /** Moves the {@code from}-th child (0-based) of {@code field} behind its {@code after}-th child. */
  private static void moveAfter(final JsonNodeTrx writer, final String field, final int from, final int after) {
    final long moved = child(writer, field, from);
    child(writer, field, after);
    writer.moveSubtreeToRightSibling(moved);
  }

  /** Positions the writer on the member {@code name} of the root object. */
  private static long field(final JsonNodeTrx writer, final String name) {
    assertTrue(writer.moveToDocumentRoot());
    assertTrue(writer.moveToFirstChild());
    assertTrue(writer.moveToFirstChild());
    while (writer.getName() == null || !name.equals(writer.getName().getLocalName())) {
      assertTrue(writer.moveToRightSibling(), "the root object must have the member " + name);
    }
    return writer.getNodeKey();
  }

  /** Positions the writer on the {@code index}-th child (0-based) of the root object's member. */
  private static long child(final JsonNodeTrx writer, final String name, final int index) {
    field(writer, name);
    assertTrue(writer.moveToFirstChild());
    for (int i = 0; i < index; i++) {
      assertTrue(writer.moveToRightSibling());
    }
    return writer.getNodeKey();
  }

  private static long arrayKey(final JsonNodeReadOnlyTrx reader) {
    assertTrue(reader.moveToDocumentRoot());
    assertTrue(reader.moveToFirstChild());
    assertTrue(reader.moveToFirstChild());
    while (reader.getName() == null || !"arr".equals(reader.getName().getLocalName())) {
      assertTrue(reader.moveToRightSibling());
    }
    return reader.getNodeKey();
  }

  private static String serialize(final JsonResourceSession session, final int revision) {
    final StringWriter out = new StringWriter();
    JsonSerializer.newBuilder(session, out, revision).build().call();
    return out.toString();
  }

  private Database<JsonResourceSession> database(final String name, final HashType hashType) {
    final Path path = directory.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final var database = Databases.openJsonDatabase(path);
    database.createResource(
        ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).hashKind(hashType).build());
    return database;
  }
}
