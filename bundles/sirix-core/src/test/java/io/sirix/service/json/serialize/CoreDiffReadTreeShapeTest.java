package io.sirix.service.json.serialize;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-301 to REST-309 where the aggregated tree is built and its records are serialized: counts
 * and sizes of nested mixed changes, the context root of a child range, runs and the depth cap at
 * their boundaries, inherited child lists, net-unchanged containers of an accumulated span, the old
 * side, refusals before any diff is computed, child-count recovery, sibling-order attribution and
 * the record shape against the plain read.
 */
@Isolated
final class CoreDiffReadTreeShapeTest extends CoreDiffReadFixture {
  private static final Pattern HASH = Pattern.compile("[0-9a-f]{16}");
  private static final String[] OLD_SIDE =
      {"oldType", "oldName", "oldValue", "oldParentKey", "oldLeftSiblingKey", "replaces", "replacedBy"};

  /** The computed and the recorded (or accumulated) response of one request. */
  private record Sources(CoreDiffRead.Response computed, CoreDiffRead.Response recorded) {
  }

  /** REST-308: both sources answer one request byte for byte alike. */
  private Sources sources(final String resource, final int oldRevision, final int newRevision,
      final CoreDiffRead.Request request) throws Exception {
    final CoreDiffRead.Response computed = read(resource, oldRevision, newRevision, request.copy()).result();
    final CoreDiffRead.Response recorded = read(resource, oldRevision, newRevision,
        request.copy().steps(steps(resource, oldRevision, newRevision))).result();
    assertEquals(computed.body(), recorded.body(),
        "REST-308: sources differ for " + resource + " " + oldRevision + ".." + newRevision);
    return new Sources(computed, recorded);
  }

  // ---------------------------------------------------------------------------------------------
  // T1: counts and sizes of mixed changes below a nested container
  // ---------------------------------------------------------------------------------------------

  /**
   * REST-302/303/304/306: a nested array holds an update and a type-changing replacement, a sibling
   * array is deleted and another appended. The nested array is expanded with both entries below it,
   * every ancestor counts all four types (the replacement once, in {@code replaced}), and the deleted
   * and the inserted array are collapsed records whose whole subtrees count in {@code descs} and
   * {@code mods}.
   */
  @PlannedCoreDiffRead({"REST-302", "REST-303", "REST-304", "REST-306", "REST-308"})
  @Test
  void mixedChangesBelowANestedArrayAreCountedByTypeAtEveryAncestor() throws Exception {
    final int root = 0, array = 1, first = 2, second = 3, third = 4, string = 5, removed = 6, nine = 7, added = 8;
    final long[] keys = new long[9];
    history("mixed", HashType.ROLLING, true, "[[1,2,3],[4,5],9]", writer -> {
      keys[root] = at(writer);
      keys[array] = at(writer, 0);
      keys[first] = at(writer, 0, 0);
      keys[second] = at(writer, 0, 1);
      keys[third] = at(writer, 0, 2);
      keys[removed] = at(writer, 1);
      keys[nine] = at(writer, 2);
      at(writer, 0, 0);
      writer.setNumberValue(10);
      at(writer, 0, 1);
      writer.remove();
      at(writer, 0, 0);
      writer.insertStringValueAsRightSibling("x");
      keys[string] = writer.getNodeKey();
      at(writer, 1);
      writer.remove();
      at(writer, 1);
      writer.insertArrayAsRightSibling();
      keys[added] = writer.getNodeKey();
      writer.insertNumberValueAsFirstChild(6);
      writer.insertNumberValueAsRightSibling(7);
      writer.insertNumberValueAsRightSibling(8);
      writer.commit();
    });
    final JsonObject response = sources("mixed", 1, 2, new CoreDiffRead.Request()).computed().json();
    final int deleted = subtreeSize("mixed", 1, keys[removed]);
    final int inserted = subtreeSize("mixed", 2, keys[added]);
    assertEquals(3, deleted);
    assertEquals(4, inserted);
    assertFields(diff(response), "totalChanges", 4, "totalChangeCounts", counts(1, 1, 1, 1), "grouped", false);
    // Below the root: the deleted subtree and the replaced-old primitive are old records of the
    // aggregated
    // tree; the update counts 1, the replacement both sides, the insert and the delete their subtrees.
    assertFields(meta(response), "change", "unchanged", "collapsed", false, "changes", 4, "changeCounts",
        counts(1, 1, 1, 1), "size", subtreeSize("mixed", 2, keys[root]), "oldSize", subtreeSize("mixed", 1, keys[root]),
        "descs", subtreeSize("mixed", 2, keys[root]) - 1 + deleted + 1, "mods", 1 + 2 + deleted + inserted, "exact",
        true);
    final List<JsonObject> top = children(response);
    assertEquals(List.of(keys[array], keys[removed], keys[nine], keys[added]), keys(top));
    assertEquals(List.of("unchanged", "deleted", "unchanged", "inserted"), changes(top));

    final JsonObject nested = top.get(0);
    assertFields(meta(nested), "collapsed", false, "changes", 2, "changeCounts", counts(0, 1, 0, 1), "size",
        subtreeSize("mixed", 2, keys[array]), "oldSize", subtreeSize("mixed", 1, keys[array]), "descs",
        subtreeSize("mixed", 2, keys[array]) - 1 + 1, "mods", 3, "childCount", 3, "oldChildCount", 3);
    assertAbsent(meta(nested), "groupedChanges");
    final List<JsonObject> inner = children(nested);
    assertEquals(List.of(keys[first], keys[second], keys[string], keys[third]), keys(inner));
    assertEquals(List.of("updated", "replaced-old", "replaced-new", "unchanged"), changes(inner));
    assertFields(inner.get(0), "value", 10);
    assertFields(meta(inner.get(0)), "oldValue", 1, "changes", 0);
    assertFields(inner.get(1), "value", 2);
    assertFields(meta(inner.get(1)), "replacedBy", keys[string], "oldValue", 2, "oldParentKey", keys[array],
        "oldLeftSiblingKey", keys[first], "oldSize", 1);
    assertFields(inner.get(2), "value", "x");
    assertFields(meta(inner.get(2)), "replaces", keys[second], "oldType", "NUMBER_VALUE", "oldValue", 2, "size", 1);
    assertFields(inner.get(3), "value", 3);

    final JsonObject ghost = top.get(1);
    assertFields(meta(ghost), "collapsed", true, "changes", 0, "changeCounts", counts(0, 0, 0, 0), "oldSize", deleted,
        "descs", deleted - 1, "mods", deleted - 1, "exact", true);
    assertAbsent(meta(ghost), "size", "groupedChanges");
    assertEquals(new JsonArray(), ghost.get("value"));
    final JsonObject fresh = top.get(3);
    assertFields(meta(fresh), "collapsed", true, "changes", 0, "changeCounts", counts(0, 0, 0, 0), "size", inserted,
        "descs", inserted - 1, "mods", inserted - 1, "exact", true);
    assertAbsent(meta(fresh), "oldSize", "groupedChanges");
    assertEquals(new JsonArray(), fresh.get("value"));
  }

  // ---------------------------------------------------------------------------------------------
  // T2: the context root of a child range
  // ---------------------------------------------------------------------------------------------

  /**
   * REST-307: a child range over every child of a retained root returns exactly the child records of
   * the unscoped read, a ghost included, and its context root sums the sizes of its members: one plus
   * their new sizes, one plus their old sizes, the records below in the aggregated tree and the
   * changed ones among them.
   */
  @PlannedCoreDiffRead({"REST-304", "REST-307", "REST-308"})
  @Test
  void aContextRootSumsItsMembersAndTheyKeepTheirUnscopedRecords() throws Exception {
    final int root = 0, first = 1, string = 2, kept = 3, last = 4;
    final long[] keys = new long[5];
    history("range", HashType.ROLLING, true, "[[1,2],\"x\",\"y\",[5,6]]", writer -> {
      keys[root] = at(writer);
      keys[first] = at(writer, 0);
      keys[string] = at(writer, 1);
      keys[kept] = at(writer, 2);
      keys[last] = at(writer, 3);
      at(writer, 3, 1);
      writer.remove();
      at(writer, 1);
      writer.remove();
      writer.commit();
    });
    final JsonObject whole = read("range", 1, 2, new CoreDiffRead.Request()).result().json();
    final JsonObject range =
        sources("range", 1, 2, new CoreDiffRead.Request().range(keys[first], false, keys[last], false)).computed()
                                                                                                       .json();
    final List<JsonObject> members = children(range);
    assertEquals(List.of(keys[first], keys[string], keys[kept], keys[last]), keys(members));
    assertEquals(List.of("unchanged", "deleted", "unchanged", "unchanged"), changes(members));
    assertEquals(children(whole), members, "every member keeps its record of the unscoped read");
    assertFields(diff(range), "childRange", childRange(keys[first], "new", keys[last], "new"), "totalChanges", 2,
        "totalChangeCounts", counts(0, 0, 2, 0), "grouped", false);
    final int newSize = 1 + subtreeSize("range", 2, keys[first]) + subtreeSize("range", 2, keys[kept])
        + subtreeSize("range", 2, keys[last]);
    final int oldSize = 1 + subtreeSize("range", 1, keys[first]) + subtreeSize("range", 1, keys[string])
        + subtreeSize("range", 1, keys[kept]) + subtreeSize("range", 1, keys[last]);
    assertEquals(7, newSize);
    assertEquals(9, oldSize);
    // Below: the first array and its two elements, the ghost, the kept string, the last array, its
    // remaining element and its deleted one; the two deletions are the changed records.
    assertFields(meta(range), "change", "unchanged", "collapsed", false, "changes", 2, "changeCounts",
        counts(0, 0, 2, 0), "size", newSize, "oldSize", oldSize, "descs", 8, "mods", 2, "exact", true);
    assertAbsent(meta(range), OLD_SIDE);
  }

  /**
   * REST-307: the context root of a range inside an inserted array and inside a deleted array is
   * {@code unchanged} with no old-side field, its counts cover the two inherited members only, its
   * size counts the members that exist in the new revision and its old size those in the old one.
   */
  @PlannedCoreDiffRead({"REST-304", "REST-307", "REST-308"})
  @Test
  void aNonRetainedContextRootIsUnchangedAndCountsItsRangeOnly() throws Exception {
    final long[] removed = new long[1];
    final long[] added = new long[1];
    history("context", HashType.ROLLING, true, "[[7,8,9],0]", writer -> {
      removed[0] = at(writer, 0);
      writer.remove();
      at(writer, 0);
      writer.insertArrayAsRightSibling();
      added[0] = writer.getNodeKey();
      writer.insertNumberValueAsFirstChild(10);
      writer.insertNumberValueAsRightSibling(20);
      writer.insertNumberValueAsRightSibling(30);
      writer.insertNumberValueAsRightSibling(40);
      writer.commit();
    });
    final List<Long> fresh = childList("context", 2, added[0]);
    final CoreDiffRead.Request insertedRange =
        new CoreDiffRead.Request().scope(added[0], false).range(fresh.get(1), false, fresh.get(2), false);
    final JsonObject inside = sources("context", 1, 2, insertedRange).computed().json();
    assertFields(meta(inside), "nodeKey", added[0], "change", "unchanged", "collapsed", false, "changes", 0,
        "changeCounts", counts(0, 0, 0, 0), "size", 3, "oldSize", 1, "descs", 2, "mods", 2, "childCount", 4);
    assertAbsent(meta(inside), OLD_SIDE);
    assertEquals(fresh.subList(1, 3), keys(children(inside)));
    assertEquals(List.of("inserted", "inserted"), changes(children(inside)));
    assertFields(diff(inside), "childRange", childRange(fresh.get(1), "new", fresh.get(2), "new"), "totalChanges", 0,
        "totalChangeCounts", counts(0, 0, 0, 0));

    final List<Long> gone = childList("context", 1, removed[0]);
    final CoreDiffRead.Request deletedRange =
        new CoreDiffRead.Request().scope(removed[0], true).range(gone.get(0), true, gone.get(1), true);
    final JsonObject ghost = sources("context", 1, 2, deletedRange).computed().json();
    assertFields(meta(ghost), "nodeKey", removed[0], "change", "unchanged", "collapsed", false, "changes", 0,
        "changeCounts", counts(0, 0, 0, 0), "size", 1, "oldSize", 3, "descs", 2, "mods", 2, "childCount", 3);
    assertAbsent(meta(ghost), OLD_SIDE);
    assertEquals(gone.subList(0, 2), keys(children(ghost)));
    assertEquals(List.of("deleted", "deleted"), changes(children(ghost)));
    assertFields(diff(ghost), "childRange", childRange(gone.get(0), "old", gone.get(1), "old"), "totalChanges", 0);
  }

  // ---------------------------------------------------------------------------------------------
  // T3: runs and the depth cap at their boundaries
  // ---------------------------------------------------------------------------------------------

  /**
   * REST-306: only more than {@code runMin} consecutive unchanged siblings form a run. Eight
   * unchanged children of an unchanged root, and eight unchanged children after an update, stay eight
   * records.
   */
  @PlannedCoreDiffRead({"REST-303", "REST-306", "REST-308"})
  @Test
  void exactlyRunMinUnchangedSiblingsStayRecords() throws Exception {
    for (final HashType hash : new HashType[] {HashType.NONE, HashType.ROLLING}) {
      final String eight = "eight" + hash.name();
      history(eight, hash, true, "[0,1,2,3,4,5,6,7]", writer -> writer.commit());
      final long root = childList(eight, 1, 0).get(0);
      final JsonObject unchanged = sources(eight, 1, 2, new CoreDiffRead.Request()).computed().json();
      assertFields(diff(unchanged), "totalChanges", 0, "grouped", false);
      assertFields(meta(unchanged), "collapsed", false, "changes", 0);
      assertNodeRecords(children(unchanged), childList(eight, 2, root), Collections.nCopies(8, "unchanged"));

      final String ten = "ten" + hash.name();
      history(ten, hash, true, "[0,1,2,3,4,5,6,7,8,9]", writer -> {
        at(writer, 1);
        writer.setNumberValue(11);
        writer.commit();
      });
      final long tenRoot = childList(ten, 1, 0).get(0);
      final JsonObject updated = sources(ten, 1, 2, new CoreDiffRead.Request()).computed().json();
      assertFields(diff(updated), "totalChanges", 1, "totalChangeCounts", counts(0, 1, 0, 0), "grouped", false);
      final List<String> expected = new ArrayList<>(List.of("unchanged", "updated"));
      expected.addAll(Collections.nCopies(8, "unchanged"));
      assertNodeRecords(children(updated), childList(ten, 2, tenRoot), expected);
    }
  }

  /**
   * REST-306: with {@code maxLevel=1} the response is the root record alone, collapsed because it has
   * children, and a collapsed record without changes carries no {@code groupedChanges}.
   */
  @PlannedCoreDiffRead({"REST-301", "REST-303", "REST-306", "REST-308"})
  @Test
  void maxLevelOneReturnsTheCollapsedRootAlone() throws Exception {
    for (final HashType hash : new HashType[] {HashType.NONE, HashType.ROLLING}) {
      final String resource = "capped" + hash.name();
      history(resource, hash, true, "[0,1,2,3,4,5,6,7,8]", writer -> writer.commit());
      final JsonObject response = sources(resource, 1, 2, new CoreDiffRead.Request().maxLevel(1)).computed().json();
      assertFields(meta(response), "kind", "node", "change", "unchanged", "collapsed", true, "changes", 0, "childCount",
          9, "oldChildCount", 9);
      assertAbsent(meta(response), "groupedChanges");
      assertEquals(new JsonArray(), response.get("value"));
      assertFields(diff(response), "totalChanges", 0, "totalChangeCounts", counts(0, 0, 0, 0), "grouped", false);
    }
  }

  /**
   * REST-307: a child range of an unchanged root with more than {@code runMin} children returns
   * exactly the members of the range, below an unchanged context root, and echoes its bounds.
   */
  @PlannedCoreDiffRead({"REST-306", "REST-307", "REST-308"})
  @Test
  void aChildRangeOfAnUnchangedWideRootReturnsExactlyItsMembers() throws Exception {
    for (final HashType hash : new HashType[] {HashType.NONE, HashType.ROLLING}) {
      final String resource = "wide" + hash.name();
      history(resource, hash, true, "[0,1,2,3,4,5,6,7,8]", writer -> writer.commit());
      final long root = childList(resource, 1, 0).get(0);
      final List<Long> keys = childList(resource, 1, root);
      final JsonObject response =
          sources(resource, 1, 2, new CoreDiffRead.Request().range(keys.get(2), false, keys.get(4), false)).computed()
                                                                                                           .json();
      assertNodeRecords(children(response), keys.subList(2, 5), Collections.nCopies(3, "unchanged"));
      // One plus the three members on each side, with or without stored counts.
      assertFields(meta(response), "change", "unchanged", "collapsed", false, "changes", 0, "size", 4, "oldSize", 4,
          "descs", 3, "mods", 0, "childCount", 9, "oldChildCount", 9);
      assertFields(diff(response), "childRange", childRange(keys.get(2), "new", keys.get(4), "new"), "totalChanges", 0,
          "grouped", false);
    }
  }

  private static void assertNodeRecords(final List<JsonObject> records, final List<Long> keys,
      final List<String> changes) {
    assertEquals(keys, keys(records));
    assertEquals(changes, changes(records));
    for (final JsonObject record : records) {
      assertFields(meta(record), "kind", "node", "changes", 0);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // T4: inherited child lists
  // ---------------------------------------------------------------------------------------------

  /**
   * REST-309 clause 7 with REST-303/304/307: an inserted and a deleted array of nine primitives, each
   * read by its own key with the default {@code runMin}, list all nine inherited children as records,
   * not a run, and a child range restricts them to the range. The scope root's {@code childCount} is
   * exact, and the length its own list walk obtained is reused: no position is read to recover it.
   */
  @PlannedCoreDiffRead({"REST-303", "REST-304", "REST-307", "REST-308", "REST-309"})
  @Test
  void inheritedChildListsAreRecordsAndReuseTheirWalkedLength() throws Exception {
    for (final boolean storeChildCount : new boolean[] {true, false}) {
      final String resource = "inherited" + storeChildCount;
      final long[] removed = new long[1];
      final long[] added = new long[1];
      history(resource, HashType.NONE, storeChildCount, "[[0,1,2,3,4,5,6,7,8],0]", writer -> {
        removed[0] = at(writer, 0);
        writer.remove();
        at(writer, 0);
        writer.insertArrayAsRightSibling();
        added[0] = writer.getNodeKey();
        writer.insertNumberValueAsFirstChild(10);
        for (int value = 11; value <= 18; value++) {
          writer.insertNumberValueAsRightSibling(value);
        }
        writer.commit();
      });
      final List<Long> gone = childList(resource, 1, removed[0]);
      final List<Long> fresh = childList(resource, 2, added[0]);
      assertEquals(9, gone.size());
      assertEquals(9, fresh.size());

      final CoreDiffRead.Request insertedScope = new CoreDiffRead.Request().scope(added[0], false);
      final JsonObject inserted = assertInherited(resource, insertedScope, "inserted", "inserted", fresh, 10);
      assertFields(diff(inserted), "totalChanges", 1, "totalChangeCounts", counts(1, 0, 0, 0));
      final CoreDiffRead.Request deletedScope = new CoreDiffRead.Request().scope(removed[0], true);
      final JsonObject deleted = assertInherited(resource, deletedScope, "deleted", "deleted", gone, 0);
      assertFields(diff(deleted), "totalChanges", 1, "totalChangeCounts", counts(0, 0, 1, 0));

      final JsonObject insertedRange =
          assertInherited(resource, insertedScope.copy().range(fresh.get(3), false, fresh.get(5), false), "unchanged",
              "inserted", fresh.subList(3, 6), 13);
      assertFields(diff(insertedRange), "childRange", childRange(fresh.get(3), "new", fresh.get(5), "new"),
          "totalChanges", 0);
      final JsonObject deletedRange =
          assertInherited(resource, deletedScope.copy().range(gone.get(3), true, gone.get(5), true), "unchanged",
              "deleted", gone.subList(3, 6), 3);
      assertFields(diff(deletedRange), "childRange", childRange(gone.get(3), "old", gone.get(5), "old"), "totalChanges",
          0);
    }
  }

  private JsonObject assertInherited(final String resource, final CoreDiffRead.Request request, final String rootChange,
      final String change, final List<Long> keys, final int firstValue) throws Exception {
    final Sources read = sources(resource, 1, 2, request);
    final JsonObject response = read.computed().json();
    final String where = resource + " " + rootChange + " " + change;
    assertFields(meta(response), "change", rootChange, "collapsed", false, "changes", 0, "childCount", 9);
    final List<JsonObject> records = children(response);
    assertEquals(keys, keys(records), where);
    for (int index = 0; index < records.size(); index++) {
      assertFields(meta(records.get(index)), "kind", "node", "change", change, "changes", 0);
      assertFields(records.get(index), "value", firstValue + index);
    }
    for (final CoreDiffRead.Response source : List.of(read.computed(), read.recorded())) {
      assertEquals(Map.of(), source.work().of(CoreDiffRead.Purpose.CHILD_COUNT_RECOVERY),
          "REST-309 clause 3: the walked list's length is reused, " + where);
    }
    return response;
  }

  // ---------------------------------------------------------------------------------------------
  // T5: an accumulated span with a net-unchanged container
  // ---------------------------------------------------------------------------------------------

  /**
   * REST-302/303/308: over two commits one array's element is updated and restored while another
   * array keeps its update. Accumulated and computed alike, the net-unchanged array is one collapsed
   * record with no change below it, and the changed array is expanded with its update between four
   * and five unchanged records.
   */
  @PlannedCoreDiffRead({"REST-302", "REST-303", "REST-308"})
  @Test
  void aNetUnchangedArrayOfAnAccumulatedSpanCollapsesBesideAChangedOne() throws Exception {
    final long[] arrays = new long[2];
    history("span", HashType.NONE, true, "[[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19],[0,1,2,3,4,5,6,7,8,9]]",
        writer -> {
          arrays[0] = at(writer, 0);
          arrays[1] = at(writer, 1);
          at(writer, 0, 3);
          writer.setNumberValue(33);
          at(writer, 1, 4);
          writer.setNumberValue(44);
          writer.commit();
          at(writer, 0, 3);
          writer.setNumberValue(3);
          writer.commit();
        });
    final JsonObject response = sources("span", 1, 3, new CoreDiffRead.Request()).computed().json();
    assertFields(diff(response), "totalChanges", 1, "totalChangeCounts", counts(0, 1, 0, 0), "grouped", false);
    assertFields(meta(response), "collapsed", false, "changes", 1);
    final List<JsonObject> top = children(response);
    assertEquals(List.of(arrays[0], arrays[1]), keys(top));
    assertEquals(List.of("unchanged", "unchanged"), changes(top));
    final JsonObject restored = top.get(0);
    assertFields(meta(restored), "collapsed", true, "changes", 0, "changeCounts", counts(0, 0, 0, 0), "childCount", 20);
    assertAbsent(meta(restored), "groupedChanges");
    assertEquals(new JsonArray(), restored.get("value"));
    final JsonObject changed = top.get(1);
    assertFields(meta(changed), "collapsed", false, "changes", 1, "changeCounts", counts(0, 1, 0, 0));
    final List<String> expected = new ArrayList<>(Collections.nCopies(4, "unchanged"));
    expected.add("updated");
    expected.addAll(Collections.nCopies(5, "unchanged"));
    final List<JsonObject> elements = children(changed);
    assertEquals(childList("span", 3, arrays[1]), keys(elements));
    assertEquals(expected, changes(elements));
    for (final JsonObject element : elements) {
      assertFields(meta(element), "kind", "node");
    }
    assertFields(elements.get(4), "value", 44);
    assertFields(meta(elements.get(4)), "oldValue", 4);
  }

  // ---------------------------------------------------------------------------------------------
  // T6: old-side fields
  // ---------------------------------------------------------------------------------------------

  /**
   * REST-305: an updated record carries its old kind; an updated member also its old name, and an
   * updated primitive its old value. Unchanged records carry no old-side field.
   */
  @PlannedCoreDiffRead({"REST-304", "REST-305", "REST-308"})
  @Test
  void updatedRecordsCarryTheirOldKindNameAndValue() throws Exception {
    history("updates", HashType.NONE, true, "{\"num\":1,\"flag\":true,\"box\":{\"v\":0},\"arr\":[5]}", writer -> {
      at(writer, 0);
      writer.setNumberValue(2);
      at(writer, 1);
      writer.setObjectKeyName("on");
      at(writer, 2);
      writer.setObjectKeyName("crate");
      at(writer, 3, 0);
      writer.setNumberValue(6);
      writer.commit();
    });
    final JsonObject response = sources("updates", 1, 2, new CoreDiffRead.Request()).computed().json();
    assertFields(diff(response), "totalChanges", 4, "totalChangeCounts", counts(0, 4, 0, 0));
    final List<JsonObject> members = children(response);
    assertEquals(List.of("updated", "updated", "updated", "unchanged"), changes(members));
    assertFields(members.get(0), "key", "num", "value", 2);
    assertFields(meta(members.get(0)), "type", "OBJECT_NAMED_NUMBER", "oldType", "OBJECT_NAMED_NUMBER", "oldName",
        "num", "oldValue", 1);
    assertFields(members.get(1), "key", "on", "value", true);
    assertFields(meta(members.get(1)), "type", "OBJECT_NAMED_BOOLEAN", "oldType", "OBJECT_NAMED_BOOLEAN", "oldName",
        "flag", "oldValue", true);
    assertFields(members.get(2), "key", "crate");
    assertFields(meta(members.get(2)), "type", "OBJECT_NAMED_OBJECT", "oldType", "OBJECT_NAMED_OBJECT", "oldName",
        "box");
    assertAbsent(meta(members.get(2)), "oldValue");
    assertAbsent(meta(members.get(3)), OLD_SIDE);
    final List<JsonObject> elements = children(members.get(3));
    assertEquals(1, elements.size());
    assertFields(elements.get(0), "value", 6);
    assertFields(meta(elements.get(0)), "change", "updated", "type", "NUMBER_VALUE", "oldType", "NUMBER_VALUE",
        "oldValue", 5);
    assertAbsent(meta(elements.get(0)), "oldName");
  }

  /**
   * REST-305/307: a read scoped to either side of a replaced primitive reports the old side of the
   * pair: the new side its old kind and value, the old side its new partner, old parent and value.
   */
  @PlannedCoreDiffRead({"REST-305", "REST-307", "REST-308"})
  @Test
  void aScopedReplacementReportsTheOldSideOfItsPair() throws Exception {
    final long[] keys = new long[3];
    history("pair", HashType.NONE, true, "[1,2,3]", writer -> {
      keys[0] = at(writer);
      keys[1] = at(writer, 0);
      writer.remove();
      at(writer);
      writer.insertStringValueAsFirstChild("x");
      keys[2] = writer.getNodeKey();
      writer.commit();
    });
    final JsonObject fresh = sources("pair", 1, 2, new CoreDiffRead.Request().scope(keys[2], false)).computed().json();
    assertFields(fresh, "value", "x");
    assertFields(meta(fresh), "nodeKey", keys[2], "change", "replaced-new", "replaces", keys[1], "oldType",
        "NUMBER_VALUE", "oldValue", 1);
    assertFields(diff(fresh), "totalChanges", 1, "totalChangeCounts", counts(0, 0, 0, 1));
    final JsonObject ghost = sources("pair", 1, 2, new CoreDiffRead.Request().scope(keys[1], true)).computed().json();
    assertFields(ghost, "value", 1);
    assertFields(meta(ghost), "nodeKey", keys[1], "change", "replaced-old", "replacedBy", keys[2], "oldParentKey",
        keys[0], "oldValue", 1);
    assertAbsent(meta(ghost), "oldLeftSiblingKey");
    assertFields(diff(ghost), "totalChanges", 1, "totalChangeCounts", counts(0, 0, 0, 1));
  }

  /**
   * REST-304/305: without stored child counts, a deleted nested array still reports its exact child
   * count, its old parent and its old left sibling, and its old subtree size from the stored counts
   * the resource keeps by default (CONF-110); the lower bound of a resource without counts is
   * asserted by {@code CoreDiffReadConformanceTest} over all three configurations.
   */
  @PlannedCoreDiffRead({"REST-304", "REST-305", "REST-308"})
  @Test
  void aDeletedNestedArrayWithoutStoredChildCountsKeepsItsOldPosition() throws Exception {
    final long[] keys = new long[4];
    history("ghost", HashType.NONE, false, "[0,[1,2],3]", writer -> {
      keys[0] = at(writer);
      keys[1] = at(writer, 0);
      keys[2] = at(writer, 1);
      keys[3] = at(writer, 2);
      at(writer, 1);
      writer.remove();
      writer.commit();
    });
    final JsonObject response = sources("ghost", 1, 2, new CoreDiffRead.Request()).computed().json();
    final List<JsonObject> records = children(response);
    assertEquals(List.of(keys[1], keys[2], keys[3]), keys(records));
    assertEquals(List.of("unchanged", "deleted", "unchanged"), changes(records));
    assertFields(meta(records.get(1)), "collapsed", true, "childCount", 2, "oldParentKey", keys[0], "oldLeftSiblingKey",
        keys[1], "oldSize", subtreeSize("ghost", 1, keys[2]));
    assertAbsent(meta(records.get(1)), "oldValue", "size");
    assertEquals(new JsonArray(), records.get(1).get("value"));
  }

  // ---------------------------------------------------------------------------------------------
  // T7: refusals and the comparison event
  // ---------------------------------------------------------------------------------------------

  /** Requests REST-306 and REST-307 call malformed: a value out of range or a missing bound. */
  private static List<CoreDiffRead.Request> malformed() {
    return List.of(new CoreDiffRead.Request().scope(-1, false), new CoreDiffRead.Request().maxLevel(0),
        new CoreDiffRead.Request().budget(3), new CoreDiffRead.Request().runMin(-1),
        new CoreDiffRead.Request().range(1, false, -1, false), new CoreDiffRead.Request().range(-1, false, 1, false),
        new CoreDiffRead.Request().range(0, false, -1, false), new CoreDiffRead.Request().range(-1, false, 0, false));
  }

  private void updatedSingleton(final String resource) {
    history(resource, HashType.NONE, true, "[0]", writer -> {
      at(writer, 0);
      writer.setNumberValue(1);
      writer.commit();
    });
  }

  private CoreDiffRead.Attempt refused(final String resource, final int oldRevision, final int newRevision,
      final CoreDiffRead.Request request, final String what) throws Exception {
    final CoreDiffRead.Attempt rejected = attempt(resource, oldRevision, newRevision, request).result();
    assertInstanceOf(IllegalArgumentException.class, rejected.thrown(), what);
    assertEquals("", rejected.response().body(), what + ": a refusal emits no partial record");
    return rejected;
  }

  /**
   * REST-301: a malformed parameter of REST-306 or REST-307, a missing bound included, and a revision
   * pair out of order are refused before any diff is computed, so before any record is read, on both
   * sources.
   */
  @PlannedCoreDiffRead({"REST-301", "REST-306", "REST-307"})
  @Test
  void malformedParametersAreRefusedBeforeAnyRecordIsRead() throws Exception {
    updatedSingleton("limits");
    final List<CoreDiffRead.Request> requests = malformed();
    for (int index = 0; index < requests.size(); index++) {
      for (final boolean recorded : new boolean[] {false, true}) {
        final CoreDiffRead.Request request = requests.get(index).copy();
        if (recorded) {
          request.steps(steps("limits", 1, 2));
        }
        final String what = "malformed request " + index + (recorded
            ? " recorded"
            : " computed");
        assertEquals(0, refused("limits", 1, 2, request, what).response().work().reads(), what + " read records");
      }
    }
    for (final int[] revisions : new int[][] {{1, 1}, {2, 1}}) {
      final String what = "revisions " + revisions[0] + ".." + revisions[1];
      assertEquals(0,
          refused("limits", revisions[0], revisions[1], new CoreDiffRead.Request(), what).response().work().reads(),
          what + " read records");
    }
  }

  /**
   * REST-307: a bound that does not name a child of the scope root on its side is refused with no
   * body: the document node, the root itself, a grandchild, a retained child named on the old side
   * and a key that does not exist. A range over present children of the same root is accepted.
   */
  @PlannedCoreDiffRead({"REST-307", "REST-308"})
  @Test
  void aBoundThatNamesNoChildOnItsSideIsRefused() throws Exception {
    final long[] keys = new long[4];
    history("bounds", HashType.NONE, true, "[[0],1]", writer -> {
      keys[0] = at(writer);
      keys[1] = at(writer, 0);
      keys[2] = at(writer, 0, 0);
      keys[3] = at(writer, 1);
      writer.setNumberValue(2);
      writer.commit();
    });
    final long root = keys[0];
    final long child = keys[1];
    final long grandchild = keys[2];
    final long last = keys[3];
    final List<CoreDiffRead.Request> invalid = List.of(new CoreDiffRead.Request().range(0, false, 0, false),
        new CoreDiffRead.Request().range(child, false, 0, false),
        new CoreDiffRead.Request().range(0, false, last, false),
        new CoreDiffRead.Request().range(root, false, root, false),
        new CoreDiffRead.Request().range(grandchild, false, grandchild, false),
        new CoreDiffRead.Request().range(child, true, child, true),
        new CoreDiffRead.Request().range(child, false, 1_000_000, false));
    for (int index = 0; index < invalid.size(); index++) {
      for (final boolean recorded : new boolean[] {false, true}) {
        final CoreDiffRead.Request request = invalid.get(index).copy();
        if (recorded) {
          request.steps(steps("bounds", 1, 2));
        }
        refused("bounds", 1, 2, request, "bound " + index + (recorded
            ? " recorded"
            : " computed"));
      }
    }
    final JsonObject accepted =
        sources("bounds", 1, 2, new CoreDiffRead.Request().range(child, false, last, false)).computed().json();
    assertEquals(List.of(child, last), keys(children(accepted)));
    assertFields(diff(accepted), "childRange", childRange(child, "new", last, "new"), "totalChanges", 1);
  }

  /**
   * Pending maintainer decision (recommended): REST-301 with REST-307. The document node is never a
   * child, so a bound naming key 0 is malformed on its face and is refused before any diff is
   * computed: no record is read and no comparison starts.
   */
  @PlannedCoreDiffRead({"REST-301", "REST-307"})
  @Test
  void aBoundNamingTheDocumentNodeIsRefusedBeforeAnyDiffIsComputed() throws Exception {
    final long[] keys = new long[1];
    history("document", HashType.NONE, true, "[[0],1]", writer -> {
      keys[0] = at(writer, 1);
      writer.setNumberValue(2);
      writer.commit();
    });
    final List<CoreDiffRead.Request> invalid = List.of(new CoreDiffRead.Request().range(0, false, 0, false),
        new CoreDiffRead.Request().range(keys[0], false, 0, false),
        new CoreDiffRead.Request().range(0, false, keys[0], false));
    final List<String> measured = new ArrayList<>();
    for (int index = 0; index < invalid.size(); index++) {
      for (final boolean recorded : new boolean[] {false, true}) {
        final CoreDiffRead.Request request = invalid.get(index).copy();
        if (recorded) {
          request.steps(steps("document", 1, 2));
        }
        final String what = "bound " + index + (recorded
            ? " recorded"
            : " computed");
        final CoreDiffRead.Observed work = refused("document", 1, 2, request, what).response().work();
        measured.add(what + ": reads=" + work.reads() + " comparisons=" + work.comparisons());
      }
    }
    final List<String> expected = new ArrayList<>();
    for (int index = 0; index < invalid.size(); index++) {
      expected.add("bound " + index + " computed: reads=0 comparisons=0");
      expected.add("bound " + index + " recorded: reads=0 comparisons=0");
    }
    assertEquals(expected, measured, "a key-0 bound must be refused before any record read or comparison");
  }

  /**
   * Pending maintainer decision (recommended): the observer's comparison start is part of the
   * work-observation contract (REST-301 "before any diff is computed", REST-310's comparison seam).
   * An accepted computed read starts exactly one comparison, a recorded read none, and no refusal of
   * a malformed request starts one.
   */
  @PlannedCoreDiffRead({"REST-301", "REST-310"})
  @Test
  void onlyAnAcceptedComputedReadStartsAComparison() throws Exception {
    updatedSingleton("seam");
    final long root = childList("seam", 1, 0).get(0);
    for (final CoreDiffRead.Request computed : List.of(new CoreDiffRead.Request(),
        new CoreDiffRead.Request().scope(root, false))) {
      assertEquals(1, read("seam", 1, 2, computed).result().work().comparisons(), "an accepted computed read");
    }
    assertEquals(0,
        read("seam", 1, 2, new CoreDiffRead.Request().steps(steps("seam", 1, 2))).result().work().comparisons(),
        "a recorded read computes no comparison");
    final List<CoreDiffRead.Request> requests = malformed();
    for (int index = 0; index < requests.size(); index++) {
      final String what = "malformed request " + index;
      assertEquals(0, refused("seam", 1, 2, requests.get(index), what).response().work().comparisons(), what);
    }
    for (final int[] revisions : new int[][] {{1, 1}, {2, 1}}) {
      final String what = "revisions " + revisions[0] + ".." + revisions[1];
      assertEquals(0,
          refused("seam", revisions[0], revisions[1], new CoreDiffRead.Request(), what).response().work().comparisons(),
          what);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // T8: known-empty widths
  // ---------------------------------------------------------------------------------------------

  /**
   * REST-304/309 ({@code C = 0}): an empty array and an empty object report {@code childCount} and
   * {@code oldChildCount} 0 with or without stored counts. An empty list has no position to recover,
   * so no record is read for child-count recovery.
   */
  @PlannedCoreDiffRead({"REST-303", "REST-304", "REST-308", "REST-309"})
  @Test
  void emptyContainersNeedNoChildCountRecovery() throws Exception {
    for (final boolean storeChildCount : new boolean[] {true, false}) {
      final String resource = "empty" + storeChildCount;
      history(resource, HashType.NONE, storeChildCount, "[[],{},0]", writer -> {
        at(writer, 2);
        writer.setNumberValue(1);
        writer.commit();
      });
      final Sources read = sources(resource, 1, 2, new CoreDiffRead.Request());
      final JsonObject response = read.computed().json();
      assertFields(meta(response), "childCount", 3, "oldChildCount", 3, "changes", 1);
      final List<JsonObject> records = children(response);
      assertEquals(List.of("unchanged", "unchanged", "updated"), changes(records));
      for (final JsonObject empty : records.subList(0, 2)) {
        assertFields(meta(empty), "kind", "node", "collapsed", false, "childCount", 0, "oldChildCount", 0);
      }
      assertEquals(new JsonArray(), records.get(0).get("value"));
      assertEquals(new JsonObject(), records.get(1).get("value"));
      for (final CoreDiffRead.Response source : List.of(read.computed(), read.recorded())) {
        assertEquals(Map.of(), source.work().of(CoreDiffRead.Purpose.CHILD_COUNT_RECOVERY),
            resource + ": an empty list needs no recovery position");
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // T9: sibling-order attribution
  // ---------------------------------------------------------------------------------------------

  /**
   * {@code [[1,2],0]} with {@code 3} appended to the inner array. Returns the root and inner array.
   */
  private long[] appendedInner(final String resource) {
    final long[] keys = new long[2];
    history(resource, HashType.NONE, true, "[[1,2],0]", writer -> {
      keys[0] = at(writer);
      keys[1] = at(writer, 0);
      at(writer, 0, 1);
      writer.insertNumberValueAsRightSibling(3);
      writer.commit();
    });
    return keys;
  }

  private Set<Long> listOf(final String resource, final int revision, final long parent) {
    final Set<Long> keys = new LinkedHashSet<>();
    keys.add(parent);
    keys.addAll(childList(resource, revision, parent));
    return keys;
  }

  /**
   * REST-309 ({@code P}): for the recorded source, sibling-order positions are those of the retained
   * parents of structural candidates, the parent and its child list on each revision, and nowhere
   * else: the document node when the root value is replaced, and only the inner array when an element
   * is appended to it.
   */
  @PlannedCoreDiffRead({"REST-309"})
  @Test
  void recordedSiblingOrderWorkIsAttributedToTheParentsWhoseListsChanged() throws Exception {
    final long[] roots = new long[2];
    history("rootValue", HashType.NONE, true, "[1]", writer -> {
      roots[0] = at(writer);
      writer.remove();
      writer.moveToDocumentRoot();
      writer.insertObjectAsFirstChild();
      roots[1] = writer.getNodeKey();
      writer.commit();
    });
    final CoreDiffRead.Observed replaced =
        read("rootValue", 1, 2, new CoreDiffRead.Request().steps(steps("rootValue", 1, 2))).result().work();
    assertEquals(listOf("rootValue", 1, 0), replaced.of(1, CoreDiffRead.Purpose.SIBLING_ORDER).keySet());
    assertEquals(listOf("rootValue", 2, 0), replaced.of(2, CoreDiffRead.Purpose.SIBLING_ORDER).keySet());
    assertEquals(Set.of(0L, roots[0]), listOf("rootValue", 1, 0));
    assertEquals(Set.of(0L, roots[1]), listOf("rootValue", 2, 0));

    final long[] keys = appendedInner("inner");
    final CoreDiffRead.Response appended =
        read("inner", 1, 2, new CoreDiffRead.Request().steps(steps("inner", 1, 2))).result();
    assertFields(diff(appended.json()), "totalChanges", 1, "totalChangeCounts", counts(1, 0, 0, 0));
    for (final int revision : new int[] {1, 2}) {
      assertEquals(listOf("inner", revision, keys[1]),
          appended.work().of(revision, CoreDiffRead.Purpose.SIBLING_ORDER).keySet(), "revision " + revision);
    }
  }

  /**
   * Pending maintainer decision (recommended: classification, as implemented). Without order-covering
   * evidence, the computed source's endpoint comparison below the scope root serves classification:
   * sibling-order positions are only those of the scope root's ancestor list (REST-309 {@code P}).
   */
  @PlannedCoreDiffRead({"REST-309"})
  @Test
  void anEvidenceFreeComputedComparisonIsClassification() throws Exception {
    final long[] keys = appendedInner("free");
    final CoreDiffRead.Response scoped = read("free", 1, 2, new CoreDiffRead.Request().scope(keys[0], false)).result();
    assertFields(diff(scoped.json()), "totalChanges", 1, "totalChangeCounts", counts(1, 0, 0, 0));
    for (final int revision : new int[] {1, 2}) {
      assertEquals(listOf("free", revision, 0), scoped.work().of(revision, CoreDiffRead.Purpose.SIBLING_ORDER).keySet(),
          "revision " + revision);
      assertTrue(scoped.work()
                       .of(revision, CoreDiffRead.Purpose.CLASSIFICATION)
                       .keySet()
                       .containsAll(listOf("free", revision, keys[1])),
          "revision " + revision);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // T10: record shape
  // ---------------------------------------------------------------------------------------------

  /**
   * REST-301: every node record carries {@code hash} exactly where the plain read emits it for its
   * node in its own revision (the old one for a ghost), with the plain read's value.
   */
  @PlannedCoreDiffRead({"REST-301", "REST-303"})
  @Test
  void recordHashesAreExactlyThoseOfThePlainRead() throws Exception {
    for (final HashType hash : new HashType[] {HashType.NONE, HashType.ROLLING}) {
      final String resource = "hash" + hash.name();
      history(resource, hash, true, "[[1,2,3],{\"c\":true},\"s\",[4]]", writer -> {
        at(writer, 0, 0);
        writer.setNumberValue(10);
        at(writer, 0, 1);
        writer.remove();
        at(writer, 1);
        writer.insertObjectRecordAsLastChild("e", new NumberValue(5));
        at(writer, 2);
        writer.remove();
        at(writer, 1);
        writer.insertNumberValueAsRightSibling(7);
        writer.commit();
      });
      final JsonObject response = read(resource, 1, 2, new CoreDiffRead.Request()).result().json();
      assertFields(diff(response), "hashed", hash != HashType.NONE, "totalChangeCounts", counts(1, 1, 1, 1));
      final Map<Long, JsonElement> oldHashes = plainHashes(resource, 1);
      final Map<Long, JsonElement> newHashes = plainHashes(resource, 2);
      final List<JsonObject> records = new ArrayList<>();
      nodeRecords(response, records);
      int ghosts = 0;
      int unhashed = 0;
      for (final JsonObject record : records) {
        final String change = change(record);
        final boolean ghost = change.equals("deleted") || change.equals("replaced-old");
        ghosts += ghost
            ? 1
            : 0;
        final String where = resource + " " + change + " " + key(record);
        final JsonElement plain = (ghost
            ? oldHashes
            : newHashes).get(key(record));
        assertNotNull(plain, where + " is a node of the plain read");
        final JsonObject metadata = meta(record);
        assertEquals(plain, metadata.has("hash")
            ? metadata.get("hash")
            : JsonNull.INSTANCE, where);
        if (metadata.has("hash")) {
          assertTrue(HASH.matcher(metadata.get("hash").getAsString()).matches(), where + " hash " + metadata);
        } else {
          unhashed++;
        }
      }
      // Every record of a hashed resource carries a hash; the plain read omits it for most records of an
      // unhashed one, and the diff read must then omit it as well.
      if (hash == HashType.NONE) {
        assertTrue(unhashed > 0, resource + ": no record without a hash");
      } else {
        assertEquals(0, unhashed, resource + " records without a hash");
      }
      // The root, the expanded array and its three elements, the expanded object and its two members,
      // the replaced pair and the collapsed last array.
      assertEquals(11, records.size(), resource + " node records");
      assertEquals(2, ghosts, resource + " ghosts");
    }
  }

  /**
   * REST-303: an empty object as document root, an empty object as array element and a collapsed
   * object member serialize their value as the empty object, not as an array.
   */
  @PlannedCoreDiffRead({"REST-303"})
  @Test
  void emptyAndCollapsedObjectsSerializeAsTheEmptyObject() throws Exception {
    for (final HashType hash : new HashType[] {HashType.NONE, HashType.ROLLING}) {
      final String root = "objectRoot" + hash.name();
      history(root, hash, true, "{}", writer -> writer.commit());
      final JsonObject empty = read(root, 1, 2, new CoreDiffRead.Request()).result().json();
      assertFields(meta(empty), "type", "OBJECT", "collapsed", false);
      assertEquals(new JsonObject(), empty.get("value"));

      final String nested = "objects" + hash.name();
      history(nested, hash, true, "[{},{\"m\":{\"x\":1},\"n\":0}]", writer -> {
        at(writer, 1, 1);
        writer.setNumberValue(1);
        writer.commit();
      });
      final List<JsonObject> elements = children(read(nested, 1, 2, new CoreDiffRead.Request()).result().json());
      assertEquals(2, elements.size());
      assertFields(meta(elements.get(0)), "type", "OBJECT", "collapsed", false, "childCount", 0);
      assertEquals(new JsonObject(), elements.get(0).get("value"));
      final List<JsonObject> members = children(elements.get(1));
      assertEquals(List.of("unchanged", "updated"), changes(members));
      assertFields(members.get(0), "key", "m");
      assertFields(meta(members.get(0)), "type", "OBJECT_NAMED_OBJECT", "collapsed", true, "changes", 0);
      assertEquals(new JsonObject(), members.get(0).get("value"));
    }
  }

  private static void nodeRecords(final JsonObject record, final List<JsonObject> records) {
    if ("node".equals(meta(record).get("kind").getAsString())) {
      records.add(record);
    }
    for (final JsonObject child : children(record)) {
      nodeRecords(child, records);
    }
  }

  /**
   * The plain metadata read of one revision, by node key: its {@code hash}, or JSON null without one.
   */
  private Map<Long, JsonElement> plainHashes(final String resource, final int revision) {
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession(resource);
        var reader = session.beginNodeReadOnlyTrx(revision)) {
      assertTrue(reader.moveToDocumentRoot());
      final ByteArrayOutputStream output = new ByteArrayOutputStream();
      JsonSerializer.newBuilder(reader, output).withMetaData(true).withNodeKeyMetaData(true).build().call();
      final Map<Long, JsonElement> hashes = new HashMap<>();
      collectHashes(JsonParser.parseString(output.toString(StandardCharsets.UTF_8)), hashes);
      return hashes;
    }
  }

  private static void collectHashes(final JsonElement element, final Map<Long, JsonElement> hashes) {
    if (element.isJsonArray()) {
      for (final JsonElement child : element.getAsJsonArray()) {
        collectHashes(child, hashes);
      }
    } else if (element.isJsonObject()) {
      final JsonObject object = element.getAsJsonObject();
      final JsonElement metadata = object.get("metadata");
      if (metadata != null && metadata.isJsonObject() && metadata.getAsJsonObject().has("nodeKey")) {
        final JsonObject fields = metadata.getAsJsonObject();
        hashes.put(fields.get("nodeKey").getAsLong(), fields.has("hash")
            ? fields.get("hash")
            : JsonNull.INSTANCE);
      }
      for (final Map.Entry<String, JsonElement> member : object.entrySet()) {
        collectHashes(member.getValue(), hashes);
      }
    }
  }
}
