package io.sirix.service.json.serialize;

import com.google.gson.JsonObject;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * REST-303/306/307: empty endpoints, depth, whole unchanged runs, grouped leading context, and
 * range chunks of uneven size around container units, replacements and a changed scope root.
 */
@Isolated
final class CoreDiffReadEdgeTest extends CoreDiffReadFixture {
  @Test
  void emptyContainersAtTheCapAreNotCollapsed() throws Exception {
    for (final HashType hash : new HashType[] {HashType.NONE, HashType.ROLLING}) {
      for (final String initial : List.of("[]", "{}")) {
        final String resource = hash.name() + (initial.equals("[]")
            ? "array"
            : "object");
        history(resource, hash, true, initial, writer -> writer.commit());
        final JsonObject response = read(resource, 1, 2, new CoreDiffRead.Request().maxLevel(1)).result().json();
        assertFields(meta(response), "collapsed", false, "changes", 0, "childCount", 0, "oldChildCount", 0);
        assertFields(diff(response), "totalChanges", 0, "grouped", false);
        assertEquals(List.of(), children(response));
        final var invalid = attempt(resource, 1, 2, new CoreDiffRead.Request().range(0, false, 0, false)).result();
        assertInstanceOf(IllegalArgumentException.class, invalid.thrown());
        assertEquals("", invalid.response().body(), "a refused range must emit no partial record");
      }
    }
  }

  @Test
  void oneRunRepresentsTheWholeUnchangedChildList() throws Exception {
    for (final HashType hash : new HashType[] {HashType.NONE, HashType.ROLLING}) {
      final String resource = "run" + hash.name();
      history(resource, hash, true, "[0,1,2,3,4,5,6,7,8]", writer -> writer.commit());
      final long root = childList(resource, 1, 0).get(0);
      final List<Long> keys = childList(resource, 1, root);
      final JsonObject response = read(resource, 1, 2, new CoreDiffRead.Request()).result().json();
      assertFields(meta(response), "collapsed", false, "size", 10, "oldSize", 10, "descs", 9, "mods", 0);
      assertFields(diff(response), "totalChanges", 0, "grouped", false);
      assertEquals(1, children(response).size());
      final JsonObject run = children(response).get(0);
      assertFields(meta(run), "kind", "unchanged-run", "runLength", 9, "runFirstKey", keys.get(0), "runLastKey",
          keys.get(8), "runFirstSide", "new", "runLastSide", "new", "collapsed", true, "size", 9, "descs", 9, "mods", 0,
          "changes", 0);
    }
  }

  @Test
  void theScopeRootsOwnUpdateCountsOnceAndDeepAncestorsStayExpanded() throws Exception {
    final int depth = 40;
    final long[] leaf = new long[1];
    history("deep", HashType.ROLLING, true, "[".repeat(depth) + "0" + "]".repeat(depth), writer -> {
      leaf[0] = at(writer, new int[depth]);
      writer.setNumberValue(1);
      writer.commit();
    });
    JsonObject record = read("deep", 1, 2, new CoreDiffRead.Request()).result().json();
    assertFields(diff(record), "totalChanges", 1, "totalChangeCounts", counts(0, 1, 0, 0));
    for (int level = 0; level < depth; level++) {
      assertFields(meta(record), "collapsed", false, "change", "unchanged", "changes", 1, "changeCounts",
          counts(0, 1, 0, 0), "childCount", 1);
      assertEquals(1, children(record).size());
      record = children(record).get(0);
    }
    assertFields(record, "value", 1);
    assertFields(meta(record), "change", "updated", "oldValue", 0);
    for (final boolean old : new boolean[] {false, true}) {
      final JsonObject scoped = read("deep", 1, 2, new CoreDiffRead.Request().scope(leaf[0], old)).result().json();
      assertFields(diff(scoped), "totalChanges", 1, "totalChangeCounts", counts(0, 1, 0, 0));
      assertFields(meta(scoped), "changes", 0, "oldValue", 0);
    }
  }

  /**
   * REST-303/304: an update at every level of a deep document is one change record at its own depth,
   * and every container on the way stays expanded with the changes below it counted.
   */
  @Test
  void anUpdateAtEveryDepthIsReportedWhereItHappened() throws Exception {
    final int depth = 40;
    final StringBuilder json = new StringBuilder();
    for (int level = 0; level < depth; level++) {
      json.append('[').append(level).append(',');
    }
    json.append('[').append(depth).append(']').append("]".repeat(depth));
    history("levels", HashType.ROLLING, true, json.toString(), writer -> {
      for (int level = 0; level <= depth; level++) {
        final int[] path = new int[level + 1];
        Arrays.fill(path, 0, level, 1);
        at(writer, path);
        writer.setNumberValue(level + 100);
      }
      writer.commit();
    });
    JsonObject record = read("levels", 1, 2, new CoreDiffRead.Request()).result().json();
    assertFields(diff(record), "totalChanges", depth + 1, "totalChangeCounts", counts(0, depth + 1, 0, 0));
    for (int level = 0; level <= depth; level++) {
      final int below = depth + 1 - level;
      assertFields(meta(record), "collapsed", false, "change", "unchanged", "changes", below, "changeCounts",
          counts(0, below, 0, 0));
      final List<JsonObject> children = children(record);
      assertEquals(level < depth
          ? 2
          : 1, children.size(), "level " + level);
      assertFields(children.get(0), "value", level + 100);
      assertFields(meta(children.get(0)), "change", "updated", "oldValue", level);
      if (level < depth) {
        record = children.get(1);
      }
    }
  }

  @Test
  void emptyDocumentsAndReplacedRootValuesHaveEndpointCounts() throws Exception {
    final long[] oldRoot = new long[1];
    final long[] newRoot = new long[1];
    history("roots", HashType.ROLLING, true, "[]", writer -> {
      oldRoot[0] = at(writer);
      writer.remove();
      writer.commit();
      writer.commit();
      writer.moveToDocumentRoot();
      writer.insertNumberValueAsFirstChild(9);
      newRoot[0] = writer.getNodeKey();
      writer.commit();
    });
    final JsonObject removed = read("roots", 1, 2, new CoreDiffRead.Request()).result().json();
    assertFields(meta(removed), "change", "deleted", "nodeKey", oldRoot[0], "collapsed", false);
    assertFields(diff(removed), "totalChanges", 1, "totalChangeCounts", counts(0, 0, 1, 0));
    final JsonObject empty = read("roots", 2, 3, new CoreDiffRead.Request()).result().json();
    assertFields(diff(empty), "totalChanges", 0, "totalChangeCounts", counts(0, 0, 0, 0));
    assertEquals(List.of(), children(empty));
    final JsonObject added = read("roots", 3, 4, new CoreDiffRead.Request()).result().json();
    assertFields(added, "value", 9);
    assertFields(diff(added), "totalChanges", 1, "totalChangeCounts", counts(1, 0, 0, 0));
    final JsonObject replaced = read("roots", 1, 4, new CoreDiffRead.Request()).result().json();
    assertFields(replaced, "value", 9);
    assertFields(meta(replaced), "change", "replaced-new", "replaces", oldRoot[0]);
    assertFields(diff(replaced), "totalChanges", 1, "totalChangeCounts", counts(0, 0, 0, 1));
    final JsonObject ghost = read("roots", 1, 4, new CoreDiffRead.Request().scope(oldRoot[0], true)).result().json();
    assertFields(meta(ghost), "change", "replaced-old", "replacedBy", newRoot[0]);
    assertFields(diff(ghost), "totalChanges", 1, "totalChangeCounts", counts(0, 0, 0, 1));
  }

  @Test
  void groupingKeepsLeadingUnchangedContextAndPerTypeCountsWithoutHashes() throws Exception {
    final long[] keys = new long[10];
    history("groups", HashType.NONE, true, "[0,1,2,3,4,5,6,7,8,9]", writer -> {
      for (int index = 0; index < keys.length; index++) {
        keys[index] = at(writer, index);
        if (index >= 3)
          writer.setNumberValue(index + 10);
      }
      writer.commit();
    });
    final JsonObject response = read("groups", 1, 2, new CoreDiffRead.Request().budget(4)).result().json();
    assertFields(diff(response), "totalChanges", 7, "totalChangeCounts", counts(0, 7, 0, 0), "grouped", true);
    final List<JsonObject> records = children(response);
    assertEquals(5, records.size());
    for (int index = 0; index < 3; index++) {
      assertFields(records.get(index), "value", index);
      assertFields(meta(records.get(index)), "change", "unchanged");
    }
    assertFields(meta(records.get(3)), "kind", "group", "groupFirst", keys[3], "groupLast", keys[5], "changes", 3,
        "changeCounts", counts(0, 3, 0, 0), "size", 3, "mods", 3);
    assertFields(meta(records.get(4)), "kind", "group", "groupFirst", keys[6], "groupLast", keys[9], "changes", 4,
        "changeCounts", counts(0, 4, 0, 0), "size", 4, "mods", 4);
  }

  /**
   * REST-306 range grouping with {@code u = 3} units and {@code s = 4}: chunk 0 holds the container
   * unit alone and stays its own collapsed node record, chunk 1 holds both replacements as one group
   * from the first ghost to the last new side, and the trailing record stays outside every chunk.
   */
  @Test
  void anUnevenRangeSplitKeepsASingleContainerUnitAsItsOwnCollapsedRecord() throws Exception {
    for (final CountSetting setting : COUNT_SETTINGS) {
      assertUnevenRangeSplit("uneven" + setting.suffix(), setting);
    }
  }

  /**
   * REST-304 with CONF-110: sizes are exact whenever the resource stores descendant counts, also
   * without hashes. The same history as above on a hashless resource that stores counts reports exact
   * sizes, and the envelope's {@code hashed} flag still says that it has no hashes.
   */
  @Test
  void aHashlessResourceThatStoresCountsReportsExactSizes() throws Exception {
    final JsonObject response = assertUnevenRangeSplit("unevenCounted", new CountSetting(HashType.NONE, true));
    assertFields(diff(response), "hashed", false);
    assertFields(meta(response), "exact", true);
  }

  /**
   * The uneven split on a resource of one legal hash and count combination. The sizes come from the
   * fixture's own subtree walk where counts are stored, and are the records this response serializes
   * where they are not: the collapsed container unit stands for its two records with counts and for
   * itself alone without them.
   */
  private JsonObject assertUnevenRangeSplit(final String resource, final CountSetting setting) throws Exception {
    final long[] keys = new long[5];
    history(resource, setting, true, "[[0],1,2,3]", writer -> {
      keys[0] = at(writer, 0);
      keys[1] = at(writer, 1);
      keys[3] = at(writer, 3);
      replaceTwoAfterAnUpdatedContainer(writer, keys);
      writer.commit();
    });
    final boolean counts = setting.counts();
    final JsonObject response = read(resource, 1, 2, new CoreDiffRead.Request().budget(4)).result().json();
    assertFields(diff(response), "totalChanges", 3, "totalChangeCounts", counts(0, 1, 0, 2), "grouped", true);
    assertFields(meta(response), "change", "unchanged", "collapsed", false, "changes", 3, "exact", counts);
    if (counts) {
      final long root = childList(resource, 2, 0).get(0);
      assertFields(meta(response), "size", subtreeSize(resource, 2, root), "oldSize", subtreeSize(resource, 1, root));
    }
    final List<JsonObject> records = children(response);
    assertEquals(3, records.size());
    assertSingleContainerUnit(records.get(0), keys[0], counts, counts
        ? subtreeSize(resource, 2, keys[0])
        : 1);
    assertFields(meta(records.get(1)), "kind", "group", "collapsed", true, "groupFirst", keys[1], "groupFirstSide",
        "old", "groupLast", keys[4], "groupLastSide", "new", "groupedChanges", 2, "changes", 2, "changeCounts",
        counts(0, 0, 0, 2), "size", 4, "descs", 4, "mods", 4, "exact", counts);
    assertFields(records.get(2), "value", 3);
    assertFields(meta(records.get(2)), "kind", "node", "nodeKey", keys[3], "change", "unchanged", "collapsed", false);
    return response;
  }

  /**
   * REST-306: a renamed member is itself a change record, so the budget leaves {@code s = budget - 1}
   * for its chunks. At budget 4 one chunk takes all three units, from the container on its new side
   * to the last replacement; at budget 5 the split is the uneven one of the unscoped read.
   */
  @Test
  void aChangedScopeRootLeavesOneChangeRecordLessForItsChunks() throws Exception {
    for (final CountSetting setting : COUNT_SETTINGS) {
      final String resource = "renamed" + setting.suffix();
      final long[] keys = new long[5];
      final long[] member = new long[1];
      history(resource, setting, true, "{\"old\":[[0],1,2,3]}", writer -> {
        member[0] = at(writer, 0);
        writer.setObjectKeyName("new");
        keys[0] = at(writer, 0, 0);
        keys[1] = at(writer, 0, 1);
        keys[3] = at(writer, 0, 3);
        replaceTwoAfterAnUpdatedContainer(writer, keys, 0);
        writer.commit();
      });
      final boolean exact = setting.counts();
      final CoreDiffRead.Request scoped = new CoreDiffRead.Request().scope(member[0], false);
      final JsonObject tight = read(resource, 1, 2, scoped.copy().budget(4)).result().json();
      assertFields(diff(tight), "totalChanges", 4, "totalChangeCounts", counts(0, 2, 0, 2), "grouped", true);
      assertFields(meta(tight), "change", "updated", "oldName", "old", "collapsed", false, "changes", 3);
      assertAbsent(meta(tight), "groupedChanges");
      List<JsonObject> records = children(tight);
      assertEquals(2, records.size());
      assertFields(meta(records.get(0)), "kind", "group", "groupFirst", keys[0], "groupFirstSide", "new", "groupLast",
          keys[4], "groupLastSide", "new", "groupedChanges", 3, "changes", 3, "changeCounts", counts(0, 1, 0, 2));
      assertFields(meta(records.get(1)), "kind", "node", "nodeKey", keys[3], "change", "unchanged");
      final JsonObject wider = read(resource, 1, 2, scoped.copy().budget(5)).result().json();
      assertFields(diff(wider), "totalChanges", 4, "grouped", true);
      records = children(wider);
      assertEquals(3, records.size());
      assertSingleContainerUnit(records.get(0), keys[0], exact, exact
          ? subtreeSize(resource, 2, keys[0])
          : 1);
      assertFields(meta(records.get(1)), "kind", "group", "groupFirst", keys[1], "groupFirstSide", "old", "groupLast",
          keys[4], "groupLastSide", "new", "groupedChanges", 2, "changeCounts", counts(0, 0, 0, 2));
      assertFields(meta(records.get(2)), "kind", "node", "nodeKey", keys[3], "change", "unchanged");
    }
  }

  /**
   * In the array at {@code arrayPath}: updates the value inside the first element, a one-element
   * array, and replaces the second and third elements by two new strings. Records the new strings'
   * keys in {@code keys[2]} and {@code keys[4]}.
   */
  private static void replaceTwoAfterAnUpdatedContainer(final JsonNodeTrx writer, final long[] keys,
      final int... arrayPath) {
    final int[] inner = Arrays.copyOf(arrayPath, arrayPath.length + 2);
    at(writer, inner);
    writer.setNumberValue(9);
    final int[] element = Arrays.copyOf(arrayPath, arrayPath.length + 1);
    element[arrayPath.length] = 1;
    for (int removal = 0; removal < 2; removal++) {
      at(writer, element);
      writer.remove();
    }
    element[arrayPath.length] = 0;
    at(writer, element);
    writer.insertStringValueAsRightSibling("a");
    keys[2] = writer.getNodeKey();
    writer.insertStringValueAsRightSibling("b");
    keys[4] = writer.getNodeKey();
  }

  /** A chunk of one unit is that unit's node record, not expanded, carrying the entry it hides. */
  private static void assertSingleContainerUnit(final JsonObject record, final long key, final boolean exact,
      final long size) {
    assertFields(meta(record), "kind", "node", "nodeKey", key, "change", "unchanged", "collapsed", true, "changes", 1,
        "groupedChanges", 1, "changeCounts", counts(0, 1, 0, 0), "exact", exact, "size", size, "oldSize", size, "descs",
        size - 1);
    assertEquals(List.of(), children(record));
  }
}
