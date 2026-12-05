package io.sirix.service.json.serialize;

import com.google.gson.JsonObject;
import io.sirix.access.trx.node.HashType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/** REST-303/306/307: empty endpoints, depth, whole unchanged runs, and grouped leading context. */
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
}
