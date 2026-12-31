package io.sirix.service.json.serialize;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.counts.CountModel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-302 through REST-308 at the core boundary, without HTTP: the aggregated tree, its change
 * types, counts and old side, the depth cap, the change budget, the unchanged runs, the
 * side-qualified child ranges and the identical result of a composed and of a computed comparison.
 */
@Isolated
final class CoreDiffReadConformanceTest extends CoreDiffReadFixture {
  private static final int ROOT = 0, A = 1, B = 2, C = 3, X = 4, D = 5, F = 6, E = 7, G = 8;
  private static final Set<String> ENVELOPE = Set.of("format", "version", "database", "resource", "old-revision",
      "new-revision", "totalChanges", "totalChangeCounts", "grouped", "hashed");

  /** REST-302/303/305: a delete and an insert in one gap pair as a replacement by position. */
  @PlannedCoreDiffRead({"REST-301", "REST-302", "REST-303", "REST-304", "REST-305"})
  @Test
  void aGapPairsByPositionAndKeepsTheOldSide() throws Exception {
    final long[] old = new long[3];
    final long[] fresh = new long[1];
    final long[] root = new long[1];
    history("res", HashType.ROLLING, true, "[0,1,2]", writer -> {
      root[0] = at(writer);
      for (int index = 0; index < old.length; index++) {
        old[index] = at(writer, index);
      }
      at(writer, 0);
      writer.remove();
      at(writer);
      writer.insertNumberValueAsFirstChild(9);
      fresh[0] = writer.getNodeKey();
      writer.commit();
    });
    final JsonObject response = read("res", 1, 2, new CoreDiffRead.Request()).result().json();
    final List<JsonObject> records = children(response);
    assertEquals(List.of(old[0], fresh[0], old[1], old[2]), keys(records));
    assertEquals(List.of("replaced-old", "replaced-new", "unchanged", "unchanged"), changes(records));
    assertEquals(ENVELOPE, diff(response).keySet());
    assertFields(diff(response), "format", "sirix-diff-tree", "version", 1, "database", "db", "resource", "res",
        "old-revision", 1, "new-revision", 2, "totalChanges", 1, "totalChangeCounts", counts(0, 0, 0, 1), "grouped",
        false, "hashed", true);
    final JsonObject ghost = records.get(0);
    final JsonObject replacement = records.get(1);
    assertFields(ghost, "value", 0);
    assertFields(meta(ghost), "change", "replaced-old", "replacedBy", fresh[0], "oldValue", 0, "oldParentKey", root[0],
        "oldSize", 1, "changes", 0, "exact", true);
    assertAbsent(meta(ghost), "oldLeftSiblingKey", "size");
    assertFields(replacement, "value", 9);
    assertFields(meta(replacement), "change", "replaced-new", "replaces", old[0], "oldValue", 0, "oldType",
        meta(ghost).get("type").getAsString(), "size", 1, "descs", 0, "mods", 0);
    assertAbsent(meta(replacement), "oldSize");
    assertFields(meta(response), "change", "unchanged", "changes", 1, "changeCounts", counts(0, 0, 0, 1), "childCount",
        3, "oldChildCount", 3, "size", 4, "oldSize", 4, "descs", 4, "mods", 2, "exact", true);
    for (final JsonObject unchanged : records.subList(2, 4)) {
      assertFields(meta(unchanged), "change", "unchanged", "changes", 0);
      assertAbsent(meta(unchanged), "oldValue", "oldType", "oldParentKey", "oldLeftSiblingKey");
    }
  }

  /**
   * REST-306/307: {@code [u,a,b,c,d]} becomes {@code [u,b,c,d,a]} with {@code u}, {@code b} and
   * {@code c} updated. The moved key holds two of the six aggregated child records, so each group is
   * drilled by its own side pair and a key-only last bound would name the wrong record.
   */
  @PlannedCoreDiffRead({"REST-303", "REST-304", "REST-306", "REST-307"})
  @Test
  void aMovedKeyHoldsTwoRecordsAndEachGroupDrillsByItsOwnSides() throws Exception {
    final long[] keys = new long[5];
    history("res", HashType.ROLLING, true, "[\"u\",\"a\",\"b\",\"c\",\"d\"]", writer -> {
      for (int index = 0; index < keys.length; index++) {
        keys[index] = at(writer, index);
      }
      at(writer, 0);
      writer.setStringValue("U");
      at(writer, 2);
      writer.setStringValue("B");
      at(writer, 3);
      writer.setStringValue("C");
      at(writer, 4);
      writer.moveSubtreeToRightSibling(keys[1]);
      writer.commit();
    });
    final long u = keys[0];
    final long a = keys[1];
    final long b = keys[2];
    final long d = keys[4];
    final JsonObject whole = read("res", 1, 2, new CoreDiffRead.Request()).result().json();
    final List<JsonObject> records = children(whole);
    assertEquals(List.of(u, a, b, keys[3], d, a), keys(records));
    assertEquals(List.of("updated", "deleted", "updated", "updated", "unchanged", "inserted"), changes(records));
    assertFields(meta(records.get(1)), "oldValue", "a", "oldParentKey", key(whole), "oldLeftSiblingKey", u, "oldSize",
        1);
    assertAbsent(meta(records.get(5)), "oldValue", "oldSize", "oldParentKey");

    final JsonObject grouped = read("res", 1, 2, new CoreDiffRead.Request().budget(4)).result().json();
    assertFields(diff(grouped), "grouped", true, "totalChanges", 5, "totalChangeCounts", counts(1, 3, 1, 0));
    assertFields(meta(grouped), "change", "unchanged", "changes", 5, "changeCounts", counts(1, 3, 1, 0), "size", 6,
        "oldSize", 6, "descs", 6, "mods", 5, "childCount", 5, "oldChildCount", 5);
    final List<JsonObject> groups = children(grouped);
    assertEquals(List.of("group", "group"),
        groups.stream().map(group -> meta(group).get("kind").getAsString()).toList());
    assertEquals(Set.of("metadata"), groups.get(0).keySet());
    // Five units and a budget of four give two chunks, units 0..1 and units 2..4; the second
    // reaches over the unchanged d to the new position of a.
    assertFields(meta(groups.get(0)), "kind", "group", "change", "unchanged", "collapsed", true, "groupFirst", u,
        "groupFirstSide", "new", "groupLast", a, "groupLastSide", "old", "groupedChanges", 2, "changes", 2,
        "changeCounts", counts(0, 1, 1, 0), "size", 2, "descs", 2, "mods", 2);
    assertFields(meta(groups.get(1)), "kind", "group", "groupFirst", b, "groupFirstSide", "new", "groupLast", a,
        "groupLastSide", "new", "groupedChanges", 3, "changes", 3, "changeCounts", counts(1, 2, 0, 0), "size", 4,
        "descs", 4, "mods", 3);

    final JsonObject left =
        read("res", 1, 2, new CoreDiffRead.Request().budget(4).range(u, false, a, true)).result().json();
    assertFields(diff(left), "grouped", false, "totalChanges", 2, "totalChangeCounts", counts(0, 1, 1, 0), "childRange",
        childRange(u, "new", a, "old"));
    assertEquals(records.subList(0, 2), children(left));
    assertFields(meta(left), "change", "unchanged", "changes", 2, "changeCounts", counts(0, 1, 1, 0), "size", 2,
        "oldSize", 3, "descs", 2, "mods", 2, "childCount", 5, "oldChildCount", 5);

    final JsonObject right =
        read("res", 1, 2, new CoreDiffRead.Request().budget(4).range(b, false, a, false)).result().json();
    assertFields(diff(right), "grouped", false, "totalChanges", 3, "totalChangeCounts", counts(1, 2, 0, 0),
        "childRange", childRange(b, "new", a, "new"));
    assertEquals(records.subList(2, 6), children(right));
    assertFields(meta(right), "changes", 3, "changeCounts", counts(1, 2, 0, 0), "size", 5, "oldSize", 4, "descs", 4,
        "mods", 3);
    // The two drills partition the aggregated children, which is what makes drilling progress.
    assertEquals(records, concat(children(left), children(right)));

    // One key on both of its sides selects the whole span between its two records.
    final JsonObject across =
        read("res", 1, 2, new CoreDiffRead.Request().budget(4).range(a, true, a, false)).result().json();
    assertEquals(records.subList(1, 6), children(across));
    assertFields(diff(across), "grouped", false, "totalChanges", 4, "totalChangeCounts", counts(1, 2, 1, 0));
    assertFields(meta(across), "changes", 4, "size", 5, "oldSize", 5, "descs", 5, "mods", 4);

    // The last bound of the first group by its key alone would name a(new), reopen the whole
    // sequence and reproduce both groups: the same response, and no progress.
    final JsonObject reopened =
        read("res", 1, 2, new CoreDiffRead.Request().budget(4).range(u, false, a, false)).result().json();
    assertEquals(groups, children(reopened));
    assertNotEquals(children(left), children(reopened));
  }

  /** REST-306: a cap collapses the record and keeps every hidden entry counted. */
  @PlannedCoreDiffRead({"REST-303", "REST-304", "REST-306"})
  @Test
  void theDepthCapCollapsesAndStillCountsTheHiddenEntries() throws Exception {
    history("res", HashType.ROLLING, true, "[[7]]", writer -> {
      at(writer, 0, 0);
      writer.remove();
      writer.commit();
    });
    final JsonObject capped = read("res", 1, 2, new CoreDiffRead.Request().maxLevel(1)).result().json();
    assertEquals(List.of(), children(capped));
    assertEquals(new JsonArray(), capped.get("value"));
    assertFields(meta(capped), "collapsed", true, "changes", 1, "groupedChanges", 1, "changeCounts", counts(0, 0, 1, 0),
        "descs", 2, "mods", 1);
    assertFields(diff(capped), "grouped", true, "totalChanges", 1);
    final JsonObject level = read("res", 1, 2, new CoreDiffRead.Request().maxLevel(2)).result().json();
    final JsonObject inner = children(level).get(0);
    assertEquals(new JsonArray(), inner.get("value"));
    assertFields(meta(inner), "collapsed", true, "change", "unchanged", "changes", 1, "groupedChanges", 1,
        "changeCounts", counts(0, 0, 1, 0));
    final JsonObject full = read("res", 1, 2, new CoreDiffRead.Request()).result().json();
    final JsonObject ghost = children(children(full).get(0)).get(0);
    assertFields(ghost, "value", 7);
    assertFields(meta(ghost), "change", "deleted", "oldValue", 7);
    assertFields(diff(full), "grouped", false, "totalChanges", 1);
  }

  /**
   * REST-303/304: below the default budget the tree is {@code tree(∞)}. A change two levels down
   * keeps its ancestors expanded, while every sibling without a change below it, unchanged, inserted
   * or deleted, is one collapsed record. Without counts the sizes are the lower bounds over the
   * records this response serializes; with counts they are the stored subtree sizes.
   */
  @PlannedCoreDiffRead({"REST-303", "REST-304"})
  @Test
  void siblingsWithoutChangesBelowCollapseBesideADeeperChange() throws Exception {
    for (final CountModel.Settings settings : CountModel.Settings.values()) {
      final String resource = "res" + settings.name();
      final long[] keys = new long[9];
      history(resource, settings, true, "{\"a\":{\"b\":1,\"c\":[0]},\"x\":[1],\"d\":3,\"f\":[0]}", writer -> {
        keys[ROOT] = at(writer);
        keys[A] = at(writer, 0);
        keys[B] = at(writer, 0, 0);
        keys[C] = at(writer, 0, 1);
        keys[X] = at(writer, 1);
        keys[D] = at(writer, 2);
        keys[F] = at(writer, 3);
        at(writer, 0, 0);
        writer.setNumberValue(10);
        at(writer, 0);
        writer.insertObjectRecordAsLastChild("e", new NumberValue(5));
        keys[E] = writer.getNodeKey();
        at(writer, 1);
        writer.remove();
        at(writer);
        writer.insertObjectRecordAsLastChild("g", new ObjectValue());
        keys[G] = writer.getNodeKey();
        writer.insertObjectRecordAsFirstChild("h", new NumberValue(1));
        writer.commit();
      });
      final JsonObject root = read(resource, 1, 2, new CoreDiffRead.Request()).result().json();
      assertFields(diff(root), "totalChanges", 4, "totalChangeCounts", counts(2, 1, 1, 0), "grouped", false);
      final List<JsonObject> top = children(root);
      assertEquals(List.of(keys[A], keys[X], keys[D], keys[F], keys[G]), keys(top));
      assertEquals(List.of("unchanged", "deleted", "unchanged", "unchanged", "inserted"), changes(top));
      final JsonObject a = top.get(0);
      assertEquals(List.of(keys[B], keys[C], keys[E]), keys(children(a)));
      assertEquals(List.of("updated", "unchanged", "inserted"), changes(children(a)));
      assertFields(meta(root), "collapsed", false, "changes", 4);
      assertFields(meta(a), "collapsed", false, "changes", 2);
      for (final JsonObject leaf : List.of(children(a).get(1), top.get(1), top.get(3), top.get(4))) {
        assertFields(meta(leaf), "collapsed", true, "changes", 0);
        assertAbsent(meta(leaf), "groupedChanges");
        assertEquals(List.of(), children(leaf));
      }
      for (final JsonObject value : List.of(children(a).get(0), children(a).get(2), top.get(2))) {
        assertFields(meta(value), "collapsed", false, "size", 1, "descs", 0, "mods", 0, "exact", true);
      }
      if (!settings.counts) {
        // One plus the node records serialized below; ghosts count on the old side only.
        assertFields(meta(root), "size", 8, "oldSize", 7, "descs", 8, "mods", 4, "exact", false);
        assertFields(meta(a), "size", 4, "oldSize", 3, "descs", 3, "mods", 2, "exact", false);
        for (final JsonObject unchanged : List.of(children(a).get(1), top.get(3))) {
          assertFields(meta(unchanged), "size", 1, "oldSize", 1, "descs", 0, "mods", 0, "exact", false);
        }
        assertFields(meta(top.get(1)), "oldSize", 1, "descs", 0, "mods", 0, "exact", false);
        assertFields(meta(top.get(4)), "size", 1, "descs", 0, "mods", 0, "exact", false);
      } else {
        final int deleted = subtreeSize(resource, 1, keys[X]);
        final int insertedMember = subtreeSize(resource, 2, keys[G]);
        assertFields(meta(root), "size", subtreeSize(resource, 2, keys[ROOT]), "oldSize",
            subtreeSize(resource, 1, keys[ROOT]), "descs", subtreeSize(resource, 2, keys[ROOT]) - 1 + deleted, "mods",
            1 + subtreeSize(resource, 2, keys[E]) + deleted + insertedMember, "exact", true);
        assertFields(meta(a), "size", subtreeSize(resource, 2, keys[A]), "oldSize", subtreeSize(resource, 1, keys[A]),
            "descs", subtreeSize(resource, 2, keys[A]) - 1, "mods", 1 + subtreeSize(resource, 2, keys[E]), "exact",
            true);
        assertFields(meta(top.get(1)), "oldSize", deleted, "descs", deleted - 1, "mods", deleted - 1, "exact", true);
        assertFields(meta(top.get(4)), "size", insertedMember, "descs", insertedMember - 1, "mods", insertedMember - 1,
            "exact", true);
        for (final long unchanged : new long[] {keys[C], keys[F]}) {
          final int size = subtreeSize(resource, 2, unchanged);
          final JsonObject record = unchanged == keys[C]
              ? children(a).get(1)
              : top.get(3);
          assertFields(meta(record), "size", size, "oldSize", size, "descs", size - 1, "mods", 0, "exact", true);
        }
      }
      assertAbsent(meta(top.get(1)), "size");
      assertAbsent(meta(top.get(4)), "oldSize");
    }
  }

  /** REST-306: a run stands for new-revision records only, so both of its bounds are new. */
  @PlannedCoreDiffRead({"REST-306", "REST-307"})
  @Test
  void anUnchangedRunCarriesItsBoundsOnTheNewSide() throws Exception {
    final long[] keys = new long[18];
    history("res", HashType.NONE, true, "[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17]", writer -> {
      for (int index = 0; index < keys.length; index++) {
        keys[index] = at(writer, index);
      }
      at(writer, 8);
      writer.setNumberValue(42);
      writer.commit();
    });
    final JsonObject response = read("res", 1, 2, new CoreDiffRead.Request()).result().json();
    final List<JsonObject> records = children(response);
    assertEquals(10, records.size());
    final JsonObject run = records.get(9);
    assertEquals(Set.of("metadata"), run.keySet());
    assertFields(meta(run), "kind", "unchanged-run", "change", "unchanged", "collapsed", true, "runLength", 9,
        "runFirstKey", keys[9], "runFirstSide", "new", "runLastKey", keys[17], "runLastSide", "new", "size", 9, "descs",
        9, "mods", 0, "changes", 0, "changeCounts", counts(0, 0, 0, 0));
    final JsonObject drilled =
        read("res", 1, 2, new CoreDiffRead.Request().range(keys[9], false, keys[17], false)).result().json();
    assertEquals(List.of(run), children(drilled));
    assertFields(diff(drilled), "totalChanges", 0, "grouped", false, "childRange",
        childRange(keys[9], "new", keys[17], "new"));
    final JsonObject expanded = read("res", 1, 2, new CoreDiffRead.Request().runMin(100)).result().json();
    assertEquals(18, children(expanded).size());
  }

  /** REST-308: the composed commit diffs and the computed comparison answer byte for byte alike. */
  @PlannedCoreDiffRead({"REST-302", "REST-308"})
  @Test
  void composedAndComputedComparisonsAgreeByteForByte() throws Exception {
    final long[] keys = new long[3];
    history("res", HashType.NONE, true, "[0,[1,2],3]", writer -> {
      keys[0] = at(writer, 0);
      keys[1] = at(writer, 1);
      keys[2] = at(writer, 2);
      writer.setNumberValue(30);
      at(writer, 1, 0);
      writer.setNumberValue(10);
      writer.commit();
      at(writer, 0);
      writer.remove();
      at(writer, 0);
      writer.insertNumberValueAsFirstChild(0);
      writer.commit();
    });
    final List<CoreDiffRead.Request> probes =
        List.of(new CoreDiffRead.Request(), new CoreDiffRead.Request().maxLevel(2),
            new CoreDiffRead.Request().budget(4).runMin(0), new CoreDiffRead.Request().scope(keys[1], false),
            new CoreDiffRead.Request().range(keys[1], false, keys[2], false), new CoreDiffRead.Request().pretty());
    for (final CoreDiffRead.Request probe : probes) {
      for (final int[] pair : new int[][] {{1, 2}, {2, 3}, {1, 3}}) {
        final List<JsonArray> recorded = steps("res", pair[0], pair[1]);
        final String composed = read("res", pair[0], pair[1], probe.copy().steps(recorded)).result().body();
        final String computed = read("res", pair[0], pair[1], probe.copy()).result().body();
        assertEquals(computed, composed, "sources differ for revisions " + pair[0] + ".." + pair[1]);
      }
    }
  }

  /**
   * REST-308 over type-changing replacements (REST-302 clauses 2, 3, 5 and 6): a replacement is one
   * recorded operation naming two keys, and composing commits must still see both. Each parent holds
   * one of the edits, so neither entry can be found through the other's parent.
   */
  @PlannedCoreDiffRead({"REST-302", "REST-308"})
  @Test
  void composedReplacementsAgreeWithTheComputedComparison() throws Exception {
    final long[] keys = new long[2];
    history("replace", HashType.NONE, true, "{\"p\":{\"a\":1},\"q\":{\"b\":2}}", writer -> {
      keys[0] = at(writer, 0);
      keys[1] = at(writer, 1);
      at(writer, 0, 0);
      writer.replaceObjectRecordValue(new StringValue("x"));
      at(writer, 1);
      writer.insertObjectRecordAsFirstChild("d", new NumberValue(4));
      writer.commit();
      at(writer, 0, 0);
      writer.remove();
      at(writer, 1, 0);
      writer.replaceObjectRecordValue(new StringValue("y"));
      writer.commit();
    });
    for (final int[] pair : new int[][] {{1, 2}, {2, 3}}) {
      final JsonArray recorded = steps("replace", pair[0], pair[1]).get(0);
      boolean replaced = false;
      for (int index = 0; index < recorded.size(); index++) {
        replaced |= recorded.get(index).getAsJsonObject().has("replace");
      }
      assertTrue(replaced, "commit " + pair[0] + ".." + pair[1] + " records a replacement");
    }
    // 1..2: a replaced by a string, d inserted. 2..3: the string removed, d replaced. 1..3: the
    // original a deleted under p and the string d inserted under q, in different parents' gaps.
    final JsonObject[] expected = {counts(1, 0, 0, 1), counts(0, 0, 1, 1), counts(1, 0, 1, 0)};
    final int[][] pairs = {{1, 2}, {2, 3}, {1, 3}};
    for (int index = 0; index < pairs.length; index++) {
      final int[] pair = pairs[index];
      final JsonObject computed = read("replace", pair[0], pair[1], new CoreDiffRead.Request()).result().json();
      assertFields(diff(computed), "totalChangeCounts", expected[index]);
    }
    final List<CoreDiffRead.Request> probes =
        List.of(new CoreDiffRead.Request(), new CoreDiffRead.Request().maxLevel(1),
            new CoreDiffRead.Request().budget(4).runMin(0), new CoreDiffRead.Request().scope(keys[0], false),
            new CoreDiffRead.Request().scope(keys[1], false), new CoreDiffRead.Request().pretty());
    for (final CoreDiffRead.Request probe : probes) {
      for (final int[] pair : pairs) {
        final String composed =
            read("replace", pair[0], pair[1], probe.copy().steps(steps("replace", pair[0], pair[1]))).result().body();
        final String computed = read("replace", pair[0], pair[1], probe.copy()).result().body();
        assertEquals(computed, composed, "sources differ for revisions " + pair[0] + ".." + pair[1]);
      }
    }
  }

  private static List<JsonObject> concat(final List<JsonObject> first, final List<JsonObject> second) {
    final List<JsonObject> all = new ArrayList<>(first);
    all.addAll(second);
    return List.copyOf(all);
  }
}
