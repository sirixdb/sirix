package io.sirix.service.json.serialize;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * REST-302 clauses 1, 5 and 6 at the core boundary: which children of a retained parent stay in
 * place when their order changes, per parent and at every width, from the computed comparison, from
 * a scoped read and from the composed commit diffs alike (REST-307, REST-308). ROLLING resources,
 * so an equal hash never stands in for equal order (REST-308).
 */
@Isolated
final class CoreDiffReadMatchingTest extends CoreDiffReadFixture {
  private static final int RUNS_OFF = 1_000;

  /**
   * One child moves to the front, then to the end, then from the end back to the front. Of the
   * longest subsequences in both orders, the one with the lexicographically smallest new positions
   * stays; the other key is one deleted entry at its old place and one inserted entry at its new
   * place, in different gaps.
   */
  @PlannedCoreDiffRead({"REST-302", "REST-303", "REST-307", "REST-308"})
  @Test
  void oneMovedChildKeepsTheLexicographicallyFirstLongestOrderAtEveryWidth() throws Exception {
    for (int width = 2; width <= 12; width++) {
      final String resource = "width" + width;
      final long[] v = new long[width];
      final long[] array = new long[1];
      final int last = width - 1;
      history(resource, HashType.ROLLING, true, elements(width), writer -> {
        array[0] = at(writer);
        for (int index = 0; index < v.length; index++) {
          v[index] = at(writer, index);
        }
        at(writer);
        writer.moveSubtreeToFirstChild(v[1]);
        writer.commit();
        at(writer, last);
        writer.moveSubtreeToRightSibling(v[1]);
        writer.commit();
        at(writer);
        writer.moveSubtreeToFirstChild(v[1]);
        writer.commit();
      });
      // [v0, v1, ...] -> [v1, v0, ...]: keeping v1 (new position 0) beats keeping v0 (position 1).
      final List<Long> front = new ArrayList<>(List.of(v[0], v[1], v[0]));
      final List<String> frontChanges = new ArrayList<>(List.of("deleted", "unchanged", "inserted"));
      // [v1, v0, ...] -> [v0, ..., v1]: v1 leaves the place before v0 for the end.
      final List<Long> back = new ArrayList<>(List.of(v[1], v[0]));
      final List<String> backChanges = new ArrayList<>(List.of("deleted", "unchanged"));
      // [v0, v1, ...] -> [v0, ..., v1]: v1 moves from between v0 and v2 to the end.
      final List<Long> span = new ArrayList<>(List.of(v[0]));
      final List<String> spanChanges = new ArrayList<>(List.of("unchanged"));
      if (width > 2) {
        span.add(v[1]);
        spanChanges.add("deleted");
      }
      for (int index = 2; index < width; index++) {
        front.add(v[index]);
        frontChanges.add("unchanged");
        back.add(v[index]);
        backChanges.add("unchanged");
        span.add(v[index]);
        spanChanges.add("unchanged");
      }
      back.add(v[1]);
      backChanges.add("inserted");
      span.add(v[1]);
      spanChanges.add(width > 2
          ? "inserted"
          : "unchanged");
      assertMoves(resource, array[0], 1, 2, front, frontChanges, 1);
      if (width > 2) {
        // [v0, v2, ..., v1] -> [v1, v0, v2, ...]: every child but the last keeps its order.
        final List<Long> lastToFront = new ArrayList<>(List.of(v[1]));
        final List<String> lastToFrontChanges = new ArrayList<>(List.of("inserted"));
        lastToFront.addAll(back.subList(1, width));
        for (int index = 1; index < width; index++) {
          lastToFrontChanges.add("unchanged");
        }
        lastToFront.add(v[1]);
        lastToFrontChanges.add("deleted");
        assertMoves(resource, array[0], 3, 4, lastToFront, lastToFrontChanges, 1);
      } else {
        // At width two the third revision is the first again, and the fourth the second.
        assertMoves(resource, array[0], 3, 4, front, frontChanges, 1);
      }
      assertMoves(resource, array[0], 2, 3, back, backChanges, 1);
      // At width two the move back restores the first revision: no entry at all.
      assertMoves(resource, array[0], 1, 3, span, spanChanges, width > 2
          ? 1
          : 0);
    }
  }

  /** The in-place set is decided per parent: two sibling arrays, each with its own move. */
  @PlannedCoreDiffRead({"REST-302", "REST-303", "REST-308"})
  @Test
  void eachParentDecidesItsOwnInPlaceSet() throws Exception {
    final long[] keys = new long[6];
    history("pair", HashType.ROLLING, true, "[[\"a\",\"b\"],[\"c\",\"d\"]]", writer -> {
      keys[0] = at(writer, 0);
      keys[1] = at(writer, 0, 0);
      keys[2] = at(writer, 0, 1);
      keys[3] = at(writer, 1);
      keys[4] = at(writer, 1, 0);
      keys[5] = at(writer, 1, 1);
      at(writer, 0);
      writer.moveSubtreeToFirstChild(keys[2]);
      at(writer, 1);
      writer.moveSubtreeToFirstChild(keys[5]);
      writer.commit();
    });
    final String computed = read("pair", 1, 2, new CoreDiffRead.Request()).result().body();
    final String composed = read("pair", 1, 2, new CoreDiffRead.Request().steps(steps("pair", 1, 2))).result().body();
    assertEquals(computed, composed);
    final JsonObject response = read("pair", 1, 2, new CoreDiffRead.Request()).result().json();
    assertFields(diff(response), "totalChanges", 4, "totalChangeCounts", counts(2, 0, 2, 0));
    final List<JsonObject> arrays = children(response);
    assertEquals(List.of(keys[0], keys[3]), keys(arrays));
    for (int index = 0; index < 2; index++) {
      final JsonObject array = arrays.get(index);
      final long moved = keys[3 * index + 1];
      assertFields(meta(array), "change", "unchanged", "changes", 2, "changeCounts", counts(1, 0, 1, 0));
      assertEquals(List.of(moved, keys[3 * index + 2], moved), keys(children(array)));
      assertEquals(List.of("deleted", "unchanged", "inserted"), changes(children(array)));
    }
  }

  /**
   * A key that changes its parent is one deleted entry under the old parent, one inserted under the
   * new.
   */
  @PlannedCoreDiffRead({"REST-302", "REST-303", "REST-307", "REST-308"})
  @Test
  void aChildMovedToALaterParentIsDeletedThereAndInsertedHere() throws Exception {
    final long[] keys = new long[3];
    history("parents", HashType.ROLLING, true, "[[[7]],[]]", writer -> {
      keys[0] = at(writer, 0);
      keys[1] = at(writer, 0, 0);
      keys[2] = at(writer, 1);
      writer.moveSubtreeToFirstChild(keys[1]);
      writer.commit();
    });
    final String computed = read("parents", 1, 2, new CoreDiffRead.Request()).result().body();
    final String composed =
        read("parents", 1, 2, new CoreDiffRead.Request().steps(steps("parents", 1, 2))).result().body();
    assertEquals(computed, composed);
    final JsonObject response = read("parents", 1, 2, new CoreDiffRead.Request()).result().json();
    assertFields(diff(response), "totalChanges", 2, "totalChangeCounts", counts(1, 0, 1, 0));
    final List<JsonObject> parents = children(response);
    assertEquals(List.of(keys[0], keys[2]), keys(parents));
    final String[] types = {"deleted", "inserted"};
    for (int index = 0; index < 2; index++) {
      final List<JsonObject> moved = children(parents.get(index));
      assertEquals(List.of(keys[1]), keys(moved));
      assertFields(meta(moved.get(0)), "change", types[index], "collapsed", true, "changes", 0);
      final JsonObject scoped =
          read("parents", 1, 2, new CoreDiffRead.Request().scope(keys[1], index == 0)).result().json();
      assertFields(meta(scoped), "change", types[index], "collapsed", false, "changes", 0);
      final List<JsonObject> inner = children(scoped);
      assertEquals(1, inner.size());
      assertFields(inner.get(0), "value", 7);
      assertFields(meta(inner.get(0)), "change", types[index]);
    }
  }

  /**
   * The children of an inserted or deleted scope root all inherit its change, nine of them as nine
   * records.
   */
  @PlannedCoreDiffRead({"REST-303", "REST-307", "REST-308"})
  @Test
  void aNonRetainedScopeRootListsEveryChildWithItsInheritedChange() throws Exception {
    final long[] array = new long[1];
    history("nine", HashType.ROLLING, true, "[]", writer -> {
      at(writer);
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(elements(9)), JsonNodeTrx.Commit.NO);
      array[0] = writer.getNodeKey();
      writer.commit();
      writer.moveTo(array[0]);
      writer.remove();
      writer.commit();
    });
    final String[] types = {"inserted", "deleted"};
    for (int index = 0; index < 2; index++) {
      final int oldRevision = index + 1;
      final CoreDiffRead.Request request = new CoreDiffRead.Request().scope(array[0], index == 1);
      final String computed = read("nine", oldRevision, oldRevision + 1, request.copy()).result().body();
      final String composed = read("nine", oldRevision, oldRevision + 1,
          request.copy().steps(steps("nine", oldRevision, oldRevision + 1))).result().body();
      assertEquals(computed, composed);
      final JsonObject response = read("nine", oldRevision, oldRevision + 1, request.copy()).result().json();
      assertFields(meta(response), "change", types[index], "collapsed", false, "changes", 0);
      final List<JsonObject> records = children(response);
      assertEquals(9, records.size());
      for (int value = 0; value < 9; value++) {
        assertFields(records.get(value), "value", value);
        assertFields(meta(records.get(value)), "kind", "node", "change", types[index], "changes", 0);
      }
    }
  }

  /**
   * Reads one pair whole, scoped at the array and composed from its commit diffs; all three agree.
   */
  private void assertMoves(final String resource, final long array, final int oldRevision, final int newRevision,
      final List<Long> keys, final List<String> changes, final int moves) throws Exception {
    final List<JsonObject> whole =
        children(read(resource, oldRevision, newRevision, new CoreDiffRead.Request().runMin(RUNS_OFF)).result().json());
    final String where = resource + " " + oldRevision + ".." + newRevision;
    assertEquals(keys, keys(whole), where);
    assertEquals(changes, changes(whole), where);
    final JsonObject scoped = read(resource, oldRevision, newRevision,
        new CoreDiffRead.Request().scope(array, false).runMin(RUNS_OFF)).result().json();
    assertEquals(whole, children(scoped), where);
    assertFields(diff(scoped), "totalChanges", 2 * moves, "totalChangeCounts", counts(moves, 0, moves, 0));
    final List<JsonArray> recorded = steps(resource, oldRevision, newRevision);
    assertEquals(whole, children(
        read(resource, oldRevision, newRevision, new CoreDiffRead.Request().runMin(RUNS_OFF).steps(recorded)).result()
                                                                                                             .json()),
        where);
  }

  private static String elements(final int width) {
    final StringBuilder json = new StringBuilder("[");
    for (int index = 0; index < width; index++) {
      if (index > 0) {
        json.append(',');
      }
      json.append(index);
    }
    return json.append(']').toString();
  }
}
