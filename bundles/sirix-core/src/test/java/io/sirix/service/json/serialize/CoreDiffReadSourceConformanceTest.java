package io.sirix.service.json.serialize;

import com.google.gson.JsonObject;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * REST-302 clauses 1 and 5 where the order of a child list changes together with its members. Every
 * case is answered by the computed source with page evidence, by the full comparison, by the file
 * of one commit and by the files of one commit per edit; all give the records the rule names
 * (REST-308).
 */
@Isolated
final class CoreDiffReadSourceConformanceTest extends CoreDiffReadFixture {
  private static final int RUNS_OFF = 1_000;

  /** The keys of the array and of its first children, and of a child the edits insert. */
  private static final class Keys {
    private long array;
    private long[] v;
    private long x;
  }

  /** What the edits of one case need: the writer, the keys, and a call between two edits. */
  private record Edits(JsonNodeTrx writer, Keys keys, Runnable next) {
    void moveToFront(final int child) {
      writer.moveTo(keys.array);
      writer.moveSubtreeToFirstChild(keys.v[child]);
    }

    void moveBehind(final int child, final int sibling) {
      writer.moveTo(keys.v[sibling]);
      writer.moveSubtreeToRightSibling(keys.v[child]);
    }

    void remove(final int child) {
      writer.moveTo(keys.v[child]);
      writer.remove();
    }
  }

  @PlannedCoreDiffRead({"REST-302", "REST-303", "REST-308"})
  @ParameterizedTest
  @EnumSource(value = HashType.class, names = {"NONE", "ROLLING"})
  void aFullReversalKeepsTheFirstChildInNewOrder(final HashType hash) throws Exception {
    assertCase("reversal", hash, 5, edits -> {
      for (int child = 1; child < 5; child++) {
        edits.moveToFront(child);
        edits.next.run();
      }
    }, k -> List.of(k.v[0], k.v[1], k.v[2], k.v[3], k.v[4], k.v[3], k.v[2], k.v[1], k.v[0]), List.of("deleted",
        "deleted", "deleted", "deleted", "unchanged", "inserted", "inserted", "inserted", "inserted"),
        counts(4, 0, 4, 0));
  }

  @PlannedCoreDiffRead({"REST-302", "REST-303", "REST-308"})
  @ParameterizedTest
  @EnumSource(value = HashType.class, names = {"NONE", "ROLLING"})
  void aMovedChildAndTheOneInsertedAtItsOldPlaceAreAReplacement(final HashType hash) throws Exception {
    // [v0, v1, v2, v3] -> [x, v1, v2, v3, v0]
    assertCase("old-place", hash, 4, edits -> {
      edits.moveBehind(0, 3);
      edits.next.run();
      edits.writer.moveTo(edits.keys.array);
      edits.writer.insertStringValueAsFirstChild("x");
      edits.keys.x = edits.writer.getNodeKey();
    }, k -> List.of(k.v[0], k.x, k.v[1], k.v[2], k.v[3], k.v[0]),
        List.of("replaced-old", "replaced-new", "unchanged", "unchanged", "unchanged", "inserted"), counts(1, 0, 0, 1));
  }

  @PlannedCoreDiffRead({"REST-302", "REST-303", "REST-308"})
  @ParameterizedTest
  @EnumSource(value = HashType.class, names = {"NONE", "ROLLING"})
  void aMovedChildAndTheOneDeletedAtItsNewPlaceAreAReplacement(final HashType hash) throws Exception {
    // [v0, v1, v2, v3] -> [v1, v2, v0]
    assertCase("new-place", hash, 4, edits -> {
      edits.moveBehind(0, 2);
      edits.next.run();
      edits.remove(3);
    }, k -> List.of(k.v[0], k.v[1], k.v[2], k.v[3], k.v[0]),
        List.of("deleted", "unchanged", "unchanged", "replaced-old", "replaced-new"), counts(0, 0, 1, 1));
  }

  @PlannedCoreDiffRead({"REST-302", "REST-303", "REST-308"})
  @ParameterizedTest
  @EnumSource(value = HashType.class, names = {"NONE", "ROLLING"})
  void twoChildrenThatSwapPlacesReplaceEachOther(final HashType hash) throws Exception {
    // [v0, v1, v2, v3] -> [v3, v1, v2, v0]
    assertCase("swap", hash, 4, edits -> {
      edits.moveBehind(0, 3);
      edits.next.run();
      edits.moveToFront(3);
    }, k -> List.of(k.v[0], k.v[3], k.v[1], k.v[2], k.v[3], k.v[0]),
        List.of("replaced-old", "replaced-new", "unchanged", "unchanged", "replaced-old", "replaced-new"),
        counts(0, 0, 0, 2));
  }

  @PlannedCoreDiffRead({"REST-302", "REST-303", "REST-308"})
  @ParameterizedTest
  @EnumSource(value = HashType.class, names = {"NONE", "ROLLING"})
  void aReorderMixedWithInsertsAndDeletesKeepsTheLongestOrder(final HashType hash) throws Exception {
    // [v0, v1, v2, v3, v4, v5] -> [v4, v0, v2, x, v3]
    assertCase("mixed", hash, 6, edits -> {
      edits.moveToFront(4);
      edits.next.run();
      edits.remove(1);
      edits.next.run();
      edits.writer.moveTo(edits.keys.v[2]);
      edits.writer.insertStringValueAsRightSibling("x");
      edits.keys.x = edits.writer.getNodeKey();
      edits.next.run();
      edits.remove(5);
    }, k -> List.of(k.v[4], k.v[0], k.v[1], k.v[2], k.x, k.v[3], k.v[4], k.v[5]),
        List.of("inserted", "unchanged", "deleted", "unchanged", "inserted", "unchanged", "deleted", "deleted"),
        counts(2, 0, 3, 0));
  }

  @FunctionalInterface
  private interface Expected {
    List<Long> of(Keys keys);
  }

  private void assertCase(final String name, final HashType hash, final int width, final Consumer<Edits> edits,
      final Expected expected, final List<String> changes, final JsonObject counts) throws Exception {
    for (final boolean eachEditCommits : new boolean[] {false, true}) {
      final String resource = name + '-' + hash.name().toLowerCase(Locale.ROOT) + '-' + (eachEditCommits
          ? "accumulated"
          : "recorded");
      final var keys = new Keys();
      final int[] newest = {2};
      history(resource, hash, true, numbers(width), writer -> {
        keys.array = at(writer);
        keys.v = new long[width];
        for (int child = 0; child < width; child++) {
          keys.v[child] = at(writer, child);
        }
        edits.accept(new Edits(writer, keys, () -> {
          if (eachEditCommits) {
            writer.commit();
            newest[0]++;
          }
        }));
        writer.commit();
      });
      final var plain = new CoreDiffRead.Request().runMin(RUNS_OFF);
      final var computed = read(resource, 1, newest[0], plain.copy()).result();
      final JsonObject response = computed.json();
      assertEquals(expected.of(keys), keys(children(response)), resource);
      assertEquals(changes, changes(children(response)), resource);
      assertFields(diff(response), "totalChangeCounts", counts);
      assertEquals(computed.body(), read(resource, 1, newest[0], plain.copy().scope(keys.array, false)).result().body(),
          resource + ": the full comparison differs");
      assertEquals(computed.body(),
          read(resource, 1, newest[0], plain.copy().steps(steps(resource, 1, newest[0]))).result().body(),
          resource + ": the recorded changes differ");
    }
  }

  private static String numbers(final int width) {
    final var json = new ArrayList<String>(width);
    for (int value = 0; value < width; value++) {
      json.add(Integer.toString(value));
    }
    return json.toString();
  }
}
