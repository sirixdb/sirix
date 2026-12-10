package io.sirix.service.json.serialize;

import com.google.gson.JsonObject;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.counts.CountModel;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-309 clause 3 at the core boundary: an omitted immediate-child count is recovered on the
 * required direct lists alone, bounded on each side by that side's own length and zero where other
 * work already obtained it, and no read below a collapsed record serves sizing or serialization.
 */
@Isolated
final class CoreDiffReadWorkTest extends CoreDiffReadFixture {
  private static final int WIDTH = 3;
  private static final int DEPTH = 16;

  /** A branch of {@code WIDTH} deep subtrees beside one primitive that the edits update. */
  private void branchFixture(final String resource, final CountModel.Settings settings,
      final boolean storeChildCount, final boolean insert) {
    final String deep = nested(DEPTH);
    final StringBuilder children = new StringBuilder("[");
    for (int index = 0; index < WIDTH; index++) {
      children.append(index == 0
          ? ""
          : ",").append(deep);
    }
    children.append("]");
    history(resource, settings, storeChildCount, "[" + children + ",0]", writer -> {
      if (insert) {
        at(writer, 0);
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[]"), JsonNodeTrx.Commit.NO);
      }
      at(writer, 1);
      writer.setNumberValue(1);
      writer.commit();
    });
  }

  private static String nested(final int size) {
    final StringBuilder deep = new StringBuilder("[[");
    for (int value = 1; value <= size; value++) {
      deep.append(value == 1
          ? ""
          : ",").append(value);
    }
    return deep.append("]]").toString();
  }

  /** REST-303/304/309.3: exact widths, recovery on the direct lists only, and nothing below them. */
  @PlannedCoreDiffRead({"REST-304", "REST-309"})
  @Test
  void omittedWidthsAreRecoveredOnDirectListsOnly() throws Exception {
    for (final CountModel.Settings settings : CountModel.Settings.values()) {
      assertOmittedWidthsAreRecoveredOnDirectListsOnly(settings);
    }
  }

  /**
   * The widths are a property of the two revisions, so they are exact at every legal hash and count
   * combination; only the subtree sizes beside them follow the count setting (CONF-110).
   */
  private void assertOmittedWidthsAreRecoveredOnDirectListsOnly(final CountModel.Settings settings) throws Exception {
    final String name = "omitted" + settings.name();
    branchFixture(name, settings, false, false);
    final long root = childList(name, 1, 0).get(0);
    final long branch = childList(name, 1, root).get(0);
    final List<Long> oldDirect = childList(name, 1, branch);
    final List<Long> newDirect = childList(name, 2, branch);
    assertEquals(WIDTH, oldDirect.size());
    assertEquals(oldDirect, newDirect);
    final Set<Long> direct = new LinkedHashSet<>(oldDirect);
    direct.addAll(newDirect);
    final CoreDiffRead.Response response =
        read(name, 1, 2, new CoreDiffRead.Request().maxLevel(2).steps(steps(name, 1, 2))).result();
    final JsonObject tree = response.json();
    final JsonObject collapsed = children(tree).get(0);
    assertFields(meta(collapsed), "collapsed", true, "change", "unchanged", "changes", 0, "exact", settings.counts,
        "childCount", newDirect.size(), "oldChildCount", oldDirect.size());
    assertFields(meta(tree), "childCount", 2, "oldChildCount", 2, "exact", settings.counts);
    final CoreDiffRead.Observed work = response.work();
    // Positive control: the recorded operations classify this branch as unchanged without reading
    // a record below it, so nothing but the width recovery can have obtained the two lengths.
    assertTrue(work.of(CoreDiffRead.Purpose.CHILD_COUNT_RECOVERY).keySet().stream().anyMatch(direct::contains),
        "a required width needs its own recovery positions");
    assertTrue(
        work.of(CoreDiffRead.Purpose.CHILD_COUNT_RECOVERY)
            .keySet()
            .stream()
            .allMatch(key -> direct.contains(key) || key == branch),
        "recovery visits the required direct children and their parent only");
    assertRecovery(work.of(CoreDiffRead.Purpose.CHILD_COUNT_RECOVERY), oldDirect, newDirect);
    // Both lists hold the same keys, so only the side of each positioning tells the two widths
    // apart: each side pays for its own list at most once per child.
    assertPerSideRecovery(work, 1, 2, oldDirect, newDirect);
    assertUntouched(work, hidden(name, branch, direct), "nothing below the required direct lists is read");
    for (final CoreDiffRead.Purpose purpose : List.of(CoreDiffRead.Purpose.SIZING,
        CoreDiffRead.Purpose.SERIALIZATION)) {
      assertFalse(work.of(purpose).keySet().stream().anyMatch(direct::contains), purpose + " below a collapsed record");
    }
    // A computed comparison of the same pair may examine the scope, and still reports the widths
    // exactly: the counts are a function of the two revisions, not of the route to them.
    final JsonObject computed = read(name, 1, 2, new CoreDiffRead.Request().maxLevel(2)).result().json();
    assertFields(meta(children(computed).get(0)), "childCount", newDirect.size(), "oldChildCount", oldDirect.size());
  }

  /** REST-309.3: permitted classification reads do not consume a side's recovery allowance. */
  @PlannedCoreDiffRead({"REST-304", "REST-309"})
  @Test
  void classifiedWidthsRespectTheRecoveryBoundOfEachSide() throws Exception {
    branchFixture("classified", CountModel.Settings.COUNTS_NONE, false, true);
    final long root = childList("classified", 1, 0).get(0);
    final long branch = childList("classified", 1, root).get(0);
    final List<Long> oldDirect = childList("classified", 1, branch);
    final List<Long> newDirect = childList("classified", 2, branch);
    assertEquals(WIDTH, oldDirect.size());
    assertEquals(WIDTH + 1, newDirect.size(), "the insert must make the two widths differ");
    final Set<Long> direct = new LinkedHashSet<>(oldDirect);
    direct.addAll(newDirect);
    final CoreDiffRead.Response response =
        read("classified", 1, 2, new CoreDiffRead.Request().maxLevel(2).steps(steps("classified", 1, 2))).result();
    final JsonObject collapsed = children(response.json()).get(0);
    // Unequal widths reject an old count copied from the new one, and the insert is counted.
    assertFields(meta(collapsed), "collapsed", true, "change", "unchanged", "changes", 1, "childCount",
        newDirect.size(), "oldChildCount", oldDirect.size());
    assertFields(diff(response.json()), "totalChanges", 2, "totalChangeCounts", counts(1, 1, 0, 0));
    final CoreDiffRead.Observed work = response.work();
    assertRecovery(work.of(CoreDiffRead.Purpose.CHILD_COUNT_RECOVERY), oldDirect, newDirect);
    // A side whose whole list the classification of the insert already walked must reuse that
    // length; the other side still pays at most its own width.
    assertPerSideRecovery(work, 1, 2, oldDirect, newDirect);
    assertTrue(
        work.of(CoreDiffRead.Purpose.CHILD_COUNT_RECOVERY)
            .keySet()
            .stream()
            .allMatch(key -> direct.contains(key) || key == branch),
        "recovery visits the required direct children and their parent only");
    for (final CoreDiffRead.Purpose purpose : List.of(CoreDiffRead.Purpose.SIZING,
        CoreDiffRead.Purpose.SERIALIZATION)) {
      assertFalse(work.of(purpose).keySet().stream().anyMatch(direct::contains), purpose + " below a collapsed record");
    }
    assertUntouched(work, hidden("classified", branch, direct),
        "classifying the insert needs no record below the branch's own children");
  }

  /** REST-309.3: stored child counts leave the recovery allowance empty. */
  @PlannedCoreDiffRead({"REST-309"})
  @Test
  void storedWidthsNeedNoRecovery() throws Exception {
    branchFixture("stored", CountModel.Settings.COUNTS_NONE, true, false);
    final long root = childList("stored", 1, 0).get(0);
    final long branch = childList("stored", 1, root).get(0);
    final CoreDiffRead.Response response =
        read("stored", 1, 2, new CoreDiffRead.Request().maxLevel(2).steps(steps("stored", 1, 2))).result();
    assertFields(meta(children(response.json()).get(0)), "childCount", WIDTH, "oldChildCount", WIDTH);
    assertEquals(Set.of(), response.work().of(CoreDiffRead.Purpose.CHILD_COUNT_RECOVERY).keySet());
    assertPerSideRecovery(response.work(), 1, 2, childList("stored", 1, branch), childList("stored", 2, branch));
    assertUntouched(response.work(), below("stored", 1, branch), "a stored width is read from the record itself");
  }

  private Set<Long> hidden(final String resource, final long branch, final Set<Long> direct) {
    final Set<Long> keys = new LinkedHashSet<>(below(resource, 1, branch));
    keys.addAll(below(resource, 2, branch));
    keys.removeAll(direct);
    return Set.copyOf(keys);
  }
}
