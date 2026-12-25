package io.sirix.node;

import io.sirix.exception.SirixException;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class SirixDeweyIDRelationsTest {
  @Test
  void ancestorChainsPreserveOrderAndStopAtTheRoot() {
    final SirixDeweyID empty = new SirixDeweyID(new int[0]);
    final SirixDeweyID root = new SirixDeweyID("1");
    final SirixDeweyID parent = new SirixDeweyID("1.3");
    final SirixDeweyID child = new SirixDeweyID("1.3.5");

    assertEquals(0, root.getLevel());
    assertArrayEquals(new SirixDeweyID[] {empty, root, parent}, child.getAncestors());
    assertArrayEquals(new SirixDeweyID[] {root, parent}, child.getAncestors(root));
    assertEquals(parent, child.getParent());
    assertEquals(parent, child.getAncestor(2));
    assertEquals(parent, child.getAncestor(2, root));
    assertNull(empty.getParent());
    assertNull(empty.getAncestors());
    assertNull(child.getAncestor(4));
    assertNull(child.getAncestor(2, new SirixDeweyID("1.7")));
    assertNull(child.getAncestors(new SirixDeweyID("1.7")));
  }

  @Test
  void siblingInsertionSupportsBothOpenBoundaries() {
    final SirixDeweyID left = new SirixDeweyID("1.3");
    final SirixDeweyID right = new SirixDeweyID("1.7");
    final SirixDeweyID before = SirixDeweyID.newBetween(null, left);
    final SirixDeweyID between = SirixDeweyID.newBetween(left, right);
    final SirixDeweyID after = SirixDeweyID.newBetween(right, null);

    assertTrue(before.compareTo(left) < 0);
    assertTrue(left.compareTo(between) < 0);
    assertTrue(between.compareTo(right) < 0);
    assertTrue(right.compareTo(after) < 0);
    assertEquals(new SirixDeweyID("1"), before.getParent());
    assertEquals(new SirixDeweyID("1"), between.getParent());
    assertEquals(new SirixDeweyID("1"), after.getParent());
  }

  @Test
  void siblingInsertionRejectsEmptyAndStructuralMarkerBounds() {
    final SirixDeweyID sibling = new SirixDeweyID("1.7");
    final SirixDeweyID[] invalidBounds =
        {new SirixDeweyID(new int[0]), new SirixDeweyID("1.3.0"), new SirixDeweyID("1.3.2")};
    for (final SirixDeweyID invalid : invalidBounds) {
      assertThrows(SirixException.class, () -> SirixDeweyID.newBetween(null, invalid));
      assertThrows(SirixException.class, () -> SirixDeweyID.newBetween(invalid, null));
      assertThrows(SirixException.class, () -> SirixDeweyID.newBetween(sibling, invalid));
      assertThrows(SirixException.class, () -> SirixDeweyID.newBetween(invalid, sibling));
    }
  }

  @Test
  void siblingInsertionPreservesAttributeNamespaceAndRecordPrefixes() {
    final SirixDeweyID root = SirixDeweyID.newRootID();
    final SirixDeweyID[] children = {root.getNewChildID(), root.getNewAttributeID(), root.getNewNamespaceID(),
        root.getNewRecordID(), new SirixDeweyID("1.2.2.3")};
    for (final SirixDeweyID child : children) {
      final SirixDeweyID before = SirixDeweyID.newBetween(null, child);
      final SirixDeweyID after = SirixDeweyID.newBetween(child, null);
      final SirixDeweyID between = SirixDeweyID.newBetween(before, child);
      assertTrue(before.compareTo(between) < 0);
      assertTrue(between.compareTo(child) < 0);
      assertTrue(child.compareTo(after) < 0);
      assertEquals(child.getParent(), before.getParent());
      assertEquals(child.getParent(), between.getParent());
      assertEquals(child.getParent(), after.getParent());
    }
  }

  @Test
  void boundedInsertionRejectsUnorderedOrUnrelatedNodes() {
    final SirixDeweyID left = new SirixDeweyID("1.3");
    final SirixDeweyID right = new SirixDeweyID("1.7");
    assertThrows(SirixException.class, () -> SirixDeweyID.newBetween(right, left));
    final SirixDeweyID unrelated = new SirixDeweyID("1.7.3");
    assertThrows(SirixException.class, () -> SirixDeweyID.newBetween(left, unrelated));
  }

  @Test
  @Verifies("JAPI-305")
  void anIdBetweenAnyTwoSiblingsIsANewSiblingBetweenThem() {
    final List<SirixDeweyID> siblings = siblingsOf("1.17");
    final SirixDeweyID parent = new SirixDeweyID("1.17");

    for (int i = 0; i < siblings.size(); i++) {
      for (int j = i + 1; j < siblings.size(); j++) {
        final SirixDeweyID left = siblings.get(i);
        final SirixDeweyID right = siblings.get(j);
        final SirixDeweyID between = SirixDeweyID.newBetween(left, right);
        assertTrue(left.compareTo(between) < 0 && between.compareTo(right) < 0,
            () -> between + " is not between " + left + " and " + right);
        assertEquals(parent, between.getParent());
        assertEquals(left.getLevel(), between.getLevel());
      }
    }
  }

  @Test
  @Verifies("JAPI-305")
  void siblingsStayDistinctAndOrderedOverInsertionsAndRemovals() {
    final SirixDeweyID parent = new SirixDeweyID("1.17");
    for (int seed = 0; seed < 50; seed++) {
      final Random random = new Random(seed);
      final List<SirixDeweyID> siblings = new ArrayList<>(List.of(parent.getNewChildID()));
      for (int step = 0; step < 200; step++) {
        if (siblings.size() > 1 && random.nextInt(5) < 2) {
          siblings.remove(random.nextInt(siblings.size()));
          continue;
        }
        final int place = random.nextInt(siblings.size() + 1);
        final SirixDeweyID left = place == 0
            ? null
            : siblings.get(place - 1);
        final SirixDeweyID right = place == siblings.size()
            ? null
            : siblings.get(place);
        final SirixDeweyID inserted = SirixDeweyID.newBetween(left, right);
        assertTrue((left == null || left.compareTo(inserted) < 0) && (right == null || inserted.compareTo(right) < 0),
            () -> inserted + " is not between " + left + " and " + right);
        assertEquals(parent, inserted.getParent());
        siblings.add(place, inserted);
      }
    }
  }

  /** Children of the parent with up to two leading even divisions, in ascending order. */
  private static List<SirixDeweyID> siblingsOf(final String parent) {
    final List<SirixDeweyID> siblings = new ArrayList<>();
    for (int first = 2; first <= 13; first++) {
      if (first % 2 == 1) {
        siblings.add(new SirixDeweyID(parent + "." + first));
        continue;
      }
      for (int second = 2; second <= 11; second++) {
        if (second % 2 == 1) {
          siblings.add(new SirixDeweyID(parent + "." + first + "." + second));
          continue;
        }
        for (int third = 3; third <= 9; third += 2) {
          siblings.add(new SirixDeweyID(parent + "." + first + "." + second + "." + third));
        }
      }
    }
    return siblings;
  }
}
