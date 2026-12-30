package io.sirix.node;

import io.sirix.exception.SirixException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class SirixDeweyIDRelationsTest {
  @Test
  void decodingASliceKeepsItsImplicitRootAndCountsOnlyOddDivisions() {
    final int[] divisions = {1, 2, 17, 127, 16511, 2113663, 270549119, 4, 6, 8, 10, 12, 13};
    final byte[] payload = new SirixDeweyID(divisions).toBytes();
    final byte[] slot = new byte[payload.length + 2];
    slot[0] = 4;
    System.arraycopy(payload, 0, slot, 1, payload.length);
    slot[slot.length - 1] = 8;
    final SirixDeweyID decoded = new SirixDeweyID(slot, 1, payload.length);
    assertArrayEquals(divisions, decoded.getDivisionValues());
    assertEquals(6, decoded.getLevel());
    assertEquals(0, new SirixDeweyID(slot, 1, 0).getLevel());
    assertArrayEquals(new int[] {1, 3}, new SirixDeweyID(slot, 0, 1).getDivisionValues());
  }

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
  void boundedInsertionStaysStrictlyBetweenAdjacentRefinedBounds() {
    // Ordered sibling bounds are the oracle, including each nonstructural prefix.
    for (final String prefix : new String[] {"1.", "1.17.", "1.0.", "1.1.", "1.1.0."}) {
      for (int division = 3; division < 32; division += 2) {
        final SirixDeweyID left = new SirixDeweyID(prefix + division);
        final SirixDeweyID right = new SirixDeweyID(prefix + (division + 3) + ".17");
        final SirixDeweyID between = SirixDeweyID.newBetween(left, right);
        assertTrue(left.compareTo(between) < 0, () -> left + " < " + between);
        assertTrue(between.compareTo(right) < 0, () -> between + " < " + right);
        assertEquals(left.getParent(), between.getParent());
      }
    }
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
}
