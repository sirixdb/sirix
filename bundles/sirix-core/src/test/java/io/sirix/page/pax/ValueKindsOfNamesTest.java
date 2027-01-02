/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import io.sirix.ClosingExtension;
import io.sirix.node.NodeKind;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteOrder;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Whether every member of a page under one name is a text or null (QRY-208): what a page has to
 * prove before the summary of its texts may stand for all its values.
 */
@Verifies("QRY-208")
final class ValueKindsOfNamesTest {

  @RegisterExtension
  static final ClosingExtension OWNED = new ClosingExtension();

  private static final int NAME = 7;
  private static final int OTHER = 9;

  /** A page body's slot directory for nodes of these kinds. */
  private static byte[] directory(final NodeKind... kinds) {
    final byte[] directory = new byte[2 * kinds.length];
    for (int slot = 0; slot < kinds.length; slot++) {
      directory[2 * slot] = (byte) 0xFF; // the other bits are lengths and must not matter
      directory[2 * slot + 1] = (byte) (kinds[slot].getId() | 0xC0);
    }
    return directory;
  }

  /** A table with the names of the members, in slot order; the slots themselves do not matter. */
  private static RegionTable named(final int... names) {
    final int[] slots = new int[names.length];
    for (int i = 0; i < slots.length; i++) {
      slots[i] = i;
    }
    final RegionTable table = OWNED.own(new RegionTable());
    table.set(RegionTable.KIND_OBJECT_KEY_NAMEKEY, ObjectKeyNameKeyRegion.encode(names, slots, names.length));
    return table;
  }

  @Test
  void textsAndNullsProveIt() {
    final RegionTable table = named(NAME, OTHER, NAME);
    table.noteValueKinds(directory(NodeKind.OBJECT, NodeKind.OBJECT_NAMED_STRING, NodeKind.OBJECT_NAMED_NUMBER,
        NodeKind.OBJECT, NodeKind.OBJECT_NAMED_NULL), 5);

    assertTrue(table.knowsValueKinds());
    assertTrue(table.holdsOnlyTextOrNull(NAME));
    assertFalse(table.holdsOnlyTextOrNull(OTHER));
    assertTrue(table.holdsOnlyTextOrNull(12345), "a name without a member on the page");
  }

  @ParameterizedTest
  @EnumSource(names = {"OBJECT_NAMED_BOOLEAN", "OBJECT_NAMED_NUMBER", "OBJECT_NAMED_OBJECT", "OBJECT_NAMED_ARRAY"})
  void oneOtherValueDisprovesIt(final NodeKind kind) {
    final RegionTable table = named(NAME, NAME, OTHER);
    table.noteValueKinds(directory(NodeKind.OBJECT_NAMED_STRING, kind, NodeKind.OBJECT_NAMED_STRING), 3);

    assertFalse(table.holdsOnlyTextOrNull(NAME));
    assertTrue(table.holdsOnlyTextOrNull(OTHER));
  }

  /** With more names than there are bits the last ones answer together, on the safe side. */
  @Test
  void manyNamesShareTheLastBitOnTheSafeSide() {
    final int[] names = new int[70];
    final NodeKind[] kinds = new NodeKind[names.length];
    for (int i = 0; i < names.length; i++) {
      names[i] = 100 + i;
      kinds[i] = i == 66
          ? NodeKind.OBJECT_NAMED_NUMBER
          : NodeKind.OBJECT_NAMED_STRING;
    }
    final RegionTable table = named(names);
    table.noteValueKinds(directory(kinds), kinds.length);

    assertFalse(table.holdsOnlyTextOrNull(166));
    int proven = 0;
    for (final int name : names) {
      if (table.holdsOnlyTextOrNull(name)) {
        proven++;
      }
    }
    assertTrue(proven >= 63,
        "only the names that share a bit with it may lose their proof, but " + proven + " have one");
  }

  @Test
  void aDirectoryOfAnotherPageProvesNothing() {
    for (final int members : new int[] {1, 3}) {
      final RegionTable table = named(NAME, NAME);
      final NodeKind[] kinds = new NodeKind[members];
      Arrays.fill(kinds, NodeKind.OBJECT_NAMED_STRING);
      table.noteValueKinds(directory(kinds), members);

      assertFalse(table.holdsOnlyTextOrNull(NAME), members + " members in the directory, 2 in the column");
    }
  }

  @Test
  void whatIsNotKnownIsNotProven() {
    assertFalse(named(NAME).knowsValueKinds());
    assertFalse(named(NAME).holdsOnlyTextOrNull(NAME));

    final RegionTable withoutNames = OWNED.own(new RegionTable());
    withoutNames.noteValueKinds(directory(NodeKind.OBJECT_NAMED_STRING), 1);
    assertFalse(withoutNames.knowsValueKinds());
    assertFalse(withoutNames.holdsOnlyTextOrNull(NAME));

    final RegionTable emptyNames = OWNED.own(new RegionTable());
    emptyNames.set(RegionTable.KIND_OBJECT_KEY_NAMEKEY, new byte[0]);
    emptyNames.noteValueKinds(directory(NodeKind.OBJECT_NAMED_STRING), 1);
    assertFalse(emptyNames.knowsValueKinds());
    assertFalse(emptyNames.holdsOnlyTextOrNull(NAME));
  }

  /** The column has more numbers than its names; none of them is a name of the page. */
  @Test
  void aNumberBehindTheNamesIsNoName() {
    final RegionTable table = named(NAME, OTHER, NAME);
    final MemorySegment column = table.payload(RegionTable.KIND_OBJECT_KEY_NAMEKEY);
    for (long offset = 0; offset + Integer.BYTES <= column.byteSize(); offset++) {
      final int number = column.get(ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN), offset);
      assertEquals(number == NAME || number == OTHER, ObjectKeyNameKeyRegion.isNameIn(column, number, -1L),
          "the number at byte " + offset);
    }
  }

  @Test
  void aPageWithoutMembersProvesEveryName() {
    final RegionTable table = named();
    table.noteValueKinds(directory(NodeKind.OBJECT, NodeKind.ARRAY), 2);

    assertTrue(table.holdsOnlyTextOrNull(NAME));
  }
}
