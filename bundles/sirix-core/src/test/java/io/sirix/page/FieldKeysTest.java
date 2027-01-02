/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.page.pax.VarInt;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** {@link FieldKeys} says of every field what the page says when it is asked for each key alone. */
final class FieldKeysTest {

  private static final int FRAME = 64 * 1024;
  private static final long PAGE_KEY = 3;
  private static final long FIRST_KEY = PAGE_KEY << PageLayout.SLOT_COUNT_EXPONENT;

  private final int[] names = new int[2];
  private final long[] parents = new long[2];
  private final int[] paths = new int[2];

  @ParameterizedTest
  @ValueSource(ints = {48, 49, 50, 51, 52, 53})
  void keysOfAFieldAreThoseOfTheRecord(final int kind) {
    final Random random = new Random(kind);
    for (int round = 0; round < 500; round++) {
      final int slot = random.nextInt(PageLayout.SLOT_COUNT);
      final long nodeKey = FIRST_KEY + slot;
      final long parent = switch (random.nextInt(4)) {
        case 0 -> -1;
        case 1 -> random.nextLong(1L << 50);
        default -> nodeKey - random.nextInt(1_000);
      };
      final int name = random.nextInt() >> random.nextInt(Integer.SIZE);
      final long path = random.nextInt(8) == 0
          ? -1
          : random.nextInt(Integer.MAX_VALUE) >> random.nextInt(Integer.SIZE - 1);
      read(record(kind, nodeKey, parent, name, path), slot, kind, random.nextBoolean());
      assertEquals(parent, parents[1]);
      assertEquals(name, names[1]);
      assertEquals(path > 0
          ? path
          : FieldKeys.NO_PATH, paths[1]);
    }
  }

  @Test
  void aPathBeyondAnIntIsNone() {
    final long nodeKey = FIRST_KEY + 7;
    read(record(50, nodeKey, 5, 9, Integer.MAX_VALUE), 7, 50, false);
    assertEquals(Integer.MAX_VALUE, paths[1]);
    read(record(50, nodeKey, 5, 9, 1L + Integer.MAX_VALUE), 7, 50, false);
    assertEquals(FieldKeys.NO_PATH, paths[1]);
    read(record(50, nodeKey, 5, 9, 0), 7, 50, false);
    assertEquals(FieldKeys.NO_PATH, paths[1]);
  }

  @Test
  void aNumberOfAnyLengthIsReadUpToTheEndOfTheMemory() {
    final byte[] bytes = new byte[32];
    for (int shift = 0; shift < Long.SIZE; shift++) {
      for (final long value : new long[] {1L << shift, (1L << shift) - 1, -1L >>> shift}) {
        for (int behind = 0; behind < 9; behind++) {
          Arrays.fill(bytes, (byte) 0xFF);
          final int length = VarInt.writeUnsigned(bytes, 3, value) - 3;
          final MemorySegment memory = MemorySegment.ofArray(bytes).asSlice(0, 3 + length + behind);
          assertEquals(value, FieldKeys.varint(memory, 3), value + " with " + behind + " bytes behind it");
        }
      }
    }
  }

  @Test
  void aNumberWithoutAnEndIsRefused() {
    final byte[] bytes = new byte[32];
    Arrays.fill(bytes, (byte) 0xFF);
    final MemorySegment memory = MemorySegment.ofArray(bytes);
    assertThrows(IllegalStateException.class, () -> FieldKeys.varint(memory, 0));
  }

  /** The record alone on its page, with other bytes behind it or as the last ones of the frame. */
  private void read(final byte[] record, final int slot, final int kind, final boolean atTheEnd) {
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment page = arena.allocate(atTheEnd
          ? PageLayout.HEAP_START + 100 + record.length
          : FRAME, 8);
      page.fill((byte) 0xA5);
      PageLayout.initializePage(page, PAGE_KEY, 1, (byte) 0, false);
      MemorySegment.copy(record, 0, page, ValueLayout.JAVA_BYTE, PageLayout.HEAP_START + 100,
          record.length);
      PageLayout.setDirEntry(page, slot, 100, record.length, kind);
      FieldKeys.read(page, slot, kind, FIRST_KEY + slot, 1, names, parents, paths);
    }
  }

  private static byte[] record(final int kind, final long nodeKey, final long parent, final int name,
      final long path) {
    final int fields = NodeFieldLayout.fieldCountForKind(kind);
    final byte[] record = new byte[1 + fields + fields * 10];
    record[0] = (byte) kind;
    final int data = 1 + fields;
    int to = data;
    final int nameField = kind < 52
        ? 3
        : 5;
    for (int field = 0; field < fields; field++) {
      record[1 + field] = (byte) (to - data);
      if (field == 0) {
        to = link(record, to, parent, nodeKey);
      } else if (field == nameField) {
        to = VarInt.writeSigned(record, to, name);
      } else if (field == nameField + 1) {
        to = link(record, to, path, nodeKey);
      } else {
        to = link(record, to, nodeKey + 300L * field, nodeKey);
      }
    }
    return Arrays.copyOf(record, to);
  }

  private static int link(final byte[] record, final int to, final long target, final long nodeKey) {
    final long delta = target - nodeKey;
    return VarInt.writeUnsigned(record, to, target == -1
        ? 0
        : (delta << 1 ^ delta >> 63) + 1);
  }
}
