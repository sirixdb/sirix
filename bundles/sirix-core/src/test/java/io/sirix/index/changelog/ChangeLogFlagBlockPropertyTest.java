package io.sirix.index.changelog;

import io.sirix.page.pax.VarInt;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-238: sequences of changes to one flag block against a sorted map. */
@Verifies("FMT-238")
final class ChangeLogFlagBlockPropertyTest {
  private static final int SLOT = ChangeLogStorage.CHUNK_BYTES;

  @Property(tries = 400)
  void aBlockIsTheMapOfItsChanges(@ForAll final long seed, @ForAll @IntRange(min = 1, max = 40) final int columns,
      @ForAll @IntRange(min = 1, max = 60) final int distinct, @ForAll @IntRange(max = 1024) final int size) {
    changes(new Random(seed), columns, distinct, size);
  }

  /** Nearly every record has a row of its own, so that many rows share parts outside part 0. */
  @Property(tries = 60)
  void manyRowsReadBack(@ForAll final long seed, @ForAll @IntRange(min = 20, max = 800) final int columns,
      @ForAll @IntRange(min = 50, max = 1024) final int size) {
    changes(new Random(seed), columns, size, size);
  }

  @Property(tries = 40)
  void rowsOutsideTheFirstPartReadBack(@ForAll final long seed,
      @ForAll @IntRange(min = 2000, max = 12_000) final int columns,
      @ForAll @IntRange(min = 1, max = 6) final int distinct, @ForAll @IntRange(max = 12) final int size) {
    changes(new Random(seed), columns, distinct, size);
  }

  static void changes(final Random random, final int columns, final int distinct, final int size) {
    final List<byte[]> rows = new ArrayList<>(distinct);
    for (int i = 0; i < distinct; i++) {
      rows.add(row(random, columns));
    }
    final TreeMap<Integer, byte[]> model = new TreeMap<>();
    byte[][] stored = {};
    for (int round = 0; round < 4; round++) {
      final ChangeLogFlagBlock block = load(stored, columns);
      final int before = model.size();
      final int changes = round == 0
          ? size
          : random.nextInt(1 + Math.max(4, size / 4));
      final int stride = 1 + random.nextInt(9);
      for (int i = 0; i < changes; i++) {
        final int offset = random.nextInt(4) == 0
            ? random.nextInt(ChangeLogFlagBlock.RECORDS)
            : i * stride % ChangeLogFlagBlock.RECORDS;
        final byte[] row = round > 0 && random.nextInt(2) == 0
            ? null
            : rows.get(random.nextInt(distinct));
        block.set(offset, row == null
            ? null
            : packed(row));
        if (row == null) {
          model.remove(offset);
        } else {
          model.put(offset, row);
        }
      }
      if (round == 3) {
        new ArrayList<>(model.keySet()).forEach(offset -> block.set(offset, null));
        model.clear();
      }
      final byte[][] next = parts(block);
      check(model, next, columns, round == 0);
      if (round > 0 && next.length > 1 && stored.length > 1) {
        assertTrue(changed(stored, next) <= 1 + 2 * changes * ChangeLogFlagBlock.rowParts(columns),
            "part 0 and at most two rows per changed record, " + before + " records before");
      }
      stored = next;
    }
    assertEquals(0, stored.length, "a block without records has no parts");
  }

  /** Reads {@code stored} back through the lookup and through the writer's reader. */
  private static void check(final Map<Integer, byte[]> model, final byte[][] stored, final int columns,
      final boolean built) {
    final Set<List<Byte>> distinct = new HashSet<>();
    model.values().forEach(row -> distinct.add(boxed(row)));
    assertEquals(model.size(), load(stored, columns).records());
    for (int offset = 0; offset < ChangeLogFlagBlock.RECORDS; offset++) {
      final byte[] expected = model.get(offset);
      final byte[] actual = lookup(stored, columns, offset);
      if (expected == null) {
        assertNull(actual);
      } else {
        assertArrayEquals(expected, actual);
      }
    }
    if (stored.length > 1) {
      final int rows =
          (int) VarInt.readUnsigned(ChangeLogTestData.nativeCopy(stored[0]), VarInt.sizeOfUnsigned(model.size()));
      assertTrue(built
          ? rows == distinct.size()
          : rows >= distinct.size() && rows <= model.size(), rows + " rows for " + distinct.size() + " flag sets");
      final int perPart = ChangeLogFlagBlock.rowsPerPart(columns);
      assertEquals(1 + (rows + perPart - 1) / perPart * ChangeLogFlagBlock.rowParts(columns), stored.length);
      assertTrue(stored[0].length + rows * ChangeLogFlagBlock.rowBytes(columns) > SLOT,
          "rows leave part 0 only if they do not fit");
    }
    for (final byte[] part : stored) {
      assertTrue(part.length > 0 && part.length <= SLOT);
    }
  }

  static byte @Nullable [] lookup(final byte[][] stored, final int columns, final int offset) {
    if (stored.length == 0) {
      return null;
    }
    final ChangeLogFlagBlock.Index index = new ChangeLogFlagBlock.Index();
    index.reset(columns);
    // In a leaf other slots lie around part 0. No field of it may be continued by their bytes.
    final int from = 13;
    final byte[] slots = new byte[from + stored[0].length + 24];
    Arrays.fill(slots, (byte) 0xff);
    System.arraycopy(stored[0], 0, slots, from, stored[0].length);
    final int row = index.locate(ChangeLogTestData.nativeCopy(slots), from, stored[0].length, offset);
    if (row == ChangeLogFlagBlock.ABSENT) {
      return null;
    }
    final long[] lane = new long[ChangeLogFlagBlock.LANE];
    if (index.rowsInside()) {
      return ChangeLogFlagBlock.decodeRow(slots, index.rowAt(row), columns, lane);
    }
    return ChangeLogFlagBlock.decodeRow(ChangeLogFlagBlock.readGroup((part, _) -> part < stored.length
        ? stored[part]
        : null, row, index.rows(), columns), ChangeLogFlagBlock.rowInGroup(row, columns), columns, lane);
  }

  /** The stored form of an expanded row. */
  static byte[] packed(final byte[] row) {
    final byte[] packed = new byte[ChangeLogFlagBlock.rowBytes(row.length - 1)];
    ChangeLogFlagBlock.packRow(row[0] == ChangeLogFlagBlock.OBJECT, Arrays.copyOfRange(row, 1, row.length),
        new long[ChangeLogFlagBlock.LANE], packed);
    return packed;
  }

  static ChangeLogFlagBlock load(final byte[][] stored, final int columns) {
    final ChangeLogFlagBlock block = new ChangeLogFlagBlock(columns);
    load(block, stored);
    return block;
  }

  static void load(final ChangeLogFlagBlock block, final byte[][] stored) {
    if (stored.length != 0) {
      final MemorySegment index = ChangeLogTestData.nativeCopy(stored[0]);
      block.loadIndex(index);
      block.loadRows((part, _) -> part < stored.length
          ? stored[part]
          : null);
    }
  }

  static byte[][] parts(final ChangeLogFlagBlock block) {
    final byte[][] parts = new byte[block.parts()][];
    for (int part = 0; part < parts.length; part++) {
      parts[part] = part(block, part);
    }
    return parts;
  }

  static byte[] part(final ChangeLogFlagBlock block, final int number) {
    final byte[] slot = new byte[SLOT];
    Arrays.fill(slot, (byte) 0x5a); // the block must not rely on what the slot held before
    return Arrays.copyOf(slot, block.part(number, slot));
  }

  private static int changed(final byte[][] before, final byte[][] after) {
    int changed = 0;
    for (int part = 0; part < after.length; part++) {
      if (part >= before.length || !Arrays.equals(before[part], after[part])) {
        changed++;
      }
    }
    return changed;
  }

  private static byte[] row(final Random random, final int columns) {
    final byte[] row = new byte[columns + 1];
    row[0] = (byte) (random.nextInt(4) == 0
        ? 2
        : 1);
    for (int i = random.nextInt(4); i >= 0; i--) {
      row[1 + random.nextInt(columns)] = (byte) (2 * (1 + random.nextInt(7)));
    }
    return row;
  }

  private static List<Byte> boxed(final byte[] row) {
    final List<Byte> list = new ArrayList<>(row.length);
    for (final byte value : Objects.requireNonNull(row)) {
      list.add(value);
    }
    return list;
  }
}
