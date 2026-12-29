/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

/**
 * What a page of rows says of one slot, for a scan that goes from slot to slot and stands on none
 * (FMT-274, rule 1). A caller asks for the run of a slot once and then for as much of the record as
 * it needs; nothing is allocated but a text that is handed out. The answers are those of the
 * slotted form, also where a record has not what is asked for: a slot with a removed marker is
 * there and has kind 0.
 */
public final class RowSlots {

  /** The value is no 64-bit integer, or it is not on the page. */
  public static final long NO_INTEGER = Long.MIN_VALUE;

  private static final int NOT_YET = 0;
  private static final int NOWHERE = -1;
  private static final int[] NO_NAMES = new int[0];

  /**
   * For each shape of the page how many of its records were looked at, and the first that has the
   * name.
   */
  private static final class Names {
    private static final ThreadLocal<Names> SCRATCH = ThreadLocal.withInitial(Names::new);

    private int[] looked = new int[32];
    private int[] found = new int[32];

    private void reset(final int shapes) {
      if (looked.length < shapes) {
        looked = new int[Math.max(shapes, 2 * looked.length)];
        found = new int[looked.length];
      }
      Arrays.fill(looked, 0, shapes, NOT_YET);
      Arrays.fill(found, 0, shapes, NOWHERE);
    }
  }

  private RowSlots() {}

  /** The run that covers a slot, which is negative, or a number that is not. */
  public static long run(final RowPage page, final int slot) {
    return page.run(slot);
  }

  private static int entryAt(final RowPage page, final long run, final int slot) {
    return (int) page.word(page.shapeAt(RowPage.shape(run))) + (slot - RowPage.rowSlot(run)) * ShapeEntry.LONGS;
  }

  /** The kind that the slot directory of the slotted form has: 0 for a removed marker. */
  public static int directoryKind(final RowPage page, final long run, final int slot) {
    final int kind = ShapeEntry.kind(page.entries()[entryAt(page, run, slot)]);
    return kind == RowRecordKinds.REMOVED
        ? 0
        : kind;
  }

  /** The name key, or -1 when the record has no name. */
  public static int nameKey(final RowPage page, final long run, final int slot) {
    final int entry = entryAt(page, run, slot);
    final long[] entries = page.entries();
    return RowRecordKinds.has(ShapeEntry.kind(entries[entry]), RowRecordKinds.NAME)
        ? ShapeEntry.nameKey(entries[entry + ShapeEntry.NAME])
        : -1;
  }

  /** The path node key, or -1 when the record has none. */
  public static long pathNodeKey(final RowPage page, final long run, final int slot) {
    final long head = page.entries()[entryAt(page, run, slot)];
    return RowRecordKinds.has(ShapeEntry.kind(head), RowRecordKinds.PATH)
        ? ShapeEntry.pathNodeKey(head)
        : -1;
  }

  /** The node key of the parent, or -1. */
  public static long parentKey(final RowPage page, final long run, final int slot) {
    final int entry = entryAt(page, run, slot);
    return ShapeEntry.kind(page.entries()[entry]) == RowRecordKinds.REMOVED
        ? RowRecords.NO_LINK
        : link(page, run, slot, ShapeEntry.parent(page.entries()[entry + ShapeEntry.NAME]), RowRecords.PARENT);
  }

  /** The node key of the first child, or -1. */
  public static long firstChildKey(final RowPage page, final long run, final int slot) {
    final long links = page.entries()[entryAt(page, run, slot) + ShapeEntry.LINKS];
    return link(page, run, slot, ShapeEntry.firstChild(links), RowRecords.FIRST);
  }

  /** The node key of the last child, or -1. */
  public static long lastChildKey(final RowPage page, final long run, final int slot) {
    final long links = page.entries()[entryAt(page, run, slot) + ShapeEntry.LINKS];
    return link(page, run, slot, ShapeEntry.lastChild(links), RowRecords.LAST);
  }

  private static long link(final RowPage page, final long run, final int slot, final int stored, final int link) {
    final long key = page.firstKey() + slot;
    if (stored > ShapeEntry.IN_LANE) {
      return page.requireKey(key + stored);
    }
    if (stored == ShapeEntry.NONE) {
      return RowRecords.NO_LINK;
    }
    final long lanesAndBody = page.word(page.shapeAt(RowPage.shape(run)) + (long) Long.BYTES);
    final int lanes = (int) lanesAndBody;
    final long body = lanesAndBody >>> 32;
    return stored == ShapeEntry.LISTED
        ? page.requireKey(key + page.listed(lanes, body, slot, link))
        : page.rootLink(lanes, body, link, RowPage.row(run), page.firstKey() + RowPage.rowSlot(run));
  }

  /** The number of children. */
  public static long childCount(final RowPage page, final long run, final int slot) {
    final int stored = ShapeEntry.childCount(page.entries()[entryAt(page, run, slot) + ShapeEntry.COUNTS]);
    if (stored != ShapeEntry.COUNT_LISTED) {
      return stored;
    }
    final long lanesAndBody = page.word(page.shapeAt(RowPage.shape(run)) + (long) Long.BYTES);
    return page.listed((int) lanesAndBody, lanesAndBody >>> 32, slot, RowPageLayout.LISTED_CHILDREN);
  }

  /** The value class of a record, {@link ValueClass#NONE} for one without a value. */
  public static int valueClass(final RowPage page, final long run, final int slot) {
    return ShapeEntry.valueClass(page.entries()[entryAt(page, run, slot)]);
  }

  /** Whether the value of a record is in its overflow page. */
  public static boolean hasOverflowValue(final RowPage page, final long run, final int slot) {
    return ValueClass.isOverflow(valueClass(page, run, slot));
  }

  /**
   * Where the page has the value of a record that has one there, for the methods of {@link RowPage}.
   */
  public static long valueReference(final RowPage page, final long run, final int slot) {
    final long shape = page.shapeAt(RowPage.shape(run));
    final long entryAndValues = page.word(shape);
    final long head = page.entries()[(int) entryAndValues + (slot - RowPage.rowSlot(run)) * ShapeEntry.LONGS];
    return RowPage.reference(ShapeEntry.valueClass(head),
        (int) (entryAndValues >>> 32) + ShapeEntry.valueIndex(head) * RowPage.VALUE_BYTES,
        (int) (page.word(shape + Long.BYTES) >>> 32), RowPage.rank(run));
  }

  /** The value of a boolean. */
  public static boolean booleanValue(final RowPage page, final long run, final int slot) {
    return page.number(valueReference(page, run, slot)) != 0;
  }

  /** The value of a number that is an {@code int} or a {@code long}, or {@link #NO_INTEGER}. */
  public static long integerValue(final RowPage page, final long run, final int slot) {
    final int valueClass = valueClass(page, run, slot);
    return valueClass == ValueClass.INTEGER || valueClass == ValueClass.LONG
        ? page.number(valueReference(page, run, slot))
        : NO_INTEGER;
  }

  /** The bits of a number of class {@link ValueClass#DOUBLE}. */
  public static long doubleBits(final RowPage page, final long run, final int slot) {
    return page.number(valueReference(page, run, slot));
  }

  /** The memory of the page, for {@link #placeOfBytes}. */
  public static MemorySegment memory(final RowPage page) {
    return page.frame();
  }

  /**
   * Where the bytes of a value start in {@link #memory}: of a text, or of a number that is stored as
   * its tag and what stands behind it. In the high 32 bits their number.
   */
  public static long placeOfBytes(final RowPage page, final long run, final int slot) {
    return page.findText(valueReference(page, run, slot));
  }

  /** The bytes of a text, or {@code null} when they are in an overflow page. */
  public static byte @Nullable [] text(final RowPage page, final long run, final int slot) {
    return hasOverflowValue(page, run, slot)
        ? null
        : page.text(valueReference(page, run, slot));
  }

  /**
   * One word of the bitmap of the slots that rows cover, removed markers included.
   *
   * @param word 0 to 15
   */
  public static long coveredWord(final RowPage page, final int word) {
    final int first = word << 6;
    final int end = first + Long.SIZE;
    long bits = 0;
    for (int slot = first; slot < end;) {
      final long run = page.run(slot);
      if (run >= 0) {
        slot++;
        continue;
      }
      final int last = Math.min(RowPage.last(run), end - 1);
      bits |= -1L >>> Long.SIZE - 1 - (last - slot) << slot;
      slot = last + 1;
    }
    return bits;
  }

  /**
   * Mark the slots of a name.
   *
   * @param bitmap 16 words
   * @return how many there are
   */
  public static int addSlotsOfName(final RowPage page, final int nameKey, final long[] bitmap) {
    final Names names = Names.SCRATCH.get();
    names.reset(page.usedShapes());
    final long[] entries = page.entries();
    int count = 0;
    for (int slot = 0; slot < RowRecords.SLOTS;) {
      final long run = page.run(slot);
      if (run >= 0) {
        slot++;
        continue;
      }
      final int shape = RowPage.shape(run);
      final int entry = (int) page.word(page.shapeAt(shape));
      final int rowSlot = RowPage.rowSlot(run);
      final int from = slot - rowSlot;
      final int end = RowPage.last(run) - rowSlot + 1;
      // What a run has of its row can be less than the shape, so a shape is looked at as far as one needs
      // it.
      for (int record = names.looked[shape]; record < end; record++) {
        if (names.found[shape] == NOWHERE && isNamed(entries, entry + record * ShapeEntry.LONGS, nameKey)) {
          names.found[shape] = record;
        }
      }
      names.looked[shape] = Math.max(names.looked[shape], end);
      final int found = names.found[shape];
      if (found != NOWHERE) {
        for (int record = Math.max(from, found); record < end; record++) {
          if (isNamed(entries, entry + record * ShapeEntry.LONGS, nameKey)) {
            final int named = rowSlot + record;
            bitmap[named >>> 6] |= 1L << named;
            count++;
          }
        }
      }
      slot = rowSlot + end;
    }
    return count;
  }

  private static boolean isNamed(final long[] entries, final int entry, final int nameKey) {
    return ShapeEntry.nameKey(entries[entry + ShapeEntry.NAME]) == nameKey
        && RowRecordKinds.has(ShapeEntry.kind(entries[entry]), RowRecordKinds.NAME);
  }

  /** The different name keys of the page in the order of their first slots. */
  public static int[] nameKeys(final RowPage page) {
    final Names names = Names.SCRATCH.get();
    names.reset(page.usedShapes());
    final long[] entries = page.entries();
    int[] found = NO_NAMES;
    int count = 0;
    for (int slot = 0; slot < RowRecords.SLOTS;) {
      final long run = page.run(slot);
      if (run >= 0) {
        slot++;
        continue;
      }
      final int shape = RowPage.shape(run);
      final int entry = (int) page.word(page.shapeAt(shape));
      final int rowSlot = RowPage.rowSlot(run);
      final int end = RowPage.last(run) - rowSlot + 1;
      final int from = slot - rowSlot;
      // Rows of a shape have the same names; only one that lacks its front may have hidden some before.
      if (names.looked[shape] < end || from > names.found[shape]) {
        for (int record = from; record < end; record++) {
          final int at = entry + record * ShapeEntry.LONGS;
          if (!RowRecordKinds.has(ShapeEntry.kind(entries[at]), RowRecordKinds.NAME)) {
            continue;
          }
          final int name = ShapeEntry.nameKey(entries[at + ShapeEntry.NAME]);
          if (indexOf(found, count, name) < 0) {
            if (count == found.length) {
              found = Arrays.copyOf(found, Math.max(8, 2 * count));
            }
            found[count++] = name;
          }
        }
        if (from == 0) {
          names.looked[shape] = Math.max(names.looked[shape], end);
          names.found[shape] = RowRecords.SLOTS;
        }
      }
      slot = rowSlot + end;
    }
    return Arrays.copyOf(found, count);
  }

  private static int indexOf(final int[] names, final int count, final int name) {
    for (int i = 0; i < count; i++) {
      if (names[i] == name) {
        return i;
      }
    }
    return -1;
  }
}
