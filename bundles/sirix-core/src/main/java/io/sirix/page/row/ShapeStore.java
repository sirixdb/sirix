/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import it.unimi.dsi.fastutil.HashCommon;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Arrays;

/**
 * The memory of a shape table. It only grows: what a {@link ShapeTable} covers is never written
 * again, so tables of several revisions share one store and are read without a lock.
 *
 * <p>
 * Writers of a store hold its monitor. A writer whose table does not end where the store ends takes
 * a copy: somebody else, such as a transaction that was rolled back, has added shapes behind it.
 *
 * <p>
 * The store of a {@link ShapeLoader} has a place in the directory for every shape of the table and takes them in the order in
 * which they are asked for. Nobody looks for a shape by its records there, so it has no {@link #slots}.
 */
final class ShapeStore {

  private static final int FIRST_SHAPES = 64;
  private static final int FIRST_RECORDS = 512;
  private static final int FIRST_FIELDS = 64;
  private static final int FIRST_LOADED_RECORDS = 64;
  private static final VarHandle DIRECTORY = MethodHandles.arrayElementVarHandle(long[].class);

  // An entry of the directory: up to 1,024 values, records, and records in which something can be listed, the units behind the records
  // (ShapeExtension), and the first record, for which 20 bits are left: a table has no more than 2^20 units.
  private static final int RECORDS_SHIFT = 11;
  private static final int LISTED_SHIFT = 22;
  private static final int BEHIND_SHIFT = 33;
  private static final int FIRST_SHIFT = 44;
  private static final int COUNT_MASK = (1 << RECORDS_SHIFT) - 1;

  /** What {@link #fieldOfValue} has for a value in an overflow page, which is in no column. */
  static final int NO_FIELD = -1;
  static final int FIELD_SHIFT = 7;
  static final int CLASS_MASK = (1 << FIELD_SHIFT) - 1;

  /** {@link ShapeEntry} records of all shapes, one shape behind the other, each with its {@link ShapeExtension}. */
  final long[] entries;
  /**
   * For each shape: its first record, the number of its records up to the last one that has something in the list of a page,
   * the number of its records, that of its values, and what stands behind the records. It is 0 for a shape that is not loaded.
   */
  final long[] directory;
  /**
   * For each value, those of one shape behind those of the other, its field above {@link #FIELD_SHIFT} bits and its class
   * below. A field is a path node key with a value class, which makes a column of a page (FMT-262). A reader that numbers the
   * columns of a page reads four bytes for a value here, and in {@link #entries} it would read half a cache line.
   */
  final int[] fieldOfValue;
  /** For each shape its first value in {@link #fieldOfValue}. */
  final int[] firstValue;
  /** For each shape its {@link ShapeCodec#hash}. */
  final long[] hashes;
  /** Open addressing by hash: the number of a shape plus 1, 0 for a free slot. */
  final int[] slots;

  /** The shapes in the store and the units that they take, each the room of a record; guarded by the monitor. */
  int shapes;
  int records;
  private int values;

  /** How many fields there are. The fields of shapes that a copy did not take are still counted. */
  int fields;
  private long[] keyOfField;
  /** Open addressing: a field plus 1, 0 for a free slot. */
  private int[] slotsOfFields;

  private ShapeStore(final int shapes, final int records, final boolean isSearched) {
    keyOfField = new long[FIRST_FIELDS];
    slotsOfFields = new int[2 * FIRST_FIELDS];
    entries = new long[records * ShapeEntry.LONGS];
    directory = new long[shapes];
    // A shape has at most as many values as records.
    fieldOfValue = new int[records];
    firstValue = new int[shapes];
    hashes = new long[isSearched
        ? shapes
        : 0];
    slots = new int[2 * hashes.length];
  }

  /** The shapes of another store in larger arrays. The places of the shapes are in the same arrays. */
  private ShapeStore(final ShapeStore smaller, final int room) {
    entries = Arrays.copyOf(smaller.entries, room * ShapeEntry.LONGS);
    directory = smaller.directory;
    fieldOfValue = Arrays.copyOf(smaller.fieldOfValue, room);
    firstValue = smaller.firstValue;
    hashes = smaller.hashes;
    slots = smaller.slots;
    shapes = smaller.shapes;
    records = smaller.records;
    values = smaller.values;
    fields = smaller.fields;
    keyOfField = smaller.keyOfField;
    slotsOfFields = smaller.slotsOfFields;
  }

  static ShapeStore empty() {
    return new ShapeStore(FIRST_SHAPES, FIRST_RECORDS, true);
  }

  /** A store without a shape that has room for so many. */
  static ShapeStore withRoom(final int shapes, final int records) {
    return new ShapeStore(roomFor(FIRST_SHAPES, shapes), roomFor(FIRST_RECORDS, records), true);
  }

  /** A store for the shapes of a table with so many, none of which is loaded. Room for records comes with the first of them. */
  static ShapeStore toLoad(final int shapes) {
    return new ShapeStore(shapes, 0, false);
  }

  /**
   * Whether a shape is loaded. Who learns it here sees the shape. A larger copy of this store has the same directory. The shape for which
   * it was made has no room here, and all that came later stand behind that one, so its end tells whether this store has a shape.
   */
  // Sonar S1905: the cast to long is the call-site type of the handle read. Without it the call no
  // longer matches the handle exactly.
  @SuppressWarnings("java:S1905")
  boolean has(final int shape) {
    final long found = (long) DIRECTORY.getAcquire(directory, shape);
    return found != 0 && endOf(found) <= fieldOfValue.length;
  }

  /**
   * This store with room for more records: a larger copy, in which every shape stands where it stands here. It has twice the room, so
   * what a reader pays grows with what it asked for, but not more than all shapes of the table need. The caller puts the next shape into
   * the copy, and nothing into this store any more.
   *
   * @param moreRecords the records of the next shape
   * @param wantedRecords how many more records what is being loaded seems to have, at least those of the next shape
   * @param expectedRecords how many records all shapes seem to have, 0 if that is not known
   * @param isAllWanted whether every shape will be loaded, so that the room for all of them can be taken at once
   */
  ShapeStore withRoomForLoaded(final int moreRecords, final int wantedRecords, final int expectedRecords,
      final boolean isAllWanted) {
    final int room = fieldOfValue.length;
    if (records + moreRecords <= room) {
      return this;
    }
    final int larger = expectedRecords > room && (isAllWanted || expectedRecords < 2 * room)
        ? expectedRecords
        : 2 * room;
    return new ShapeStore(this, Math.max(Math.max(FIRST_LOADED_RECORDS, records + wantedRecords), larger));
  }

  /** A larger store with the first shapes of this one. */
  ShapeStore copy(final int keptShapes, final int neededShapes, final int neededRecords) {
    final int keptRecords = keptShapes == 0
        ? 0
        : endOf(directory[keptShapes - 1]);
    final ShapeStore copy =
        new ShapeStore(roomFor(FIRST_SHAPES, neededShapes), roomFor(FIRST_RECORDS, neededRecords), true);
    System.arraycopy(entries, 0, copy.entries, 0, keptRecords * ShapeEntry.LONGS);
    System.arraycopy(directory, 0, copy.directory, 0, keptShapes);
    System.arraycopy(hashes, 0, copy.hashes, 0, keptShapes);
    final int keptValues = keptShapes == 0
        ? 0
        : firstValue[keptShapes - 1] + valuesOf(directory[keptShapes - 1]);
    System.arraycopy(fieldOfValue, 0, copy.fieldOfValue, 0, keptValues);
    System.arraycopy(firstValue, 0, copy.firstValue, 0, keptShapes);
    copy.values = keptValues;
    copy.fields = fields;
    copy.keyOfField = keyOfField.clone();
    copy.slotsOfFields = slotsOfFields.clone();
    for (int shape = 0; shape < keptShapes; shape++) {
      copy.index(shape);
    }
    copy.shapes = keptShapes;
    copy.records = keptRecords;
    return copy;
  }

  private static int roomFor(final int least, final int needed) {
    return Math.max(least, Integer.highestOneBit(Math.max(1, needed - 1)) << 1);
  }

  boolean hasRoomFor(final int moreShapes, final int moreRecords) {
    return shapes + moreShapes <= directory.length
        && (records + moreRecords) * ShapeEntry.LONGS <= entries.length;
  }

  /** Append a shape that is not in the store; the caller holds the monitor and has made room. */
  void append(final long[] source, final int first, final int size, final long hash) {
    final int shape = shapes;
    put(shape, source, first, size);
    hashes[shape] = hash;
    index(shape);
  }

  /**
   * Take a shape that the store does not have; the caller holds the monitor and has made room.
   *
   * @param size as {@link ShapeExtension#size} gives it
   */
  void put(final int shape, final long[] source, final int first, final int size) {
    final int shapeRecords = ShapeExtension.records(size);
    final int longs = shapeRecords * ShapeEntry.LONGS;
    final int units = ShapeExtension.units(size);
    System.arraycopy(source, first, entries, records * ShapeEntry.LONGS, units * ShapeEntry.LONGS);
    int next = values;
    int listed = 0;
    for (int at = first; at < first + longs; at += ShapeEntry.LONGS) {
      final int valueClass = ShapeEntry.valueClass(source[at]);
      if (valueClass != ValueClass.NONE) {
        fieldOfValue[next++] = ValueClass.isOverflow(valueClass)
            ? NO_FIELD
            : field(ShapeEntry.pathNodeKey(source[at]), valueClass) << FIELD_SHIFT | valueClass;
      }
      if (ShapeEntry.listed(source, at) != 0) {
        listed = (at - first) / ShapeEntry.LONGS + 1;
      }
    }
    firstValue[shape] = values;
    final long found = (long) records << FIRST_SHIFT | (long) ShapeExtension.unitsBehind(size) << BEHIND_SHIFT
        | (long) listed << LISTED_SHIFT
        | (long) shapeRecords << RECORDS_SHIFT | next - values;
    values = next;
    records += units;
    shapes++;
    DIRECTORY.setRelease(directory, shape, found);
  }

  /** The number of a field, which is a new one if no shape before has had it. */
  private int field(final int path, final int valueClass) {
    final long key = keyOf(path, valueClass);
    int slot = slotOf(key, slotsOfFields.length);
    for (int stored; (stored = slotsOfFields[slot]) != 0; slot = slot + 1 & slotsOfFields.length - 1) {
      if (keyOfField[stored - 1] == key) {
        return stored - 1;
      }
    }
    if (fields == keyOfField.length) {
      slotsOfFields = new int[4 * fields];
      int number = 0;
      for (final long known : keyOfField) {
        slotsOfFields[freeSlot(known)] = ++number;
      }
      keyOfField = Arrays.copyOf(keyOfField, 2 * fields);
      slot = freeSlot(key);
    }
    keyOfField[fields] = key;
    slotsOfFields[slot] = fields + 1;
    return fields++;
  }

  private int freeSlot(final long key) {
    int slot = slotOf(key, slotsOfFields.length);
    while (slotsOfFields[slot] != 0) {
      slot = slot + 1 & slotsOfFields.length - 1;
    }
    return slot;
  }

  static long keyOf(final int path, final int valueClass) {
    return (long) path << FIELD_SHIFT | valueClass;
  }

  /** Where the search for a field starts in a table of so many slots, a power of two. */
  static int slotOf(final long key, final int slots) {
    return (int) HashCommon.mix(key) & slots - 1;
  }

  private void index(final int shape) {
    int slot = (int) hashes[shape] & slots.length - 1;
    while (slots[slot] != 0) {
      slot = slot + 1 & slots.length - 1;
    }
    slots[slot] = shape + 1;
  }

  /**
   * The number of a shape among the first {@code visible} ones, or -1. Needs no lock when the caller
   * learned of these shapes through a volatile read.
   */
  int find(final long[] source, final int first, final int size, final long hash, final int visible) {
    int slot = (int) hash & slots.length - 1;
    for (int stored; (stored = slots[slot]) != 0; slot = slot + 1 & slots.length - 1) {
      final int shape = stored - 1;
      if (shape < visible && hashes[shape] == hash && isEqual(shape, source, first, size)) {
        return shape;
      }
    }
    return -1;
  }

  boolean isEqual(final int shape, final long[] source, final int first, final int size) {
    final long found = directory[shape];
    final int at = firstLongOf(found);
    final int longs = ShapeExtension.units(size) * ShapeEntry.LONGS;
    return sizeOf(found) == size
        && Arrays.equals(entries, at, at + longs, source, first, first + longs);
  }

  static int recordsOf(final long directoryEntry) {
    return (int) (directoryEntry >>> RECORDS_SHIFT) & COUNT_MASK;
  }

  /** The records and what stands behind them, as {@link ShapeExtension#size} has it. */
  static int sizeOf(final long directoryEntry) {
    return ShapeExtension.sizeOfUnits(recordsOf(directoryEntry), (int) (directoryEntry >>> BEHIND_SHIFT) & COUNT_MASK);
  }

  static int valuesOf(final long directoryEntry) {
    return (int) directoryEntry & COUNT_MASK;
  }

  /** How many records of a shape somebody has to look at who wants to know what is in the list of a page. */
  static int listedOf(final long directoryEntry) {
    return (int) (directoryEntry >>> LISTED_SHIFT) & COUNT_MASK;
  }

  static int firstLongOf(final long directoryEntry) {
    return (int) (directoryEntry >>> FIRST_SHIFT) * ShapeEntry.LONGS;
  }

  static int endOf(final long directoryEntry) {
    return (int) (directoryEntry >>> FIRST_SHIFT) + recordsOf(directoryEntry)
        + ((int) (directoryEntry >>> BEHIND_SHIFT) & COUNT_MASK);
  }
}
