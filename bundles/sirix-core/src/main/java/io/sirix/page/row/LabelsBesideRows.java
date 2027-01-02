/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageLayout;
import io.sirix.node.LE;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;

/**
 * The labels (DeweyIDs) of the records of a page that are in an overflow page as a whole and thus have no row
 * (FMT-262, <em>Labels</em>).
 *
 * <p>
 * Each label is kept as the slotted form keeps it beside its heap: its bytes and a u16 with their number. Few pages have
 * any, and those a few, so a page without one has no object of this class.
 *
 * <p>
 * Whoever fills it does so before another thread sees it. From then on it does not change.
 */
public final class LabelsBesideRows {

  private static final int FIRST_LABELS = 4;
  private static final int BYTES_OF_A_LABEL = 24;

  private int count;
  /** Ascending. */
  private int[] slots;
  /** Where each label starts, and how many bytes it has. */
  private int[] starts;
  private int[] lengths;
  private byte[] images;
  private int end;

  public LabelsBesideRows() {
    this(FIRST_LABELS);
  }

  /**
   * @param labels so many labels will be added, so there is room for them
   */
  LabelsBesideRows(final int labels) {
    slots = new int[labels];
    starts = new int[labels];
    lengths = new int[labels];
    images = new byte[labels * BYTES_OF_A_LABEL];
  }

  /** Forget all labels. */
  public void clear() {
    count = 0;
    end = 0;
  }

  public int count() {
    return count;
  }

  /** The slot of a label. They ascend. */
  public int slot(final int index) {
    return slots[index];
  }

  /** The number of the label of a slot, below 0 if it has none here. */
  public int find(final int slot) {
    return Arrays.binarySearch(slots, 0, count, slot);
  }

  /** One of the 16 words of a bitmap of the slots. */
  public long bitmapWord(final int word) {
    long bits = 0;
    for (int index = 0; index < count; index++) {
      if (slots[index] >>> 6 == word) {
        bits |= 1L << slots[index];
      }
    }
    return bits;
  }

  /** The bytes of a label. */
  public int labelLength(final int index) {
    return lengths[index];
  }

  /** The bytes of a label and of the number behind it. */
  public int imageLength(final int index) {
    return labelLength(index) + PageLayout.DEWEY_ID_TRAILER_SIZE;
  }

  /** What the slotted form has beside its heap: the label and behind it its length. */
  public MemorySegment image(final int index) {
    return MemorySegment.ofArray(images)
                        .asSlice(starts[index], imageLength(index))
                        .asReadOnly();
  }

  /** A copy of a label. */
  public byte[] label(final int index) {
    final int from = starts[index];
    return Arrays.copyOfRange(images, from, from + labelLength(index));
  }

  /**
   * Take the label of a slot, which has none yet.
   *
   * @param length the bytes of the label, at least one
   */
  public void add(final int slot, final MemorySegment source, final long from, final int length) {
    if (slot < 0 || slot >= PageLayout.SLOT_COUNT || length < 1 || length > 0xFFFF) {
      throw new IllegalArgumentException("No label beside rows: slot " + slot + " with " + length + " bytes");
    }
    final int found = count == 0 || slots[count - 1] < slot
        ? -1 - count
        : find(slot);
    if (found >= 0) {
      throw new IllegalArgumentException("Slot " + slot + " has a label already");
    }
    final int index = -1 - found;
    if (count == slots.length) {
      slots = Arrays.copyOf(slots, 2 * count);
      starts = Arrays.copyOf(starts, 2 * count);
      lengths = Arrays.copyOf(lengths, 2 * count);
    }
    System.arraycopy(slots, index, slots, index + 1, count - index);
    System.arraycopy(starts, index, starts, index + 1, count - index);
    System.arraycopy(lengths, index, lengths, index + 1, count - index);
    final int bytes = length + PageLayout.DEWEY_ID_TRAILER_SIZE;
    if (end + bytes > images.length) {
      images = Arrays.copyOf(images, Math.max(end + bytes, 2 * images.length));
    }
    slots[index] = slot;
    starts[index] = end;
    lengths[index] = length;
    MemorySegment.copy(source, ValueLayout.JAVA_BYTE, from, images, end, length);
    images[end + length] = (byte) length;
    images[end + length + 1] = (byte) (length >>> Byte.SIZE);
    end += bytes;
    count++;
  }

  /**
   * Take what the slotted form has beside its heap for a slot.
   *
   * @param kind the kind it has there
   * @return {@code false} if that is anything but a label, and then nothing is taken
   */
  public boolean addImage(final int slot, final int kind, final MemorySegment image) {
    final long length = image.byteSize() - PageLayout.DEWEY_ID_TRAILER_SIZE;
    if (kind != 0 || length < 1 || Short.toUnsignedInt(image.get(LE.SHORT, length)) != length) {
      return false;
    }
    add(slot, image, 0, (int) length);
    return true;
  }

  /** Whether each label is the encoding of divisions that a row page can have. */
  boolean isEncodable() {
    final MemorySegment all = MemorySegment.ofArray(images);
    for (int index = 0; index < count; index++) {
      if (RowLabels.lastDivision(all, starts[index], labelLength(index)) < 0) {
        return false;
      }
    }
    return true;
  }

  /** So many bytes the labels have on a page, without their number. */
  int storedBytes() {
    return end + count * Short.BYTES;
  }

  /** Write the labels in the order of their slots. The caller has made room. */
  void write(final RowBytes out) {
    for (int index = 0; index < count; index++) {
      final int length = labelLength(index);
      out.append(slots[index], Short.BYTES);
      out.append(length, Short.BYTES);
      out.appendBytes(images, starts[index], length);
    }
  }

  /** The memory that the labels take. */
  public long retainedBytes() {
    return images.length + 3L * slots.length * Integer.BYTES;
  }
}
