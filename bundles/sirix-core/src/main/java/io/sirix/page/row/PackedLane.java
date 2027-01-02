/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.LE;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Objects;

/**
 * One packed text column of a held page (FMT-278) for a scan, which reads the values of all rows of a shape. The rows
 * are numbered from 0 as in {@link RowPage}. A constant is turned into a code once, and the codes in the words of the
 * values are compared then; only letters without a dictionary have no codes, and their texts are compared.
 *
 * <p>
 * Nothing is allocated. Not safe for use by several threads.
 */
public final class PackedLane {

  /** No row has the text. */
  public static final int NO_ROW = 0;
  /** The rows with the text have {@link #code} in their words. */
  public static final int BY_CODE = 1;
  /** The rows have no codes: {@link #selectText} compares their texts. */
  public static final int BY_TEXT = 2;

  private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

  private MemorySegment frame = MemorySegment.NULL;
  private long pageKey;
  private long body;
  private int valueClass;
  private long first;
  private long second;
  /** The words of the values, as the second long of a column says it that has no texts behind the body. */
  private long where;
  private boolean letters;
  // Of numbers: how the first long describes them in the body, the smallest one, and the divisor.
  private long numbers;
  private long base;
  private long divisor;
  private long code;

  /**
   * Go to the column of a value.
   *
   * @param reference from {@link RowRecord#valueReference()} of any record with a value of the column
   * @return whether the column is packed; if not, nothing else may be asked
   */
  public boolean open(final RowPage page, final long reference) {
    valueClass = RowPage.classOf(reference);
    where = 0;
    if (!ValueClass.isBytes(valueClass)) {
      return false;
    }
    final long at = RowPage.valueOf(reference);
    second = page.word(at + Long.BYTES);
    where = second;
    if (!PackedTexts.isPacked(where)) {
      return false;
    }
    frame = page.frame();
    pageKey = page.pageKey();
    body = RowPage.bodyOf(reference);
    first = page.word(at);
    letters = false;
    numbers = first;
    divisor = 1;
    if (valueClass == ValueClass.TEXT) {
      final boolean ofRows = PackedTexts.isOfRows(second);
      if (ofRows) {
        where = PackedTexts.fieldOfRows(first);
      }
      letters = !(ofRows
          ? PackedTexts.haveRowsLengths(second)
          : PackedTexts.hasLengths(first));
      if (letters) {
        return true;
      }
      final long texts = body + PackedTexts.firstText(first, second);
      numbers = frame.get(LE.LONG, texts - PackedTexts.NUMBERS_BYTES);
      divisor = frame.get(LE.LONG, texts - Long.BYTES);
    }
    base = PackedTexts.base(frame, body, numbers, where);
    return true;
  }

  private void requirePacked() {
    if (!PackedTexts.isPacked(where)) {
      throw new IllegalStateException("No packed column is open");
    }
  }

  private void requireTexts() {
    requirePacked();
    if (valueClass != ValueClass.TEXT) {
      throw new IllegalStateException("The column has numbers and no texts");
    }
  }

  private void requireNumbers(final int ofClass) {
    requirePacked();
    if (valueClass != ofClass || letters) {
      throw new IllegalStateException("The column has no such numbers");
    }
  }

  /** Whether all texts have one length and are no numbers. */
  public boolean hasLetters() {
    requirePacked();
    return letters;
  }

  /** How many different values the column has if the rows name them by their place, else 0. */
  public int different() {
    requirePacked();
    return !PackedTexts.isInDictionary(where)
        ? 0
        : valueClass == ValueClass.TEXT
            ? PackedTexts.differentTexts(first)
            : PackedTexts.differentNumbers(first);
  }

  /**
   * The text of a row: its place in the memory of the page, and in the high 32 bits its length. A reader who only wants the
   * length reads nothing of the text.
   */
  public long textOfRow(final int row) {
    requireTexts();
    return PackedTexts.find(frame, body, first, second, row, pageKey);
  }

  /** A text of the dictionary, as {@link #textOfRow}. */
  public long textOfPlace(final int place) {
    requireTexts();
    Objects.checkIndex(place, different());
    return PackedTexts.findPlace(frame, body, first, place);
  }

  /** The memory of the page. */
  public MemorySegment memory() {
    requirePacked();
    return frame;
  }

  /**
   * Find out how to look for the rows with a text. With a code that is what stands in their words: the place of the text, or
   * the number less the smallest one and divided.
   *
   * @return {@link #NO_ROW}, {@link #BY_CODE} or {@link #BY_TEXT}
   */
  public int find(final byte[] text) {
    requireTexts();
    final int different = different();
    if (different != 0) {
      for (int place = 0; place < different; place++) {
        if (isText(PackedTexts.findPlace(frame, body, first, place), text)) {
          code = place;
          return BY_CODE;
        }
      }
      return NO_ROW;
    }
    if (letters) {
      return text.length == PackedTexts.distanceOfRows(second)
          ? BY_TEXT
          : NO_ROW;
    }
    if (!WholeNumberText.isNumber(text)) {
      return NO_ROW;
    }
    final long number = WholeNumberText.parse(text);
    final long above = number - base; // below 2^64, and right without a sign
    final int width = PackedTexts.width(where);
    if (number < base || Long.remainderUnsigned(above, divisor) != 0) {
      return NO_ROW;
    }
    code = Long.divideUnsigned(above, divisor);
    return width != Long.SIZE && code >>> width != 0
        ? NO_ROW
        : BY_CODE;
  }

  /** The code that the last {@link #find} found. All 64 bits can count. */
  public long code() {
    return code;
  }

  /**
   * Which rows have a text.
   *
   * @param rows how many rows the shape has
   * @param target gets a bit for each row
   */
  public void selectText(final int rows, final byte[] text, final long[] target) {
    final int found = find(text);
    Arrays.fill(target, 0, rows + Long.SIZE - 1 >>> 6, 0);
    if (found == BY_TEXT) {
      selectLetters(rows, text, target);
    }
    if (found != BY_CODE) {
      return;
    }
    for (int row = 0; row < rows; row++) {
      if (PackedTexts.field(frame, body, where, row) == code) {
        target[row >>> 6] |= 1L << row;
      }
    }
  }

  // Sonar S1905: the cast to long is the call-site type of the handle read. Without it the call no
  // longer matches the handle exactly.
  @SuppressWarnings("java:S1905")
  private void selectLetters(final int rows, final byte[] text, final long[] target) {
    final int length = text.length;
    // The end of the text comes first: texts of one length often have their front in common.
    final int last = length - Long.BYTES;
    final long end = (long) LONG.get(text, last);
    long at = body + PackedTexts.placeOfRow0(second);
    for (int row = 0; row < rows; row++, at += length) {
      if (frame.get(LE.LONG, at + last) == end && isText(at | (long) length << 32, text)) {
        target[row >>> 6] |= 1L << row;
      }
    }
  }

  private boolean isText(final long found, final byte[] text) {
    final int length = text.length;
    if (found >>> 32 != length) {
      return false;
    }
    final long at = found & 0xFFFF_FFFFL;
    for (int i = 0; i < length; i++) {
      if (frame.get(ValueLayout.JAVA_BYTE, at + i) != text[i]) {
        return false;
      }
    }
    return true;
  }

  /**
   * The numbers whose texts the rows have, for a column of texts that are numbers.
   *
   * @param target gets the number of each row
   */
  public void numbers(final int rows, final long[] target) {
    requireNumbers(ValueClass.TEXT);
    // The page was opened, so each of them is a number.
    for (int row = 0; row < rows; row++) {
      target[row] = base + PackedTexts.raw(frame, body, numbers, where, row, pageKey) * divisor;
    }
  }

  /**
   * The decimal numbers of the rows, without their points.
   *
   * @param target gets the number of each row
   * @param scales gets how many digits of it stand behind the point
   */
  public void decimals(final int rows, final long[] target, final int[] scales) {
    requireNumbers(ValueClass.NUMBER_BYTES);
    final int largest = PackedTexts.largestScale(numbers, where);
    final int scaleBits = PackedTexts.scaleBits(numbers, where);
    for (int row = 0; row < rows; row++) {
      final long raw = PackedTexts.raw(frame, body, numbers, where, row, pageKey);
      target[row] = PackedTexts.sum(base, raw >>> scaleBits, pageKey);
      scales[row] = PackedTexts.scale(raw, largest, scaleBits, pageKey);
    }
  }
}
