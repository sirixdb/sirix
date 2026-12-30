/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.LE;
import io.sirix.page.PageConstants;
import io.sirix.page.PageLayout;
import io.sirix.page.pax.VarInt;
import io.sirix.utils.FSSTCompressor;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;

import static io.sirix.page.row.RowRecordKinds.BOOLEAN;
import static io.sirix.page.row.RowRecordKinds.CONTAINER;
import static io.sirix.page.row.RowRecordKinds.DOCUMENT_ROOT;
import static io.sirix.page.row.RowRecordKinds.NAME;
import static io.sirix.page.row.RowRecordKinds.NUMBER;
import static io.sirix.page.row.RowRecordKinds.PATH;
import static io.sirix.page.row.RowRecordKinds.REMOVED;
import static io.sirix.page.row.RowRecordKinds.SIBLINGS;
import static io.sirix.page.row.RowRecordKinds.VALUE;

/**
 * The records of one page as columns of plain numbers: what the encoder reads from a page in the
 * slotted form, and what the decoder reads from a row page. {@link #parse} accepts a record image only
 * if {@link #write} gives the same bytes, so nothing is lost between the two (FMT-265). The arrays are
 * reused from page to page.
 */
final class RowRecords {

  static final int SLOTS = PageLayout.SLOT_COUNT;

  /** The links of a record, in the order of the listed values of FMT-262. */
  static final int PARENT = 0;
  static final int RIGHT = 1;
  static final int LEFT = 2;
  static final int FIRST = 3;
  static final int LAST = 4;
  static final int LINKS = 5;

  /** No link, and no path node key. */
  static final long NO_LINK = -1;
  /** The resource has no descendant counts. */
  static final long COUNT_ABSENT = -1;

  /** The most bytes of a record image without its text. */
  static final int MAX_FIXED_BYTES = 128;

  private static final int HASH_BYTES = Long.BYTES;

  // The first byte of a stored text.
  private static final int TEXT_RAW = 0;
  private static final int TEXT_COMPRESSED = 1;
  private static final int TEXT_OVERFLOW = 2;
  // The first byte of a stored number (FMT-219).
  static final String NOT_ONE_NUMBER = "the bytes of a number are not one number";

  private static final int NUMBER_DOUBLE = 0;
  private static final int NUMBER_FLOAT = 1;
  private static final int NUMBER_INTEGER = 2;
  private static final int NUMBER_LONG = 3;
  private static final int NUMBER_BIG_INTEGER = 4;
  private static final int NUMBER_BIG_DECIMAL = 5;
  private static final int NUMBER_OVERFLOW = 0x7F;

  /** The node key of slot 0. */
  long firstKey;
  int count;
  final int[] slot = new int[SLOTS];
  final int[] kind = new int[SLOTS];
  final int[] valueClass = new int[SLOTS];
  final int[] name = new int[SLOTS];
  final int[] path = new int[SLOTS];
  /** For each link the node keys of the targets, or {@link #NO_LINK}. */
  final long[][] link = new long[LINKS][SLOTS];
  final long[] children = new long[SLOTS];
  final long[] descendants = new long[SLOTS];
  final long[] previousRevision = new long[SLOTS];
  final long[] lastRevision = new long[SLOTS];
  /** The value of a number class. */
  final long[] number = new long[SLOTS];
  /**
   * Where the bytes of a text, or of a number that is stored as its bytes, are: in {@link #texts}, or in {@link #textArray} if
   * decoded.
   */
  final long[] textAt = new long[SLOTS];
  final int[] textLength = new int[SLOTS];
  MemorySegment texts = MemorySegment.NULL;
  /** Has the texts of a decoded page in place of {@link #texts}, which would be an object per page. */
  byte[] textArray = new byte[0];

  /** The symbol table of the page being read, if its texts can be compressed, and then all of its texts. */
  private byte @Nullable [][] symbols;
  private final RowBytes plainTexts = new RowBytes(0);
  private MemorySegment plainMemory = MemorySegment.ofArray(new byte[0]);
  private byte[] storedText = new byte[0];

  // The record image being read. After an image that is not in the expected form nothing is read.
  private MemorySegment source = MemorySegment.NULL;
  private long start;
  private long at;
  private long end;
  private boolean exact;

  /** The node key of a record. */
  long key(final int record) {
    return firstKey + slot[record];
  }

  /**
   * Read every record of a page in the slotted form.
   *
   * @return {@code null}, or why the row form cannot hold the page exactly
   */
  @Nullable String parse(final MemorySegment page, final long pageKey) {
    symbols = null;
    texts = page;
    return parseRecords(page, pageKey);
  }

  /**
   * Read every record of a page in the slotted form that can have texts compressed with FSST. The records get
   * the texts as they were before.
   *
   * @param parsedSymbols the symbol table of the page
   */
  @Nullable String parse(final MemorySegment page, final long pageKey, final byte[][] parsedSymbols) {
    symbols = parsedSymbols;
    texts = MemorySegment.NULL;
    plainTexts.size = 0;
    final String reason = parseRecords(page, pageKey);
    symbols = null;
    takePlainMemory();
    texts = plainMemory;
    return reason;
  }

  private @Nullable String parseRecords(final MemorySegment page, final long pageKey) {
    source = page;
    firstKey = pageKey << PageLayout.SLOT_COUNT_EXPONENT;
    int record = 0;
    for (int word = 0; word < PageLayout.BITMAP_WORDS; word++) {
      for (long slots = PageLayout.getBitmapWord(page, word); slots != 0; slots &= slots - 1) {
        final int found = word << 6 | Long.numberOfTrailingZeros(slots);
        final long entry = PageLayout.getDirEntry(page, found);
        final long start = PageLayout.heapAbsoluteOffset(PageLayout.dirEntryHeapOffset(entry));
        if (!parse(record, found, start, PageLayout.dirEntryDataLength(entry), firstKey + found)
            || directoryKind(record) != PageLayout.dirEntryNodeKindId(entry)) {
          count = 0;
          return "a record is not in the form that the row form gives back";
        }
        record++;
      }
    }
    count = record;
    return null;
  }

  /**
   * Read the record of one slot of a page in the slotted form, alone, as record 0.
   *
   * @return whether it is one that a row can have; a text that needs the symbols of its page is not
   */
  boolean parse(final MemorySegment page, final long pageKey, final int only) {
    texts = page;
    source = page;
    firstKey = pageKey << PageLayout.SLOT_COUNT_EXPONENT;
    final long entry = PageLayout.getDirEntry(page, only);
    count = parse(0, only, PageLayout.heapAbsoluteOffset(PageLayout.dirEntryHeapOffset(entry)),
        PageLayout.dirEntryDataLength(entry), firstKey + only)
            ? 1
            : 0;
    return count == 1;
  }

  /** The kind that the slot directory has for a record: a removed marker has none. */
  int directoryKind(final int record) {
    return kind[record] == REMOVED
        ? 0
        : kind[record];
  }

  /**
   * Read the images of the records of another page.
   *
   * @param starts where the image of each record starts in {@code images}, and the end of the last one
   */
  boolean parse(final RowRecords others, final MemorySegment images, final int[] starts) {
    symbols = null;
    texts = images;
    source = images;
    firstKey = others.firstKey;
    count = others.count;
    boolean all = true;
    for (int record = 0; record < count && all; record++) {
      all = parse(record, others.slot[record], starts[record], starts[record + 1] - starts[record], others.key(record));
    }
    return all;
  }

  /** Read one record image. */
  private boolean parse(final int record, final int recordSlot, final long image, final int length, final long key) {
    if (length < 1) {
      return false;
    }
    final int recordKind = source.get(ValueLayout.JAVA_BYTE, image) & 0xFF;
    final int fields = RowRecordKinds.fields(recordKind);
    reset(record, recordSlot, recordKind);
    if (recordKind == REMOVED) {
      return length == 1;
    }
    final int fieldCount = RowRecordKinds.fieldCount(recordKind);
    if (fields == 0 || length <= fieldCount) {
      return false;
    }
    exact = true;
    start = image;
    end = image + length;
    final long table = image + 1;
    final long data = table + fieldCount;
    at = data;
    int field = 0;
    if ((fields & SIBLINGS) != 0) {
      for (int which = PARENT; which <= LEFT; which++) {
        requireField(table, data, field++);
        link[which][record] = readLink(key);
      }
    }
    if ((fields & CONTAINER) != 0) {
      for (int which = FIRST; which <= LAST; which++) {
        requireField(table, data, field++);
        link[which][record] = readLink(key);
      }
      if (recordKind == DOCUMENT_ROOT) {
        requireField(table, data, field++);
        children[record] = readCount();
        requireField(table, data, field);
        // The field is empty in a resource without descendant counts: the next one starts there too.
        final int next = source.get(ValueLayout.JAVA_BYTE, table + field + 1);
        descendants[record] = next == (byte) (at - data)
            ? COUNT_ABSENT
            : readUnsigned();
        field++;
      }
    }
    if ((fields & NAME) != 0) {
      requireField(table, data, field++);
      name[record] = readInteger();
    }
    if ((fields & PATH) != 0) {
      requireField(table, data, field++);
      final long target = readLink(key);
      exact &= target <= Integer.MAX_VALUE;
      path[record] = (int) target;
    }
    requireField(table, data, field++);
    previousRevision[record] = readInteger();
    requireField(table, data, field++);
    lastRevision[record] = readInteger();
    if ((fields & CONTAINER) != 0) {
      requireField(table, data, field++);
      readHash();
      if (recordKind != DOCUMENT_ROOT) {
        requireField(table, data, field++);
        children[record] = readCount();
        requireField(table, data, field);
        descendants[record] = at == end
            ? COUNT_ABSENT
            : readUnsigned();
      }
      exact &= descendants[record] >= COUNT_ABSENT;
    }
    if ((fields & VALUE) != 0) {
      requireField(table, data, field);
      readValue(record, fields);
    }
    return exact && at == end;
  }

  private void reset(final int record, final int recordSlot, final int recordKind) {
    slot[record] = recordSlot;
    kind[record] = recordKind;
    valueClass[record] = ValueClass.NONE;
    name[record] = 0;
    path[record] = 0;
    for (int which = 0; which < LINKS; which++) {
      link[which][record] = NO_LINK;
    }
    children[record] = 0;
    descendants[record] = 0;
    previousRevision[record] = 0;
    lastRevision[record] = 0;
  }

  private void requireField(final long table, final long data, final int field) {
    exact &= source.get(ValueLayout.JAVA_BYTE, table + field) == (byte) (at - data);
  }

  /** A varint of minimal length, 0 and not {@link #exact} for anything else. */
  private long readUnsigned() {
    long value = 0;
    for (int shift = 0; shift < Long.SIZE && at < end; shift += 7) {
      final int octet = source.get(ValueLayout.JAVA_BYTE, at++);
      value |= (octet & 0x7FL) << shift;
      if (octet >= 0) {
        // Nothing behind a full group, and in the tenth only the one bit that is left.
        exact &= (octet != 0 || shift == 0) && (shift < 63 || octet == 1);
        return value;
      }
    }
    exact = false;
    return 0;
  }

  private long readSigned() {
    final long value = readUnsigned();
    return value >>> 1 ^ -(value & 1);
  }

  private int readInteger() {
    final long value = readSigned();
    exact &= value == (int) value;
    return (int) value;
  }

  private long readCount() {
    final long value = readSigned();
    exact &= value >= 0;
    return value;
  }

  private long readLink(final long key) {
    final long stored = readUnsigned();
    if (stored == 0) {
      return NO_LINK;
    }
    final long code = stored - 1;
    final long target = key + (code >>> 1 ^ -(code & 1));
    exact &= target >= 0 && zigZag(target - key) == code && code != -1;
    return target;
  }

  private static long zigZag(final long value) {
    return value << 1 ^ value >> 63;
  }

  private void readHash() {
    if (end - at < HASH_BYTES) {
      exact = false;
      return;
    }
    exact &= source.get(LE.LONG, at) == 0;
    at += HASH_BYTES;
  }

  private void readValue(final int record, final int fields) {
    if (at >= end) {
      exact = false;
      return;
    }
    final int first = source.get(ValueLayout.JAVA_BYTE, at++);
    if ((fields & BOOLEAN) != 0) {
      exact &= first == 0 || first == 1;
      valueClass[record] = ValueClass.BOOLEAN;
      number[record] = first;
    } else if ((fields & NUMBER) != 0) {
      readNumber(record, first);
    } else {
      readText(record, first);
    }
  }

  private void readNumber(final int record, final int tag) {
    switch (tag) {
      case NUMBER_INTEGER -> {
        valueClass[record] = ValueClass.INTEGER;
        number[record] = readInteger();
      }
      case NUMBER_LONG -> {
        valueClass[record] = ValueClass.LONG;
        number[record] = readSigned();
      }
      case NUMBER_DOUBLE -> {
        valueClass[record] = ValueClass.DOUBLE;
        exact &= end - at == Double.BYTES;
        if (exact) {
          number[record] = source.get(LE.LONG, at);
          at = end;
        }
      }
      case NUMBER_FLOAT, NUMBER_BIG_INTEGER, NUMBER_BIG_DECIMAL -> {
        valueClass[record] = ValueClass.NUMBER_BYTES;
        final int length = (int) (end - at + 1);
        // Behind the texts without their compression, if there are any: all bytes of a page are in one memory.
        textAt[record] = symbols == null
            ? at - 1
            : keepBytes(at - 1, length);
        textLength[record] = length;
        exact &= isNumberOfBytes(source, at - 1, length);
        at = end;
      }
      case NUMBER_OVERFLOW -> valueClass[record] = ValueClass.OVERFLOW_NUMBER;
      default -> exact = false;
    }
  }

  /**
   * Whether bytes are one number of FMT-219 that is stored as its bytes, from the first to the last: tag 1 and
   * 4 bytes; or tag 4 or 5, a length and that many bytes; and for tag 5 a scale behind them.
   */
  static boolean isNumberOfBytes(final MemorySegment bytes, final long start, final int length) {
    if (length < 3) {
      return false;
    }
    final byte tag = bytes.get(ValueLayout.JAVA_BYTE, start);
    if (tag == NUMBER_FLOAT) {
      return length == 1 + Float.BYTES;
    }
    final long limit = start + length;
    final long digitsAt = varintEnd(bytes, start + 1, limit);
    long digits = 0;
    for (long at = digitsAt - 1; at > start; at--) {
      digits = digits << 7 | bytes.get(ValueLayout.JAVA_BYTE, at) & 0x7F;
    }
    if (digits == 0) {
      return false;
    }
    final long end = digitsAt + digits;
    return tag == NUMBER_BIG_INTEGER
        ? end == limit
        : tag == NUMBER_BIG_DECIMAL && varintEnd(bytes, end, limit) == limit;
  }

  /** The place behind a varint of at most five bytes, or -1 if there is none in front of {@code limit}. */
  private static long varintEnd(final MemorySegment bytes, final long start, final long limit) {
    for (long at = start; at < limit && at < start + 5; at++) {
      if (bytes.get(ValueLayout.JAVA_BYTE, at) >= 0) {
        return at + 1;
      }
    }
    return -1;
  }

  private void readText(final int record, final int form) {
    final int length = readInteger();
    if (form == TEXT_OVERFLOW) {
      valueClass[record] = ValueClass.OVERFLOW_TEXT;
      exact &= length == 0;
      return;
    }
    if (!exact || length != end - at || form != TEXT_RAW && !(form == TEXT_COMPRESSED && symbols != null)) {
      exact = false;
      return;
    }
    if (symbols != null) {
      readPlainText(record, form, length, symbols);
      return;
    }
    readText(record, source, at, length);
    at = end;
  }

  /** Put a text behind the others in {@link #plainTexts}, without its compression. */
  private void readPlainText(final int record, final int form, final int length, final byte[][] table) {
    final int text = plainTexts.size;
    int textEnd = text + length;
    if (form == TEXT_COMPRESSED) {
      if (storedText.length == 0) {
        storedText = new byte[PageConstants.MAX_RECORD_SIZE];
      }
      MemorySegment.copy(source, ValueLayout.JAVA_BYTE, at, storedText, 0, length);
      plainTexts.reserve(FSSTCompressor.maxDecodedLength(length));
      textEnd = FSSTCompressor.decodeInto(storedText, 0, length, table, plainTexts.bytes, text);
    } else {
      keepBytes(at, length);
    }
    final int plainLength = textEnd - text;
    // A reader gives the record back in the slotted form, where it has to have a place.
    exact &= at - start - VarInt.sizeOfSigned(length) + VarInt.sizeOfSigned(plainLength)
        + plainLength <= PageConstants.MAX_RECORD_SIZE;
    at = end;
    plainTexts.size = textEnd;
    takePlainMemory();
    readText(record, plainMemory, text, plainLength);
  }

  /** Put bytes of the record behind the others in {@link #plainTexts} as they are, and say where. */
  private int keepBytes(final long from, final int length) {
    final int place = plainTexts.size;
    plainTexts.reserve(length);
    plainTexts.appendText(source, from, length);
    return place;
  }

  /** Whoever reads from {@link #plainMemory} calls this first, because the array of the texts may have become another one. */
  private void takePlainMemory() {
    if (plainMemory.byteSize() != plainTexts.bytes.length) {
      plainMemory = MemorySegment.ofArray(plainTexts.bytes);
    }
  }

  private void readText(final int record, final MemorySegment memory, final long offset, final int length) {
    final int found = TimestampText.classOf(memory, offset, length);
    final long time = found == ValueClass.TEXT
        ? TimestampText.NOT_A_TIME
        : TimestampText.parse(memory, offset, found);
    if (time == TimestampText.NOT_A_TIME) {
      valueClass[record] = ValueClass.TEXT;
      textAt[record] = offset;
      textLength[record] = length;
    } else {
      valueClass[record] = found;
      number[record] = time;
    }
  }

  /** The most bytes that {@link #write} takes for a record. */
  int maxBytes(final int record) {
    return MAX_FIXED_BYTES + (ValueClass.isBytes(valueClass[record])
        ? textLength[record]
        : 0);
  }

  /**
   * Write the image of a record of a decoded page as the slotted form has it.
   *
   * @param target has at least {@link #maxBytes} bytes
   * @return the length of the image, which starts at 0
   */
  int write(final int record, final byte[] target) {
    final long key = key(record);
    final int recordKind = kind[record];
    target[0] = (byte) recordKind;
    if (recordKind == REMOVED) {
      return 1;
    }
    final int fields = RowRecordKinds.fields(recordKind);
    final int data = 1 + RowRecordKinds.fieldCount(recordKind);
    int field = 1;
    int to = data;
    if ((fields & SIBLINGS) != 0) {
      for (int which = PARENT; which <= LEFT; which++) {
        target[field++] = (byte) (to - data);
        to = writeLink(target, to, link[which][record], key);
      }
    }
    if ((fields & CONTAINER) != 0) {
      for (int which = FIRST; which <= LAST; which++) {
        target[field++] = (byte) (to - data);
        to = writeLink(target, to, link[which][record], key);
      }
      if (recordKind == DOCUMENT_ROOT) {
        target[field++] = (byte) (to - data);
        to = VarInt.writeSigned(target, to, children[record]);
        target[field++] = (byte) (to - data);
        to = writeDescendants(target, to, record);
      }
    }
    if ((fields & NAME) != 0) {
      target[field++] = (byte) (to - data);
      to = VarInt.writeSigned(target, to, name[record]);
    }
    if ((fields & PATH) != 0) {
      target[field++] = (byte) (to - data);
      to = writeLink(target, to, path[record], key);
    }
    target[field++] = (byte) (to - data);
    to = VarInt.writeSigned(target, to, previousRevision[record]);
    target[field++] = (byte) (to - data);
    to = VarInt.writeSigned(target, to, lastRevision[record]);
    if ((fields & CONTAINER) != 0) {
      target[field++] = (byte) (to - data);
      Arrays.fill(target, to, to + HASH_BYTES, (byte) 0);
      to += HASH_BYTES;
      if (recordKind != DOCUMENT_ROOT) {
        target[field++] = (byte) (to - data);
        to = VarInt.writeSigned(target, to, children[record]);
        target[field] = (byte) (to - data);
        to = writeDescendants(target, to, record);
      }
    }
    if ((fields & VALUE) != 0) {
      target[field] = (byte) (to - data);
      to = writeValue(target, to, record);
    }
    return to;
  }

  private int writeDescendants(final byte[] target, final int to, final int record) {
    return descendants[record] == COUNT_ABSENT
        ? to
        : VarInt.writeUnsigned(target, to, descendants[record]);
  }

  private static int writeLink(final byte[] target, final int to, final long link, final long key) {
    return VarInt.writeUnsigned(target, to, link == NO_LINK
        ? 0
        : zigZag(link - key) + 1);
  }

  private int writeValue(final byte[] target, final int offset, final int record) {
    int to = offset;
    final long value = number[record];
    final int length = textLength[record];
    switch (valueClass[record]) {
      case ValueClass.BOOLEAN -> target[to++] = (byte) value;
      case ValueClass.INTEGER -> {
        target[to++] = NUMBER_INTEGER;
        to = VarInt.writeSigned(target, to, value);
      }
      case ValueClass.LONG -> {
        target[to++] = NUMBER_LONG;
        to = VarInt.writeSigned(target, to, value);
      }
      case ValueClass.DOUBLE -> {
        target[to++] = NUMBER_DOUBLE;
        for (int shift = 0; shift < Long.SIZE; shift += Byte.SIZE) {
          target[to++] = (byte) (value >>> shift);
        }
      }
      case ValueClass.NUMBER_BYTES -> {
        System.arraycopy(textArray, (int) textAt[record], target, to, textLength[record]);
        to += length;
      }
      case ValueClass.OVERFLOW_NUMBER -> target[to++] = NUMBER_OVERFLOW;
      case ValueClass.TEXT -> {
        target[to++] = TEXT_RAW;
        to = VarInt.writeSigned(target, to, length);
        System.arraycopy(textArray, (int) textAt[record], target, to, textLength[record]);
        to += length;
      }
      case ValueClass.OVERFLOW_TEXT -> {
        target[to++] = TEXT_OVERFLOW;
        target[to++] = 0;
      }
      default -> {
        target[to++] = TEXT_RAW;
        to = VarInt.writeSigned(target, to, TimestampText.length(valueClass[record]));
        to += TimestampText.write(value, valueClass[record], target, to);
      }
    }
    return to;
  }
}
