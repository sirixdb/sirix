/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageConstants;
import io.sirix.page.PageLayout;
import io.sirix.page.pax.VarInt;
import io.sirix.utils.FSSTCompressor;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;
import java.util.Objects;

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
  static final String NOT_EXACT = "a record is not in the form that the row form gives back";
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

  // Where to read on in the bitmap of the page: a word, and which of its slots are left.
  private int word;
  private long slotsLeft;

  /** The memory the records are read from. */
  private MemorySegment source = MemorySegment.NULL;
  /**
   * The record images of {@link #source}, copied in one go, as far as {@link #imagesEnd}. A record is read byte by byte, and
   * from memory each byte costs several times as much as from an array.
   */
  private byte[] images = new byte[0];
  private int imagesEnd;
  /** Where in {@link #source} the first byte of {@link #images} is. */
  private long imagesStart;

  // The record image being read, as places in the images. After one that is not in the expected form nothing is read.
  private int start;
  private int at;
  private int end;
  private boolean exact;

  /** The node key of a record. */
  long key(final int recordIndex) {
    return firstKey + slot[recordIndex];
  }

  /**
   * Start to read the records of a page in the slotted form. {@link #readUpTo} reads them and {@link #finish} follows.
   *
   * @param parsedSymbols the symbol table of the page if it can have texts compressed with FSST, which the records get as
   *        they were before; or {@code null}
   */
  void start(final MemorySegment page, final long pageKey, final byte @Nullable [][] parsedSymbols) {
    symbols = parsedSymbols;
    // The directory as well: its entries are read one by one too.
    copyImages(page, 0, Math.toIntExact(PageLayout.heapAbsoluteOffset(PageLayout.getHeapEnd(page))));
    texts = page;
    plainTexts.size = 0;
    firstKey = pageKey << PageLayout.SLOT_COUNT_EXPONENT;
    count = 0;
    word = 0;
    slotsLeft = PageLayout.getBitmapWord(page, 0);
  }

  /**
   * Read on until so many records are read, or all.
   *
   * @return {@code false} if the row form cannot hold a record exactly; there is no record then
   */
  boolean readUpTo(final int most) {
    final MemorySegment page = source;
    int recordIndex = count;
    int at = word;
    long slots = slotsLeft;
    while (recordIndex < most) {
      while (slots == 0) {
        if (++at == PageLayout.BITMAP_WORDS) {
          word = at - 1;
          slotsLeft = 0;
          count = recordIndex;
          return true;
        }
        slots = PageLayout.getBitmapWord(page, at);
      }
      final int found = at << 6 | Long.numberOfTrailingZeros(slots);
      slots &= slots - 1;
      final long entry = RowBytes.longAt(images, (int) PageLayout.dirEntryOffset(found));
      final long image = PageLayout.heapAbsoluteOffset(PageLayout.dirEntryHeapOffset(entry));
      if (!parse(recordIndex, found, image, PageLayout.dirEntryDataLength(entry), firstKey + found)
          || directoryKind(recordIndex) != PageLayout.dirEntryNodeKindId(entry)) {
        count = 0;
        return false;
      }
      recordIndex++;
    }
    word = at;
    slotsLeft = slots;
    count = recordIndex;
    return true;
  }

  private void copyImages(final MemorySegment memory, final long from, final int length) {
    if (images.length < length) {
      images = new byte[Math.max(length, 2 * images.length)];
    }
    MemorySegment.copy(memory, ValueLayout.JAVA_BYTE, from, images, 0, length);
    source = memory;
    imagesStart = from;
    imagesEnd = length;
  }

  /** Whether the page has records that are not read yet. */
  boolean hasMore() {
    long slots = slotsLeft;
    for (int next = word + 1; slots == 0 && next < PageLayout.BITMAP_WORDS; next++) {
      slots = PageLayout.getBitmapWord(source, next);
    }
    return slots != 0;
  }

  /** The page is read, as far as it has to be. */
  void finish() {
    if (symbols != null) {
      symbols = null;
      takePlainMemory();
      texts = plainMemory;
    }
  }

  /**
   * Read the record of one slot of a page in the slotted form, alone, as record 0.
   *
   * @return whether it is one that a row can have; a text that needs the symbols of its page is not
   */
  boolean parse(final MemorySegment page, final long pageKey, final int only) {
    texts = page;
    firstKey = pageKey << PageLayout.SLOT_COUNT_EXPONENT;
    final long entry = PageLayout.getDirEntry(page, only);
    final long image = PageLayout.heapAbsoluteOffset(PageLayout.dirEntryHeapOffset(entry));
    final int length = PageLayout.dirEntryDataLength(entry);
    copyImages(page, image, length);
    count = parse(0, only, image, length, firstKey + only)
            ? 1
            : 0;
    return count == 1;
  }

  /** The kind that the slot directory has for a record: a removed marker has none. */
  int directoryKind(final int recordIndex) {
    return kind[recordIndex] == REMOVED
        ? 0
        : kind[recordIndex];
  }

  /**
   * Read the images of the records of another page.
   *
   * @param starts where the image of each record starts in {@code memory}, and the end of the last one
   */
  boolean parse(final RowRecords others, final MemorySegment memory, final int[] starts) {
    symbols = null;
    texts = memory;
    copyImages(memory, 0, starts[others.count]);
    firstKey = others.firstKey;
    count = others.count;
    boolean all = true;
    for (int recordIndex = 0; recordIndex < count && all; recordIndex++) {
      all = parse(recordIndex, others.slot[recordIndex], starts[recordIndex],
          starts[recordIndex + 1] - starts[recordIndex], others.key(recordIndex));
    }
    return all;
  }

  /** Read one record image. */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private boolean parse(final int recordIndex, final int recordSlot, final long image, final int length,
      final long key) {
    if (length < 1) {
      return false;
    }
    start = Objects.checkFromIndexSize(Math.toIntExact(image - imagesStart), length, imagesEnd);
    final int recordKind = images[start] & 0xFF;
    final int fields = RowRecordKinds.fields(recordKind);
    reset(recordIndex, recordSlot, recordKind);
    if (recordKind == REMOVED) {
      return length == 1;
    }
    final int fieldCount = RowRecordKinds.fieldCount(recordKind);
    if (fields == 0 || length <= fieldCount) {
      return false;
    }
    exact = true;
    end = start + length;
    final int table = start + 1;
    final int data = table + fieldCount;
    at = data;
    int field = 0;
    if ((fields & SIBLINGS) != 0) {
      for (int which = PARENT; which <= LEFT; which++) {
        requireField(table, data, field++);
        link[which][recordIndex] = readLink(key);
      }
    }
    if ((fields & CONTAINER) != 0) {
      for (int which = FIRST; which <= LAST; which++) {
        requireField(table, data, field++);
        link[which][recordIndex] = readLink(key);
      }
      if (recordKind == DOCUMENT_ROOT) {
        requireField(table, data, field++);
        children[recordIndex] = readCount();
        requireField(table, data, field);
        // The field is empty in a resource without descendant counts: the next one starts there too.
        descendants[recordIndex] = images[table + field + 1] == (byte) (at - data)
            ? COUNT_ABSENT
            : readUnsigned();
        field++;
      }
    }
    if ((fields & NAME) != 0) {
      requireField(table, data, field++);
      name[recordIndex] = readInteger();
    }
    if ((fields & PATH) != 0) {
      requireField(table, data, field++);
      final long target = readLink(key);
      exact &= target <= Integer.MAX_VALUE;
      path[recordIndex] = (int) target;
    }
    requireField(table, data, field++);
    previousRevision[recordIndex] = readInteger();
    requireField(table, data, field++);
    lastRevision[recordIndex] = readInteger();
    if ((fields & CONTAINER) != 0) {
      requireField(table, data, field++);
      readHash();
      if (recordKind != DOCUMENT_ROOT) {
        requireField(table, data, field++);
        children[recordIndex] = readCount();
        requireField(table, data, field);
        descendants[recordIndex] = at == end
            ? COUNT_ABSENT
            : readUnsigned();
      }
      exact &= descendants[recordIndex] >= COUNT_ABSENT;
    }
    if ((fields & VALUE) != 0) {
      requireField(table, data, field);
      readValue(recordIndex, fields);
    }
    return exact && at == end;
  }

  private void reset(final int recordIndex, final int recordSlot, final int recordKind) {
    slot[recordIndex] = recordSlot;
    kind[recordIndex] = recordKind;
    valueClass[recordIndex] = ValueClass.NONE;
    name[recordIndex] = 0;
    path[recordIndex] = 0;
    for (int which = 0; which < LINKS; which++) {
      link[which][recordIndex] = NO_LINK;
    }
    children[recordIndex] = 0;
    descendants[recordIndex] = 0;
    previousRevision[recordIndex] = 0;
    lastRevision[recordIndex] = 0;
  }

  private void requireField(final int table, final int data, final int field) {
    exact &= images[table + field] == (byte) (at - data);
  }

  /** A varint of minimal length, 0 and not {@link #exact} for anything else. */
  private long readUnsigned() {
    long value = 0;
    for (int shift = 0; shift < Long.SIZE && at < end; shift += 7) {
      final int octet = images[at++];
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
    exact &= RowBytes.longAt(images, at) == 0;
    at += HASH_BYTES;
  }

  private void readValue(final int recordIndex, final int fields) {
    if (at >= end) {
      exact = false;
      return;
    }
    final int first = images[at++];
    if ((fields & BOOLEAN) != 0) {
      exact &= first == 0 || first == 1;
      valueClass[recordIndex] = ValueClass.BOOLEAN;
      number[recordIndex] = first;
    } else if ((fields & NUMBER) != 0) {
      readNumber(recordIndex, first);
    } else {
      readText(recordIndex, first);
    }
  }

  private void readNumber(final int recordIndex, final int tag) {
    switch (tag) {
      case NUMBER_INTEGER -> {
        valueClass[recordIndex] = ValueClass.INTEGER;
        number[recordIndex] = readInteger();
      }
      case NUMBER_LONG -> {
        valueClass[recordIndex] = ValueClass.LONG;
        number[recordIndex] = readSigned();
      }
      case NUMBER_DOUBLE -> {
        valueClass[recordIndex] = ValueClass.DOUBLE;
        exact &= end - at == Double.BYTES;
        if (exact) {
          number[recordIndex] = RowBytes.longAt(images, at);
          at = end;
        }
      }
      case NUMBER_FLOAT, NUMBER_BIG_INTEGER, NUMBER_BIG_DECIMAL -> {
        valueClass[recordIndex] = ValueClass.NUMBER_BYTES;
        final int length = end - at + 1;
        final long bytes = imagesStart + at - 1;
        // Behind the texts without their compression, if there are any: all bytes of a page are in one memory.
        textAt[recordIndex] = symbols == null
            ? bytes
            : keepBytes(bytes, length);
        textLength[recordIndex] = length;
        exact &= isNumberOfBytes(source, bytes, length);
        at = end;
      }
      case NUMBER_OVERFLOW -> valueClass[recordIndex] = ValueClass.OVERFLOW_NUMBER;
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

  private void readText(final int recordIndex, final int form) {
    final int length = readInteger();
    if (form == TEXT_OVERFLOW) {
      valueClass[recordIndex] = ValueClass.OVERFLOW_TEXT;
      exact &= length == 0;
      return;
    }
    if (!exact || length != end - at || form != TEXT_RAW && !(form == TEXT_COMPRESSED && symbols != null)) {
      exact = false;
      return;
    }
    if (symbols != null) {
      readPlainText(recordIndex, form, length, symbols);
      return;
    }
    readText(recordIndex, source, imagesStart + at, length);
    at = end;
  }

  /** Put a text behind the others in {@link #plainTexts}, without its compression. */
  private void readPlainText(final int recordIndex, final int form, final int length, final byte[][] table) {
    final int text = plainTexts.size;
    int textEnd = text + length;
    if (form == TEXT_COMPRESSED) {
      if (storedText.length == 0) {
        storedText = new byte[PageConstants.MAX_RECORD_SIZE];
      }
      System.arraycopy(images, at, storedText, 0, length);
      plainTexts.reserve(FSSTCompressor.maxDecodedLength(length));
      textEnd = FSSTCompressor.decodeInto(storedText, 0, length, table, plainTexts.bytes, text);
    } else {
      keepBytes(imagesStart + at, length);
    }
    final int plainLength = textEnd - text;
    // A reader gives the record back in the slotted form, where it has to have a place.
    exact &= at - start - VarInt.sizeOfSigned(length) + VarInt.sizeOfSigned(plainLength)
        + plainLength <= PageConstants.MAX_RECORD_SIZE;
    at = end;
    plainTexts.size = textEnd;
    takePlainMemory();
    readText(recordIndex, plainMemory, text, plainLength);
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

  private void readText(final int recordIndex, final MemorySegment memory, final long offset, final int length) {
    final int found = TimestampText.classOf(memory, offset, length);
    final long time = found == ValueClass.TEXT
        ? TimestampText.NOT_A_TIME
        : TimestampText.parse(memory, offset, found);
    if (time == TimestampText.NOT_A_TIME) {
      valueClass[recordIndex] = ValueClass.TEXT;
      textAt[recordIndex] = offset;
      textLength[recordIndex] = length;
    } else {
      valueClass[recordIndex] = found;
      number[recordIndex] = time;
    }
  }

  /** The most bytes that {@link #write} takes for a record. */
  int maxBytes(final int recordIndex) {
    return MAX_FIXED_BYTES + (ValueClass.isBytes(valueClass[recordIndex])
        ? textLength[recordIndex]
        : 0);
  }

  /**
   * Write the image of a record of a decoded page as the slotted form has it.
   *
   * @param target has at least {@link #maxBytes} bytes
   * @return the length of the image, which starts at 0
   */
  int write(final int recordIndex, final byte[] target) {
    final long key = key(recordIndex);
    final int recordKind = kind[recordIndex];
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
        to = writeLink(target, to, link[which][recordIndex], key);
      }
    }
    if ((fields & CONTAINER) != 0) {
      for (int which = FIRST; which <= LAST; which++) {
        target[field++] = (byte) (to - data);
        to = writeLink(target, to, link[which][recordIndex], key);
      }
      if (recordKind == DOCUMENT_ROOT) {
        target[field++] = (byte) (to - data);
        to = VarInt.writeSigned(target, to, children[recordIndex]);
        target[field++] = (byte) (to - data);
        to = writeDescendants(target, to, recordIndex);
      }
    }
    if ((fields & NAME) != 0) {
      target[field++] = (byte) (to - data);
      to = VarInt.writeSigned(target, to, name[recordIndex]);
    }
    if ((fields & PATH) != 0) {
      target[field++] = (byte) (to - data);
      to = writeLink(target, to, path[recordIndex], key);
    }
    target[field++] = (byte) (to - data);
    to = VarInt.writeSigned(target, to, previousRevision[recordIndex]);
    target[field++] = (byte) (to - data);
    to = VarInt.writeSigned(target, to, lastRevision[recordIndex]);
    if ((fields & CONTAINER) != 0) {
      target[field++] = (byte) (to - data);
      Arrays.fill(target, to, to + HASH_BYTES, (byte) 0);
      to += HASH_BYTES;
      if (recordKind != DOCUMENT_ROOT) {
        target[field++] = (byte) (to - data);
        to = VarInt.writeSigned(target, to, children[recordIndex]);
        target[field] = (byte) (to - data);
        to = writeDescendants(target, to, recordIndex);
      }
    }
    if ((fields & VALUE) != 0) {
      target[field] = (byte) (to - data);
      to = writeValue(target, to, recordIndex);
    }
    return to;
  }

  private int writeDescendants(final byte[] target, final int to, final int recordIndex) {
    return descendants[recordIndex] == COUNT_ABSENT
        ? to
        : VarInt.writeUnsigned(target, to, descendants[recordIndex]);
  }

  private static int writeLink(final byte[] target, final int to, final long link, final long key) {
    return VarInt.writeUnsigned(target, to, link == NO_LINK
        ? 0
        : zigZag(link - key) + 1);
  }

  private int writeValue(final byte[] target, final int offset, final int recordIndex) {
    int to = offset;
    final long value = number[recordIndex];
    final int length = textLength[recordIndex];
    switch (valueClass[recordIndex]) {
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
        System.arraycopy(textArray, (int) textAt[recordIndex], target, to, textLength[recordIndex]);
        to += length;
      }
      case ValueClass.OVERFLOW_NUMBER -> target[to++] = NUMBER_OVERFLOW;
      case ValueClass.TEXT -> {
        target[to++] = TEXT_RAW;
        to = VarInt.writeSigned(target, to, length);
        System.arraycopy(textArray, (int) textAt[recordIndex], target, to, textLength[recordIndex]);
        to += length;
      }
      case ValueClass.OVERFLOW_TEXT -> {
        target[to++] = TEXT_OVERFLOW;
        target[to++] = 0;
      }
      default -> {
        target[to++] = TEXT_RAW;
        to = VarInt.writeSigned(target, to, TimestampText.length(valueClass[recordIndex]));
        to += TimestampText.write(value, valueClass[recordIndex], target, to);
      }
    }
    return to;
  }
}
