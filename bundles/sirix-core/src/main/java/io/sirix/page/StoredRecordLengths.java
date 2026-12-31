package io.sirix.page;

import io.sirix.exception.SirixIOException;
import io.sirix.node.LE;
import io.sirix.node.NodeKind;
import io.sirix.node.NumberTypeTag;
import io.sirix.settings.Constants;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

/**
 * The lengths and numbers of entries inside the records of a record page are compared with what remains
 * of their record (FMT-246).
 *
 * <p>
 * This happens once, when the bytes of a record enter the memory of its page: when the page is decoded,
 * when a chunk of it is expanded, and for the image of a side slot. Every reader of a record in memory
 * relies on it and compares nothing. A comparison there would run for each value of each scan, where it
 * costs 3 to 10 % of the time.
 * </p>
 */
final class StoredRecordLengths {

  /** What the payload of a kind starts with. */
  private static final byte NOTHING = 0;
  private static final byte VALUE = 1;
  private static final byte NUMBER = 2;
  private static final byte KEYS = 3;

  /** Nine groups of seven bits stay below the sign of a long. */
  private static final int MAX_VARINT_BYTES = 9;

  private static final byte[] FORM = new byte[256];

  /** The index of the payload in the offset table of a kind that has one. */
  private static final byte[] PAYLOAD = new byte[FORM.length];

  /** The offset of the fields in a record of a kind that has a payload, behind its kind and offset table. */
  private static final byte[] FIELDS = new byte[FORM.length];

  static {
    define(NodeKind.STRING_VALUE, VALUE, NodeFieldLayout.STRVAL_PAYLOAD);
    define(NodeKind.OBJECT_NAMED_STRING, VALUE, NodeFieldLayout.OBJNAMEDSTR_PAYLOAD);
    define(NodeKind.TEXT, VALUE, NodeFieldLayout.TEXT_PAYLOAD);
    define(NodeKind.COMMENT, VALUE, NodeFieldLayout.COMMENT_PAYLOAD);
    define(NodeKind.PROCESSING_INSTRUCTION, VALUE, NodeFieldLayout.PI_PAYLOAD);
    define(NodeKind.ATTRIBUTE, VALUE, NodeFieldLayout.ATTR_PAYLOAD);
    define(NodeKind.NUMBER_VALUE, NUMBER, NodeFieldLayout.NUMVAL_PAYLOAD);
    define(NodeKind.OBJECT_NAMED_NUMBER, NUMBER, NodeFieldLayout.OBJNAMEDNUM_PAYLOAD);
    define(NodeKind.ELEMENT, KEYS, NodeFieldLayout.ELEM_PAYLOAD);
  }

  private StoredRecordLengths() {
    throw new AssertionError("static methods only");
  }

  private static void define(final NodeKind kind, final byte form, final int payload) {
    final int kindId = kind.getId() & 0xFF;
    FORM[kindId] = form;
    PAYLOAD[kindId] = (byte) payload;
    FIELDS[kindId] = (byte) (1 + NodeFieldLayout.fieldCountForKind(kindId));
  }

  /**
   * Check every record of a page.
   *
   * @param page the page with its directory and all of its records
   * @param pageKey the key of the page, for the refusal
   * @throws SirixIOException if a length goes beyond its record
   */
  static void requireInPage(final MemorySegment page, final long pageKey) {
    final boolean deweyIds = PageLayout.areDeweyIDsStored(page);
    for (int index = 0; index < PageLayout.BITMAP_WORDS; index++) {
      requireInWord(page, index, deweyIds, pageKey);
    }
  }

  /** The records of one word of the bitmap. A method of its own is compiled after far fewer pages. */
  private static void requireInWord(final MemorySegment page, final int index, final boolean deweyIds,
      final long pageKey) {
    for (long word = PageLayout.getBitmapWord(page, index); word != 0; word &= word - 1) {
      requireInSlot(page, (index << 6) + Long.numberOfTrailingZeros(word), deweyIds, pageKey);
    }
  }

  /**
   * Check the records of one chunk of a page.
   *
   * @param page the page with its directory and the records of the chunk
   * @param slots the slots of the page's records, by rank
   * @param from the rank of the first record of the chunk
   * @param to the rank behind the last one
   * @param pageKey the key of the page, for the refusal
   * @throws SirixIOException if a length goes beyond its record
   */
  static void requireInChunk(final MemorySegment page, final short[] slots, final int from, final int to,
      final long pageKey) {
    final boolean deweyIds = PageLayout.areDeweyIDsStored(page);
    for (int entry = from; entry < to; entry++) {
      requireInSlot(page, slots[entry] & 0xFFFF, deweyIds, pageKey);
    }
  }

  private static void requireInSlot(final MemorySegment page, final int slot, final boolean deweyIds,
      final long pageKey) {
    final long entry = PageLayout.getDirEntry(page, slot);
    final int kindId = PageLayout.dirEntryNodeKindId(entry);
    if (!deweyIds && FORM[kindId] == NOTHING) {
      return;
    }
    final long base = PageLayout.heapAbsoluteOffset(PageLayout.dirEntryHeapOffset(entry));
    final int length = PageLayout.dirEntryDataLength(entry);
    if (deweyIds || !fitsPlainly(page, base, base + length, kindId)) {
      requireInRecord(page, base, length, kindId, deweyIds, slot, pageKey);
    }
  }

  /**
   * Whether a record with a payload and without a DeweyID is intact, by the few loads that answer it
   * for nearly every record: a length of a single byte. A page has up to 1,024 records, so the full check
   * with its refusals is left to those that do not pass here.
   */
  private static boolean fitsPlainly(final MemorySegment memory, final long base, final long end, final int kindId) {
    final byte form = FORM[kindId];
    final long fields = base + FIELDS[kindId];
    if (fields >= end) {
      return false;
    }
    final long payload = fields + (memory.get(ValueLayout.JAVA_BYTE, base + 1 + PAYLOAD[kindId]) & 0xFF);
    if (payload + 1 >= end) {
      return false;
    }
    final short head = memory.get(LE.SHORT, payload);
    if (form == KEYS) {
      // An element without attributes and namespaces has two zeros here.
      return head == 0 || keysFit(memory, payload, end);
    }
    if (form == NUMBER) {
      return (byte) head != NumberTypeTag.BIG_INTEGER && (byte) head != NumberTypeTag.BIG_DECIMAL;
    }
    // The length is a zigzag number: an even one is not negative.
    return head >= 0 && (head & 0x100) == 0 && payload + 2 + (head >>> 9) <= end;
  }

  /** Whether two lists of keys, each with a number of keys of one byte, stand in front of {@code end}. */
  private static boolean keysFit(final MemorySegment memory, final long payload, final long end) {
    long position = payload;
    for (int list = 0; list < 2; list++) {
      if (position >= end) {
        return false;
      }
      final byte count = memory.get(ValueLayout.JAVA_BYTE, position++);
      if (count < 0 || (count & 1) != 0) {
        return false;
      }
      for (int keys = count >>> 1; keys > 0; position++) {
        if (position >= end) {
          return false;
        }
        // The last byte of a key has no continuation bit.
        keys -= memory.get(ValueLayout.JAVA_BYTE, position) >>> 31 & 1 ^ 1;
      }
    }
    return true;
  }

  /**
   * Check one record.
   *
   * @param memory the memory that holds the record
   * @param base the offset of the record
   * @param length the bytes of the record with its DeweyID
   * @param kindId the kind of the record, or 0 for a record in its generic form, whose reader compares
   * @param deweyIds whether a DeweyID and its length follow the record
   * @param slot the slot of the record, for the refusal
   * @param pageKey the key of the page, for the refusal
   * @throws SirixIOException if a length goes beyond the record
   */
  static void requireInRecord(final MemorySegment memory, final long base, final int length, final int kindId,
      final boolean deweyIds, final int slot, final long pageKey) {
    long end = base + length;
    if (deweyIds) {
      end -= PageLayout.DEWEY_ID_TRAILER_SIZE;
      final long deweyId = end <= base
          ? 0L
          : Short.toUnsignedInt(memory.get(ValueLayout.JAVA_SHORT_UNALIGNED, end));
      if (end - deweyId < base) {
        throw refused(deweyId, end - base, "DeweyID", slot, pageKey);
      }
      end -= deweyId;
    }
    final byte form = FORM[kindId];
    if (form == NOTHING) {
      return;
    }
    final long fields = base + FIELDS[kindId];
    if (fields >= end) {
      throw new SirixIOException(record(slot, pageKey) + ": it ends inside its offset table");
    }
    final long payload = fields + (memory.get(ValueLayout.JAVA_BYTE, base + 1 + PAYLOAD[kindId]) & 0xFF);
    if (form == VALUE) {
      // The flag of the value is in front of its length.
      requireSigned(memory, payload + 1, end, "value", slot, pageKey);
    } else if (form == KEYS) {
      final long namespaces = requireKeys(memory, payload, end, "attributes", slot, pageKey);
      requireKeys(memory, namespaces, end, "namespaces", slot, pageKey);
    } else if (payload >= end) {
      throw new SirixIOException(record(slot, pageKey) + ": it ends in front of its number");
    } else {
      final byte tag = memory.get(ValueLayout.JAVA_BYTE, payload);
      if (tag == NumberTypeTag.BIG_INTEGER || tag == NumberTypeTag.BIG_DECIMAL) {
        final long lengthEnd = varintEnd(memory, payload + 1, end, "number", slot, pageKey);
        require(varint(memory, payload + 1, lengthEnd), end - lengthEnd, "number", slot, pageKey);
      }
    }
  }

  /** Check a list of keys, one variable-length number each, and return the offset behind it. */
  private static long requireKeys(final MemorySegment memory, final long offset, final long end, final String field,
      final int slot, final long pageKey) {
    final long count = requireSigned(memory, offset, end, field, slot, pageKey);
    long position = varintEnd(memory, offset, end, field, slot, pageKey);
    for (long key = 0; key < count; key++) {
      position = varintEnd(memory, position, end, field, slot, pageKey);
    }
    return position;
  }

  /** Check the zigzag number at {@code offset} against the bytes behind it, and return it. */
  private static long requireSigned(final MemorySegment memory, final long offset, final long end, final String field,
      final int slot, final long pageKey) {
    final long lengthEnd = varintEnd(memory, offset, end, field, slot, pageKey);
    final long zigzag = varint(memory, offset, lengthEnd);
    final long stored = zigzag >>> 1 ^ -(zigzag & 1);
    require(stored, end - lengthEnd, field, slot, pageKey);
    return stored;
  }

  private static void require(final long stored, final long remaining, final String field, final int slot,
      final long pageKey) {
    if (stored < 0 || stored > remaining) {
      throw refused(stored, remaining, field, slot, pageKey);
    }
  }

  /** The offset behind a variable-length number, which has to end inside the record. */
  private static long varintEnd(final MemorySegment memory, final long offset, final long end, final String field,
      final int slot, final long pageKey) {
    long position = offset;
    while (position < end) {
      if (memory.get(ValueLayout.JAVA_BYTE, position++) >= 0) {
        return position;
      }
    }
    throw new SirixIOException(record(slot, pageKey) + ": it ends in front of or inside the size of its " + field);
  }

  /** The variable-length number between two offsets; one with more bits than a long has is negative. */
  private static long varint(final MemorySegment memory, final long offset, final long end) {
    if (end - offset > MAX_VARINT_BYTES) {
      return -1L;
    }
    long number = 0;
    for (long position = end - 1; position >= offset; position--) {
      number = number << 7 | memory.get(ValueLayout.JAVA_BYTE, position) & 0x7F;
    }
    return number;
  }

  private static SirixIOException refused(final long stored, final long remaining, final String field, final int slot,
      final long pageKey) {
    return new SirixIOException(record(slot, pageKey) + ": " + stored + " as the size of its " + field + ", with "
        + remaining + " bytes left");
  }

  private static String record(final int slot, final long pageKey) {
    return "Corrupt record " + ((pageKey << Constants.NDP_NODE_COUNT_EXPONENT) + slot) + " of page " + pageKey;
  }
}
