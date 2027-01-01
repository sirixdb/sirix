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

  /**
   * What tells a usual payload, see {@link #unusual}: bits of its first two bytes, and above them bits of
   * the number of bytes that follow.
   */
  private static final long VALUE_BITS = 0xFF00L << 16 | (long) ~0x3F << 32;
  private static final long KEYS_BITS = 0xFFFFL << 16 | (long) ~0 << 32;
  private static final long ENDS_BEFORE_IT_STARTS = Long.MIN_VALUE;
  private static final long NUMBER_BITS = ENDS_BEFORE_IT_STARTS | (long) NumberTypeTag.BIG_INTEGER << 16;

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
    requireInRecord(page, PageLayout.heapAbsoluteOffset(PageLayout.dirEntryHeapOffset(entry)),
        PageLayout.dirEntryDataLength(entry), PageLayout.dirEntryNodeKindId(entry), deweyIds,
        (pageKey << Constants.NDP_NODE_COUNT_EXPONENT) + slot);
  }

  /**
   * What the check compares in each record of a template.
   *
   * @param templates the templates of the page: kind, number of offsets, offsets; that number is the one
   *        of the kind
   * @param template where the template starts
   * @return the offset of the payload in the record, and
   *         above it the bits that {@link #unusual} looks at
   */
  static long plan(final byte[] templates, final int template) {
    final int kindId = templates[template] & 0xFF;
    final byte form = FORM[kindId];
    if (form == NOTHING) {
      return ENDS_BEFORE_IT_STARTS;
    }
    final int payload = FIELDS[kindId] + (templates[template + 2 + PAYLOAD[kindId]] & 0xFF);
    return payload | (form == VALUE
        ? VALUE_BITS
        : form == KEYS
            ? KEYS_BITS
            : NUMBER_BITS);
  }

  /**
   * Check the records that a decode has just put together, one behind the other. The arrays of the decode
   * say where each one is, so this takes one load of the page for a record, and one more for a DeweyID.
   *
   * @param page the page with its directory and these records
   * @param firstBase the offset of the first of them in {@code page}
   * @param plans the {@link #plan} of each template of the page
   * @param templateIds the template of each record, by rank
   * @param lengths the bytes of each record in the page, by rank
   * @param from the rank of the first record
   * @param to the rank behind the last one
   * @param deweyIds whether a DeweyID and its length follow each record
   * @param pageKey the key of the page, for the refusal
   * @return the number of records that needed the full check
   * @throws SirixIOException if a length goes beyond its record
   */
  static int requireInDecoded(final MemorySegment page, final long firstBase, final long[] plans,
      final byte[] templateIds, final int[] lengths, final int from, final int to, final boolean deweyIds,
      final long pageKey) {
    final long lastWord = page.byteSize() - Long.BYTES;
    long end = firstBase;
    int longer = 0;
    for (int entry = from; entry < to; entry++) {
      final long plan = plans[templateIds[entry] & 0xFF];
      final long payload = end + (plan & 0xFFFF);
      end += lengths[entry];
      if (payload <= lastWord) {
        final long word = page.get(LE.LONG, payload);
        int rest = (int) (end - payload) - 2;
        if (deweyIds) {
          rest -= PageLayout.DEWEY_ID_TRAILER_SIZE + Short.toUnsignedInt(
              page.get(ValueLayout.JAVA_SHORT_UNALIGNED, end - PageLayout.DEWEY_ID_TRAILER_SIZE));
        }
        if (!unusual(word, rest, plan) || fit(word, rest, plan)) {
          continue;
        }
      }
      longer++;
      requireInSlot(page, slotOfRank(page, entry), deweyIds, pageKey);
    }
    return longer;
  }

  /** The slot of a record by its rank. */
  private static int slotOfRank(final MemorySegment page, final int rank) {
    int index = 0;
    int within = rank;
    long word = PageLayout.getBitmapWord(page, 0);
    for (int records = Long.bitCount(word); within >= records; records = Long.bitCount(word)) {
      within -= records;
      word = PageLayout.getBitmapWord(page, ++index);
    }
    return (index << 6) + Long.numberOfTrailingZeros(Long.expand(1L << within, word));
  }

  /**
   * Whether a payload is anything but the usual one: a value of fewer than 64 bytes that ends where its
   * record ends, an element without attributes and namespaces, a number without a length.
   *
   * @param word the first eight bytes of the payload, and what follows a shorter one
   * @param rest the bytes of the payload behind the first two
   * @param plan the plan of the record's template
   * @return false if each length of the payload is right
   */
  static boolean unusual(final long word, final int rest, final long plan) {
    // A value of n bytes has the zigzag number 2 * n as its second byte, a list of no keys has 0.
    return ((((int) word ^ (rest << 9)) & ((int) plan >>> 16)) | (rest & (int) (plan >>> 32))) != 0;
  }

  /**
   * Whether the lengths of a payload stay inside its record, by its first eight bytes.
   *
   * @param word the first eight bytes of the payload, and what follows a shorter one
   * @param rest the bytes of the payload behind the first two
   * @param plan the plan of the record's template
   * @return false if the record needs the full check
   */
  static boolean fit(final long word, final int rest, final long plan) {
    final long bits = plan & ~0xFFFFL;
    if (bits == VALUE_BITS) {
      // A flag, then the length as a zigzag number: an even one is not negative.
      if ((word & 0x8000) == 0) {
        return (word & 0x100) == 0 && ((int) (word >>> 9) & 0x3F) <= rest;
      }
      return (word & 0x80_0100) == 0 && (((int) (word >>> 9) & 0x3F) | ((int) (word >>> 10) & 0x1FC0)) < rest;
    }
    if (bits == NUMBER_BITS) {
      final int tag = (int) word & 0xFF;
      return tag != NumberTypeTag.BIG_INTEGER && tag != NumberTypeTag.BIG_DECIMAL
          ? rest >= -1
          : (word & 0x8000) == 0 && ((int) (word >>> 8) & 0x7F) <= rest;
    }
    if (bits == ENDS_BEFORE_IT_STARTS) {
      return rest >= -2;
    }
    if (rest < 0 || rest > Long.BYTES - 2) {
      return false;
    }
    // A list of attributes and an empty one of namespaces: as many numbers end here as the two have.
    final int unused = (Long.BYTES - 2 - rest) << 3;
    final long keys = word << unused;
    // The last byte is the empty list only if the byte in front of it does not go on into it.
    return (word & 0x81) == 0 && keys >>> 55 == 0
        && Long.bitCount(~keys & 0x8080_8080_8080_8080L & (-1L << unused)) == (((int) word >>> 1) & 0x3F) + 2;
  }

  /**
   * Check one record.
   *
   * @param memory the memory that holds the record
   * @param base the offset of the record
   * @param length the bytes of the record with its DeweyID
   * @param kindId the kind of the record, or 0 for a record in its generic form, whose reader compares
   * @param deweyIds whether a DeweyID and its length follow the record
   * @param nodeKey the node key of the record, for the refusal
   * @throws SirixIOException if a length goes beyond the record
   */
  static void requireInRecord(final MemorySegment memory, final long base, final int length, final int kindId,
      final boolean deweyIds, final long nodeKey) {
    long end = base + length;
    if (deweyIds) {
      end -= PageLayout.DEWEY_ID_TRAILER_SIZE;
      final long deweyId = end < base
          ? 0L
          : Short.toUnsignedInt(memory.get(ValueLayout.JAVA_SHORT_UNALIGNED, end));
      if (end - deweyId < base) {
        throw refused(deweyId, end - base, "DeweyID", nodeKey);
      }
      end -= deweyId;
    }
    final byte form = FORM[kindId];
    if (form == NOTHING) {
      return;
    }
    final long fields = base + FIELDS[kindId];
    if (fields > end) {
      throw new SirixIOException(record(nodeKey) + ": it ends inside its offset table");
    }
    final long payload = fields + (memory.get(ValueLayout.JAVA_BYTE, base + 1 + PAYLOAD[kindId]) & 0xFF);
    if (form == VALUE) {
      // The flag of the value is in front of its length.
      requireSigned(memory, payload + 1, end, "value", nodeKey);
    } else if (form == KEYS) {
      final long namespaces = requireKeys(memory, payload, end, "attributes", nodeKey);
      requireKeys(memory, namespaces, end, "namespaces", nodeKey);
    } else if (payload >= end) {
      throw new SirixIOException(record(nodeKey) + ": it ends in front of its number");
    } else {
      final byte tag = memory.get(ValueLayout.JAVA_BYTE, payload);
      if (tag == NumberTypeTag.BIG_INTEGER || tag == NumberTypeTag.BIG_DECIMAL) {
        final long lengthEnd = varintEnd(memory, payload + 1, end, "number", nodeKey);
        require(varint(memory, payload + 1, lengthEnd), end - lengthEnd, "number", nodeKey);
      }
    }
  }

  /** Check a list of keys, one variable-length number each, and return the offset behind it. */
  private static long requireKeys(final MemorySegment memory, final long offset, final long end, final String field,
      final long nodeKey) {
    final long count = requireSigned(memory, offset, end, field, nodeKey);
    long position = varintEnd(memory, offset, end, field, nodeKey);
    for (long key = 0; key < count; key++) {
      position = varintEnd(memory, position, end, field, nodeKey);
    }
    return position;
  }

  /** Check the zigzag number at {@code offset} against the bytes behind it, and return it. */
  private static long requireSigned(final MemorySegment memory, final long offset, final long end, final String field,
      final long nodeKey) {
    final long lengthEnd = varintEnd(memory, offset, end, field, nodeKey);
    final long zigzag = varint(memory, offset, lengthEnd);
    final long stored = (zigzag >>> 1) ^ -(zigzag & 1);
    require(stored, end - lengthEnd, field, nodeKey);
    return stored;
  }

  private static void require(final long stored, final long remaining, final String field, final long nodeKey) {
    if (stored < 0 || stored > remaining) {
      throw refused(stored, remaining, field, nodeKey);
    }
  }

  /** The offset behind a variable-length number, which has to end inside the record. */
  private static long varintEnd(final MemorySegment memory, final long offset, final long end, final String field,
      final long nodeKey) {
    long position = offset;
    while (position < end) {
      if (memory.get(ValueLayout.JAVA_BYTE, position++) >= 0) {
        return position;
      }
    }
    throw new SirixIOException(record(nodeKey) + ": it ends in front of or inside the size of its " + field);
  }

  /** The variable-length number between two offsets; one with more bits than a long has is negative. */
  private static long varint(final MemorySegment memory, final long offset, final long end) {
    if (end - offset > MAX_VARINT_BYTES) {
      return -1L;
    }
    long number = 0;
    for (long position = end - 1; position >= offset; position--) {
      number = (number << 7) | (memory.get(ValueLayout.JAVA_BYTE, position) & 0x7F);
    }
    return number;
  }

  private static SirixIOException refused(final long stored, final long remaining, final String field, final long nodeKey) {
    return new SirixIOException(record(nodeKey) + ": " + stored + " as the size of its " + field + ", with "
        + remaining + " bytes left");
  }

  private static String record(final long nodeKey) {
    return "Corrupt record " + nodeKey + " of page " + (nodeKey >> Constants.NDP_NODE_COUNT_EXPONENT);
  }
}
