package io.sirix.node;

import io.sirix.page.PageLayout;
import java.lang.foreign.MemorySegment;

/**
 * Compares a length or a number of entries that a record stores with the bytes that remain of the
 * record, before a reader allocates by it or steps over it (FMT-246).
 *
 * <p>
 * Every check is one comparison on the path of an intact record and allocates nothing there. The
 * refusal is built outside of the check, so that the check stays small enough to be inlined.
 * </p>
 */
public final class StoredLength {

  private StoredLength() {}

  /**
   * @param length the stored length in bytes
   * @param remaining the bytes that remain behind it
   * @param field what the length belongs to, for the refusal
   * @return {@code length}
   * @throws IllegalStateException if it is negative or more than remains
   */
  public static int require(final long length, final long remaining, final String field) {
    if (length < 0 || length > remaining) {
      throw refused(length, remaining, field);
    }
    return (int) length;
  }

  /**
   * @param count the stored number of entries
   * @param entryBytes the bytes of the smallest entry
   * @param remaining the bytes that remain behind it
   * @param entries what the entries are, for the refusal
   * @return {@code count}
   * @throws IllegalStateException if it is negative or its entries need more than remains
   */
  public static int requireEntries(final long count, final int entryBytes, final long remaining, final String entries) {
    // The first comparison bounds the number, so that the product cannot overflow.
    if (count < 0 || count > remaining || count * entryBytes > remaining) {
      throw refused(count, remaining, entries);
    }
    return (int) count;
  }

  /**
   * Check the length of a value of a bound record. The bytes that remain end where {@link #recordEnd}
   * ends the record, in front of its DeweyID.
   *
   * @param page the page
   * @param slotIndex the slot of the record
   * @param recordBase the absolute offset of the record
   * @param valueStart the absolute offset of the first byte of the value
   * @param length the stored length of the value
   * @param field what the length belongs to, for the refusal
   * @throws IllegalStateException if it is negative or goes beyond the record
   */
  public static void requireInSlot(final MemorySegment page, final int slotIndex, final long recordBase,
      final long valueStart, final int length, final String field) {
    require(length, recordEnd(page, slotIndex, recordBase) - valueStart, field);
  }

  /**
   * The absolute offset behind the last field of a bound record. The slot directory states it for the
   * record at the place that it names, and every record read from a store is at that place.
   *
   * <p>
   * Two records of a writer are not: one that is bound outside of a page, always at offset 0, and one
   * whose slot was rewritten elsewhere in the page while a cursor still reads the old image. The bytes
   * of both were written by this process. They are bounded by the segment, because the directory
   * speaks of no record or of another one.
   * </p>
   */
  public static long recordEnd(final MemorySegment page, final int slotIndex, final long recordBase) {
    if (recordBase == 0 || recordBase != PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(page, slotIndex))) {
      return page.byteSize();
    }
    return recordBase + PageLayout.getRecordOnlyLength(page, slotIndex);
  }

  /** Read a value whose length is a signed varint in front of it. */
  public static byte[] readValue(final BytesIn<?> source, final String field) {
    final byte[] value = new byte[require(DeltaVarIntCodec.decodeSigned(source), source.remaining(), field)];
    source.read(value, 0, value.length);
    return value;
  }

  /** The refusal of a stored length or number of entries. */
  public static IllegalStateException refused(final long stored, final long remaining, final String field) {
    return new IllegalStateException(
        "Corrupt record: " + stored + " as the size of its " + field + ", with " + remaining + " bytes left");
  }
}
