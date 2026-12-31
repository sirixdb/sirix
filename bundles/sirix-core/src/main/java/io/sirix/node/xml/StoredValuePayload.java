package io.sirix.node.xml;

import io.sirix.node.BytesOut;
import io.sirix.node.DeltaVarIntCodec;
import io.sirix.node.StoredLength;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

/**
 * The value a text, a comment or a processing instruction stores in its page: one byte that is 1 if
 * the value is compressed, the length of the stored bytes, and those bytes.
 */
final class StoredValuePayload {
  private StoredValuePayload() {}

  /**
   * Appends a value that is stored uncompressed to a buffer, straight from the page. The own hash of
   * such a record covers its value and is derived on every read of its hash and by every structural
   * change beside it (TXN-909 clause 3), so computing it must not copy the value to the heap first.
   *
   * @param page the page the record is bound to
   * @param slotIndex the slot of the record
   * @param recordBase the absolute offset of the record in {@code page}
   * @param payloadStart the absolute offset of the stored value in {@code page}
   * @param bytes the buffer to append to
   * @return {@code false} if the value is stored compressed; nothing is appended then
   */
  static boolean appendUncompressed(final MemorySegment page, final int slotIndex, final long recordBase,
      final long payloadStart, final BytesOut<?> bytes) {
    if (page.get(ValueLayout.JAVA_BYTE, payloadStart) == 1) {
      return false;
    }
    final long lengthOffset = payloadStart + 1;
    final int length = DeltaVarIntCodec.decodeSignedFromSegment(page, lengthOffset);
    final long valueStart = lengthOffset + DeltaVarIntCodec.readSignedVarintWidth(page, lengthOffset);
    StoredLength.requireInSlot(page, slotIndex, recordBase, valueStart, length, "value");
    bytes.writeSegment(page, valueStart, length);
    return true;
  }
}
