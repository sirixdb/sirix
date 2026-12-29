/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-219 for the numbers that a row page keeps as bytes: what the number writer gives, and nothing else. */
@Verifies("FMT-263")
@Verifies("FMT-268")
final class NumberOfBytesTest {

  private static boolean isNumber(final byte[] bytes) {
    // With bytes around it that do not belong to it.
    final byte[] around = new byte[bytes.length + 4];
    Arrays.fill(around, (byte) 1);
    System.arraycopy(bytes, 0, around, 2, bytes.length);
    final boolean number = RowRecords.isNumberOfBytes(MemorySegment.ofArray(around), 2, bytes.length);
    // It reads none of them: the same without them, when a read behind the end is an error.
    assertEquals(number, RowRecords.isNumberOfBytes(MemorySegment.ofArray(bytes), 0, bytes.length));
    return number;
  }

  @Test
  void aStoredNumberIsOneAndEachPartOfItIsNone() {
    final List<Number> numbers = List.of(0f, 1.5f, BigInteger.ZERO, BigInteger.TWO.pow(200).negate(),
        BigInteger.TWO.pow(8 * 127 - 2), BigInteger.TWO.pow(8 * 128), BigInteger.TWO.pow(20_000), BigDecimal.ZERO,
        new BigDecimal("1.25"), new BigDecimal(BigInteger.TWO.pow(3_000), 64), new BigDecimal(BigInteger.TEN,
            Integer.MIN_VALUE), new BigDecimal(BigInteger.TEN, Integer.MAX_VALUE));
    for (final Number number : numbers) {
      final BytesOut<?> out = Bytes.elasticOffHeapByteBuffer();
      NodeKind.serializeNumber(number, out);
      final byte[] bytes = out.toByteArray();
      assertTrue(isNumber(bytes), number.getClass() + " of " + bytes.length + " bytes");
      for (int length = 0; length < bytes.length; length++) {
        assertFalse(isNumber(Arrays.copyOf(bytes, length)), length + " bytes of " + bytes.length);
      }
      assertFalse(isNumber(Arrays.copyOf(bytes, bytes.length + 1)), "a byte more than " + bytes.length);
    }
  }

  /** Tags without bytes, no digits, lengths that lead elsewhere, a length and a scale that do not end. */
  @ParameterizedTest
  @ValueSource(strings = {"0000000000", "0203050709", "030101", "7f0101", "060101", "040000", "05000000", "0480808080800101",
      "05018181818181818101", "050101818181818101", "04ffffffff0f01", "0402010101", "05020101", "04ffffffff"})
  void nothingElseIsANumber(final String bytes) {
    assertFalse(isNumber(HexFormat.of().parseHex(bytes)));
  }
}
