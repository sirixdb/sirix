/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Verifies("FMT-249")
final class OverflowChecksumWireTest {
  @Test
  void formFourStoresExactlyFourBigEndianBytesIncludingZero() {
    final byte[] expected = HexFormat.of().parseHex("04fedcba9800000000");
    final BytesIn<?> source = Bytes.wrapForRead(expected);
    final int form = OverflowReferences.readForm(source);
    assertEquals(4, form);
    assertEquals(4, OverflowReferences.hashBytes(form));
    final PageReference first = new PageReference().setKey(8);
    final PageReference second = new PageReference().setKey(16);
    OverflowReferences.readHash(source, form, first);
    OverflowReferences.readHash(source, form, second);
    assertEquals(0, source.remaining());
    assertEquals(0xfedcba98L, first.getHashAsLong());
    assertEquals(0, second.getHashAsLong());
    assertTrue(second.hasHash());
    final PageReference copy = new PageReference(second);
    final PageReference copiedHash = new PageReference().setKey(16);
    copiedHash.copyHashFrom(copy);
    assertTrue(copiedHash.hasHash());
    assertTrue(first.usesOverflowChecksum());
    assertTrue(copiedHash.usesOverflowChecksum());
    try (MemorySegmentBytesOut out = new MemorySegmentBytesOut(expected.length)) {
      out.writeByte((byte) form);
      OverflowReferences.writeHash(out, form, first);
      OverflowReferences.writeHash(out, form, copiedHash);
      assertArrayEquals(expected, out.toByteArray());
    }
  }

  @Test
  void allOtherFormsAreRejectedIncludingTheRetiredForm() {
    for (int form = 1; form < 256; form++) {
      if (form == 4) {
        continue;
      }
      final int rejected = form;
      final var failure = assertThrows(IllegalStateException.class,
          () -> OverflowReferences.readForm(Bytes.wrapForRead(new byte[] {(byte) rejected})));
      assertTrue(failure.getMessage().contains("hash form " + form));
      if (form == 2) {
        assertTrue(failure.getMessage().contains("reserved for a 32-byte digest"));
      }
    }
  }
}
