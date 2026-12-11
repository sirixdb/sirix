/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The reserved values of FMT-220 to FMT-223 and the wording of their refusals. */
@DisplayName("Format reservations")
final class FormatReservationsTest {

  @Test
  @DisplayName("the reserved values are the ones the specification names")
  void reservedValuesArePinned() {
    assertEquals(5, FormatReservations.RESERVED_CODEC_ID_ZSTD);
    assertEquals(0x01, FormatReservations.RESERVED_INDIRECT_PAGE_FLAG_REFERENCE_FORM);
    assertEquals(0x0000_0001, FormatReservations.RESERVED_INCOMPAT_FEATURE_ACCESS_GROUP_ENCRYPTION);
    assertEquals(0x81, FormatReservations.RESERVED_PAGE_EXTENSION_KEY_GENERATION);
    assertEquals(0x82, FormatReservations.RESERVED_PAGE_EXTENSION_ACCESS_GROUP);
    assertEquals(0x83, FormatReservations.RESERVED_PAGE_EXTENSION_RECORD_KEY_IDS);
  }

  @Test
  @DisplayName("only codec ID 5 is described as reserved for Zstandard")
  void onlyTheReservedCodecIdNamesTheReservation() {
    final String unknown = "unknown body codec";
    for (int codec = -128; codec <= 255; codec++) {
      final String message = FormatReservations.refusedCodecMessage(codec, unknown);
      if (codec == 5) {
        assertTrue(message.startsWith(unknown), message);
        assertTrue(message.contains("codec ID 5 is reserved for Zstandard"), message);
        assertTrue(message.contains("not supported in this version"), message);
      } else {
        assertEquals(unknown, message, "codec " + codec);
      }
    }
  }

  @Test
  @DisplayName("exactly the flags bytes that set 0x01 are refused as reserved")
  void exactlyTheReservedIndirectFlagIsRefused() {
    for (int value = 0; value <= 0xFF; value++) {
      final byte flags = (byte) value;
      if ((value & 0x01) == 0) {
        assertDoesNotThrow(() -> FormatReservations.refuseReservedIndirectPageFlags(flags), "flags " + value);
        continue;
      }
      final IllegalStateException refusal = assertThrows(IllegalStateException.class,
          () -> FormatReservations.refuseReservedIndirectPageFlags(flags), "flags " + value);
      final String message = refusal.getMessage();
      assertTrue(message.contains("flags 0x" + Integer.toHexString(value) + " set flag 0x1"), message);
      assertTrue(message.contains("reserved for a later reference form"), message);
      assertTrue(message.contains("not supported in this version"), message);
      assertFalse(message.contains("Zstandard"), message);
    }
  }

  /** What the message of each reserved page-extension tag has to name. */
  private static String purposeOf(final int tag) {
    return switch (tag) {
      case 0x81 -> "is reserved for the key generation of access-group encryption";
      case 0x82 -> "is reserved for the access group of access-group encryption";
      case 0x83 -> "is reserved for the per-record key IDs of access-group encryption";
      default -> "";
    };
  }

  @Test
  @DisplayName("only the page-extension tags 0x81 to 0x83 are described as reserved, each for its purpose")
  void onlyTheReservedPageExtensionTagsNameTheirReservation() {
    final String unknown = "Unknown required page extension";
    for (int tag = 0; tag <= 0xFF; tag++) {
      final String message = FormatReservations.refusedPageExtensionMessage(tag, unknown);
      final String purpose = purposeOf(tag);
      if (purpose.isEmpty()) {
        assertEquals(unknown, message, "tag " + tag);
        continue;
      }
      assertTrue(message.startsWith(unknown), message);
      assertTrue(message.contains("page extension 0x" + Integer.toHexString(tag) + " " + purpose), message);
      assertTrue(message.contains("not supported in this version"), message);
    }
  }

  @Test
  @DisplayName("exactly the page-extension tags 0x81 to 0x83 are refused for writing")
  void exactlyTheReservedPageExtensionTagsAreRefusedForWriting() {
    for (int value = 0; value <= 0xFF; value++) {
      final int tag = value;
      final String purpose = purposeOf(tag);
      if (purpose.isEmpty()) {
        assertDoesNotThrow(() -> FormatReservations.refuseWritingReservedPageExtension(tag), "tag " + tag);
        continue;
      }
      final IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
          () -> FormatReservations.refuseWritingReservedPageExtension(tag), "tag " + tag);
      assertTrue(refusal.getMessage().contains("Page extension 0x" + Integer.toHexString(tag) + " " + purpose),
          refusal.getMessage());
      assertTrue(refusal.getMessage().contains("must not be written by this version"), refusal.getMessage());
    }
  }

  @Test
  @DisplayName("exactly the incompat words that set bit 0 are described as reserved for access-group encryption")
  void exactlyTheReservedIncompatBitNamesTheReservation() {
    final String unknown = "Unknown store feature bits in incompat";
    for (int bit = 0; bit < Integer.SIZE; bit++) {
      for (final int incompat : new int[] {1 << bit, (1 << bit) | 1, ~(1 << bit)}) {
        final String message = FormatReservations.refusedIncompatFeaturesMessage(incompat, unknown);
        if ((incompat & 1) == 0) {
          assertEquals(unknown, message, "incompat 0x" + Integer.toHexString(incompat));
          continue;
        }
        assertTrue(message.startsWith(unknown), message);
        assertTrue(message.contains("incompat bit 0x1 is reserved for access-group encryption"), message);
        assertTrue(message.contains("not supported in this version"), message);
      }
    }
    assertEquals(unknown, FormatReservations.refusedIncompatFeaturesMessage(0, unknown));
  }
}
