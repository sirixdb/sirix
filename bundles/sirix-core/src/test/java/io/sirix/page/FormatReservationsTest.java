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

/** Which values of FMT-220 to FMT-225 are refused as reserved, and the wording of each refusal. */
@DisplayName("Format reservations")
final class FormatReservationsTest {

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

  /** What the refusal of each reserved required page-extension tag has to name. */
  private static String purposeOf(final int tag) {
    return switch (tag) {
      case 0x81 -> "is reserved for the key generation of access-group encryption";
      case 0x82 -> "is reserved for the access group of access-group encryption";
      case 0x83 -> "is reserved for the per-record key IDs of access-group encryption";
      case 0x84 -> "is reserved for the redaction record of a page";
      default -> "";
    };
  }

  /** What the writer's refusal of each reserved tag has to name: the required tags and the digest. */
  private static String writerPurposeOf(final int tag) {
    return tag == 0x04
        ? "is reserved for the digest of a page"
        : purposeOf(tag);
  }

  @Test
  @DisplayName("only the required page-extension tags 0x81 to 0x84 are described as reserved, each for its purpose")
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
  @DisplayName("exactly the page-extension tags 0x81 to 0x84 and 0x04 are refused for writing")
  void exactlyTheReservedPageExtensionTagsAreRefusedForWriting() {
    for (int value = 0; value <= 0xFF; value++) {
      final int tag = value;
      final String purpose = writerPurposeOf(tag);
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

  /** The reserved bits of one feature word, written out from FMT-222 and FMT-225. */
  private record ReservedBit(int bit, String purpose) {
  }

  private static final ReservedBit[] INCOMPAT = {new ReservedBit(0x01, "access-group encryption"),
      new ReservedBit(0x02, "redactions"), new ReservedBit(0x04, "protected values"),
      new ReservedBit(0x08, "ledger hashes"), new ReservedBit(0x10, "redirect pages")};

  private static final ReservedBit[] READ_ONLY_COMPAT = {new ReservedBit(0x02, "blinded node hashes")};

  private static final ReservedBit[] COMPAT =
      {new ReservedBit(0x01, "a retention horizon"), new ReservedBit(0x02, "page digests")};

  /** Every single bit, every pair with a low bit, every complement of a single bit, and the ends. */
  private static int[] featureWords() {
    final int[] words = new int[Integer.SIZE * 7 + 2];
    int at = 0;
    for (int bit = 0; bit < Integer.SIZE; bit++) {
      words[at++] = 1 << bit;
      words[at++] = ~(1 << bit);
      for (final int low : new int[] {0x01, 0x02, 0x04, 0x08, 0x10}) {
        words[at++] = (1 << bit) | low;
      }
    }
    words[at++] = 0;
    words[at] = -1;
    return words;
  }

  private static void assertNamesExactlyTheReservedBits(final String word, final ReservedBit[] reserved,
      final int value, final String message) {
    final String unknown = "Unknown store feature bits in " + word;
    boolean any = false;
    for (final ReservedBit bit : reserved) {
      final String clause =
          word + " bit 0x" + Integer.toHexString(bit.bit()) + " is reserved for " + bit.purpose() + " and is not";
      if ((value & bit.bit()) != 0) {
        any = true;
        assertTrue(message.contains(clause), word + " 0x" + Integer.toHexString(value) + ": " + message);
      } else {
        assertFalse(message.contains(clause), word + " 0x" + Integer.toHexString(value) + ": " + message);
      }
    }
    if (any) {
      assertTrue(message.startsWith(unknown), message);
      assertTrue(message.endsWith("not supported in this version; the store was written by a newer version"), message);
    } else {
      assertEquals(unknown, message, word + " 0x" + Integer.toHexString(value));
    }
  }

  @Test
  @DisplayName("a feature-word refusal names exactly the reserved bits that are set, each for its purpose")
  void featureWordRefusalsNameExactlyTheReservedBitsThatAreSet() {
    for (final int value : featureWords()) {
      assertNamesExactlyTheReservedBits("incompat", INCOMPAT, value,
          FormatReservations.refusedIncompatFeaturesMessage(value, "Unknown store feature bits in incompat"));
      assertNamesExactlyTheReservedBits("readOnlyCompat", READ_ONLY_COMPAT, value,
          FormatReservations.refusedReadOnlyCompatFeaturesMessage(value,
              "Unknown store feature bits in readOnlyCompat"));
      assertNamesExactlyTheReservedBits("compat", COMPAT, value,
          FormatReservations.refusedCompatFeaturesMessage(value, "Unknown store feature bits in compat"));
    }
  }

  /** What the refusal of a retired or reserved page-kind ID has to say; empty for every other ID. */
  private static String pageKindReservation(final int id) {
    return switch (id) {
      case 7, 14 -> "page kind ID " + id + " is permanently unassigned in this format and is never written";
      case 20 -> "page kind ID 20 is reserved for redirect pages and is not supported in this version;"
          + " the page was written by a newer version";
      case 22 -> "page kind ID 22 is reserved for the row form of document pages and is not supported in this version;"
          + " the page was written by a newer version";
      default -> "";
    };
  }

  /** What the refusal of a retired or reserved record-kind ID has to say; empty for every other. */
  private static String nodeKindReservation(final int id) {
    return switch (id) {
      case 17, 18, 19, 26, 55 ->
        "record kind ID " + id + " is permanently unassigned in this format and is never written";
      case 46 -> "record kind ID 46 is reserved for erasure tombstones and is not supported in this version;"
          + " the record was written by a newer version";
      case 47 -> "record kind ID 47 is reserved for protected values and is not supported in this version;"
          + " the record was written by a newer version";
      default -> "";
    };
  }

  @Test
  @DisplayName("only the retired and reserved page-kind and record-kind IDs name a reservation")
  void onlyRetiredAndReservedKindIdsNameAReservation() {
    final String unknown = "Unknown kind";
    for (int id = 0; id <= 0xFF; id++) {
      final String page = pageKindReservation(id);
      assertEquals(page.isEmpty()
          ? unknown
          : unknown + " — " + page, FormatReservations.refusedPageKindMessage(id, unknown), "page kind " + id);
      assertEquals(!page.isEmpty(), FormatReservations.isReservedPageKindId(id), "page kind " + id);

      final String node = nodeKindReservation(id);
      assertEquals(node.isEmpty()
          ? unknown
          : unknown + " — " + node, FormatReservations.refusedNodeKindMessage(id, unknown), "record kind " + id);
      assertEquals(!node.isEmpty(), FormatReservations.isReservedNodeKindId(id), "record kind " + id);
    }
  }

  @Test
  @DisplayName("only index types 2 and 14 and hash form 2 name a reservation")
  void onlyTheReservedIndexTypeAndHashFormNameAReservation() {
    final String unknown = "Unknown value";
    for (int value = -128; value <= 0xFF; value++) {
      assertEquals(value == 14
          ? unknown + " — index type ID 14 is reserved for the erasure log and is not supported in this version;"
              + " the page was written by a newer version"
          : value == 2
              ? unknown + " — index type ID 2 is permanently unassigned in this format and is never written"
              : unknown,
          FormatReservations.refusedIndexTypeMessage(value, unknown), "index type " + value);
      assertEquals(value == 14 || value == 2, FormatReservations.isReservedIndexTypeId(value), "index type " + value);
      assertEquals(value == 2
          ? unknown + " — hash form 2 is reserved for a 32-byte digest and is not supported in this version;"
              + " the page was written by a newer version"
          : unknown, FormatReservations.refusedHashFormMessage(value, unknown), "hash form " + value);
    }
  }

  @Test
  @DisplayName("only slot 1 of a page with 13 known slots is refused as permanently unassigned")
  void onlyTheRevisionRootSlotIsRetired() {
    for (final int knownSlots : new int[] {0, 1, 4, 12, 14, 1024}) {
      FormatReservations.refuseRetiredReferenceSlot(knownSlots, true);
      FormatReservations.refuseRetiredReferenceSlot(knownSlots, false);
    }
    FormatReservations.refuseRetiredReferenceSlot(13, false);
    assertEquals(
        "Unknown reference slot 1 — reference slot 1 of a revision root page is permanently unassigned in this"
            + " format and is never written",
        assertThrows(IllegalStateException.class,
            () -> FormatReservations.refuseRetiredReferenceSlot(13, true)).getMessage());
  }

  @Test
  @DisplayName("only slot 13 of a page with 13 known slots is described as reserved for the erasure log")
  void onlyTheRevisionRootSlotNamesTheErasureLog() {
    final String unknown = "Unknown reference slot";
    final String reserved = unknown + " — reference slot 13 of a revision root page is reserved for the erasure log"
        + " and is not supported in this version; the page was written by a newer version";
    for (final int knownSlots : new int[] {0, 1, 4, 12, 13, 14, 1024}) {
      assertEquals(knownSlots == 13
          ? reserved
          : unknown, FormatReservations.refusedReferenceSlotMessage(knownSlots, true, unknown), "slots " + knownSlots);
      assertEquals(unknown, FormatReservations.refusedReferenceSlotMessage(knownSlots, false, unknown),
          "slots " + knownSlots);
    }
  }
}
