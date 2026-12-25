/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.UnsupportedStoreFeatureException;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.interfaces.Page;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Properties of the reservations and of the feature words (FMT-204, FMT-225, FMT-403), over every
 * value of each field: an unknown feature bit is always refused in its class, every reserved bit
 * that is set is named, every hash form but 0 and 1 is refused, and every extension tag is refused
 * or skipped by its class.
 */
class FormatReservationsPropertyTest {

  private static final ResourceConfiguration CONFIG =
      new ResourceConfiguration.Builder("format-reservations-property").build();

  /** FMT-209: the one feature bit a 1.0 engine knows, in the readOnlyCompat word. */
  private static final int KNOWN_READ_ONLY_COMPAT = 0x00000001;

  /** The reserved bits of each word and what each is for, written out from FMT-222 and FMT-225. */
  private static final int[] RESERVED_INCOMPAT = {0x01, 0x02, 0x04, 0x08, 0x10};
  private static final String[] INCOMPAT_PURPOSES =
      {"access-group encryption", "redactions", "protected values", "ledger hashes", "redirect pages"};
  private static final int[] RESERVED_READ_ONLY_COMPAT = {0x02};
  private static final String[] READ_ONLY_COMPAT_PURPOSES = {"blinded node hashes"};
  private static final int[] RESERVED_COMPAT = {0x01, 0x02};
  private static final String[] COMPAT_PURPOSES = {"a retention horizon", "page digests"};

  /**
   * Feature words: zero, the known bit, single bits and small masks far more often than a uniform
   * draw would give them, plus arbitrary words.
   */
  @Provide
  Arbitrary<Integer> word() {
    return Arbitraries.oneOf(Arbitraries.just(0), Arbitraries.just(KNOWN_READ_ONLY_COMPAT),
        Arbitraries.integers().between(0, 31).map(bit -> 1 << bit), Arbitraries.integers().between(0, 0x3F),
        Arbitraries.integers());
  }

  private static void assertRefusal(final Runnable access, final String word, final int unknown,
      final int[] reservedBits, final String[] purposes) {
    final UnsupportedStoreFeatureException refusal = assertThrows(UnsupportedStoreFeatureException.class, access::run);
    final String message = refusal.getMessage();
    assertTrue(message.startsWith("Unknown store feature bits in " + word + ": 0x" + Integer.toHexString(unknown)
        + "; upgrade to a release supporting these bits"), message);
    boolean anyReserved = false;
    for (int i = 0; i < reservedBits.length; i++) {
      final String clause =
          word + " bit 0x" + Integer.toHexString(reservedBits[i]) + " is reserved for " + purposes[i] + " and is not";
      final boolean set = (unknown & reservedBits[i]) != 0;
      anyReserved |= set;
      assertEquals(set, message.contains(clause), message);
    }
    assertEquals(anyReserved, message.contains("reserved"), message);
  }

  @Property(tries = 2000)
  void everyFeatureWordFollowsTheAccessMatrixAndNamesItsReservedBits(@ForAll("word") final int incompat,
      @ForAll("word") final int readOnlyCompat, @ForAll("word") final int compat) {
    final StoreFeatures features = new StoreFeatures(incompat, readOnlyCompat, compat);
    final int unknownReadOnlyCompat = readOnlyCompat & ~KNOWN_READ_ONLY_COMPAT;
    assertEquals(unknownReadOnlyCompat != 0, features.hasUnknownReadOnlyCompat());

    if (incompat != 0) {
      // An unknown incompat bit refuses every access, whatever the other words hold.
      assertRefusal(features::requireReadable, "incompat", incompat, RESERVED_INCOMPAT, INCOMPAT_PURPOSES);
      assertRefusal(features::requireWritable, "incompat", incompat, RESERVED_INCOMPAT, INCOMPAT_PURPOSES);
      assertRefusal(features::requireToolCompatible, "incompat", incompat, RESERVED_INCOMPAT, INCOMPAT_PURPOSES);
      return;
    }
    assertDoesNotThrow(features::requireReadable);
    if (unknownReadOnlyCompat != 0) {
      // An unknown readOnlyCompat bit leaves reads and refuses every write and every tool.
      assertRefusal(features::requireWritable, "readOnlyCompat", unknownReadOnlyCompat, RESERVED_READ_ONLY_COMPAT,
          READ_ONLY_COMPAT_PURPOSES);
      assertRefusal(features::requireToolCompatible, "readOnlyCompat", unknownReadOnlyCompat, RESERVED_READ_ONLY_COMPAT,
          READ_ONLY_COMPAT_PURPOSES);
      return;
    }
    assertDoesNotThrow(features::requireWritable);
    if (compat != 0) {
      // An unknown compat bit refuses a tool and nothing else.
      assertRefusal(features::requireToolCompatible, "compat", compat, RESERVED_COMPAT, COMPAT_PURPOSES);
      return;
    }
    assertDoesNotThrow(features::requireToolCompatible);
  }

  private static byte[] encode(final Page page) throws IOException {
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    new PagePersister().serializePage(CONFIG, sink, page, SerializationType.DATA);
    return sink.toByteArray();
  }

  private static Page decode(final byte[] image) throws IOException {
    return new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(image), SerializationType.DATA);
  }

  /** The uber page image of FMT-205, written by hand. */
  private static byte[] uberImage(final int incompat, final int readOnlyCompat, final int compat, final int revisions) {
    if ((incompat | readOnlyCompat | compat) == 0) {
      return ByteBuffer.allocate(7).order(ByteOrder.LITTLE_ENDIAN).put(new byte[] {3, 0, 0}).putInt(revisions).array();
    }
    return ByteBuffer.allocate(22)
                     .order(ByteOrder.LITTLE_ENDIAN)
                     .put(new byte[] {3, 0, (byte) 0x80, 14, (byte) 0xC1, 12})
                     .putInt(incompat)
                     .putInt(readOnlyCompat)
                     .putInt(compat)
                     .putInt(revisions)
                     .array();
  }

  @Property(tries = 1000)
  void everyFeatureWordRoundTripsThroughTheUberPage(@ForAll("word") final int incompat,
      @ForAll("word") final int readOnlyCompat, @ForAll("word") final int compat,
      @ForAll @IntRange(min = 1, max = 1_000_000) final int revisions) throws IOException {
    final byte[] image = uberImage(incompat, readOnlyCompat, compat, revisions);
    final UberPage page = (UberPage) decode(image);
    assertEquals(new StoreFeatures(incompat, readOnlyCompat, compat), page.getFeatures());
    assertEquals(revisions, page.getRevisionCount());
    // Reading a word neither drops nor adds a bit, reserved or not: the writer emits it unchanged.
    assertArrayEquals(image, encode(page));
  }

  /**
   * An indirect page with one reference whose reference block (FMT-228) has the given hash form, and
   * whose child is followed by {@code hashBytes} bytes of hash.
   */
  private static byte[] indirectImageWithHashForm(final int hashForm, final int hashBytes) throws IOException {
    final IndirectPage page = new IndirectPage();
    page.getOrCreateReference(0).setKey(4096L);
    final byte[] plain = encode(page);
    // The block of the page's only reference is followed by its two-byte slot offset alone:
    // [base = 4096 / 8 as a varint: 80 04][hash form u8 = 0][child u8 = 0][slot offset i16 = 0].
    final int formAt = plain.length - 2 - Short.BYTES;
    assertEquals(0, plain[formAt]);
    assertEquals(0, plain[formAt + 1], "the child stands at the base and has no hash");
    assertEquals((byte) 0x80, plain[formAt - 2], "the base sits directly before the form byte");
    assertEquals(0x04, plain[formAt - 1], "the base sits directly before the form byte");
    final byte[] image = new byte[plain.length + hashBytes];
    System.arraycopy(plain, 0, image, 0, formAt);
    image[formAt] = (byte) hashForm;
    // Bit 1 of the child says that a hash follows it.
    image[formAt + 1] = (byte) (hashBytes == 0
        ? 0
        : 2);
    Arrays.fill(image, formAt + 2, formAt + 2 + hashBytes, (byte) 0x33);
    System.arraycopy(plain, formAt + 2, image, formAt + 2 + hashBytes, Short.BYTES);
    return image;
  }

  @Property
  void everyHashFormButNoneAndXxh3IsRefused(@ForAll @IntRange(min = 0, max = 255) final int hashForm)
      throws IOException {
    if (hashForm == 0) {
      assertEquals(4096L, ((IndirectPage) decode(indirectImageWithHashForm(0, 0))).getReferences().get(0).getKey());
      return;
    }
    if (hashForm == 1) {
      final IndirectPage page = (IndirectPage) decode(indirectImageWithHashForm(1, Long.BYTES));
      assertEquals(0x3333333333333333L, page.getReferences().get(0).getHashAsLong());
      return;
    }
    // Whatever follows the form byte, eight bytes, thirty-two or none: the form is refused first.
    for (final int hashBytes : new int[] {0, Long.BYTES, 32}) {
      final byte[] image = indirectImageWithHashForm(hashForm, hashBytes);
      final IllegalStateException refusal = assertThrows(IllegalStateException.class, () -> decode(image));
      assertTrue(refusal.getMessage().contains("Unknown page reference hash form " + hashForm), refusal.getMessage());
      assertEquals(hashForm == 2, refusal.getMessage().contains("reserved for a 32-byte digest"), refusal.getMessage());
    }
  }

  @Property(tries = 2000)
  void everyExtensionTagIsRefusedOrSkippedByItsClass(@ForAll @IntRange(min = 0, max = 255) final int tag,
      @ForAll @IntRange(min = 0, max = 40) final int payloadLength) throws IOException {
    final IndirectPage page = new IndirectPage();
    page.getOrCreateReference(0).setKey(4096L);
    final byte[] plain = encode(page);
    // [kind][version][flags | 0x80][block length][tag][payload length][payload][body]
    final byte[] image = new byte[plain.length + 3 + payloadLength];
    System.arraycopy(plain, 0, image, 0, 3);
    image[2] |= (byte) 0x80;
    image[3] = (byte) (2 + payloadLength);
    image[4] = (byte) tag;
    image[5] = (byte) payloadLength;
    Arrays.fill(image, 6, 6 + payloadLength, (byte) 0x5A);
    System.arraycopy(plain, 3, image, 6 + payloadLength, plain.length - 3);

    if ((tag & 0x80) == 0) {
      // Optional, the reserved digest tag 0x04 included: skipped, and gone after a rewrite.
      assertArrayEquals(plain, encode(decode(image)));
      return;
    }
    final IllegalStateException refusal = assertThrows(IllegalStateException.class, () -> decode(image));
    assertTrue(refusal.getMessage().contains("Unknown required page extension " + tag), refusal.getMessage());
    final boolean reserved = tag >= 0x81 && tag <= 0x84;
    assertEquals(reserved, refusal.getMessage().contains("is reserved for"), refusal.getMessage());
  }
}
