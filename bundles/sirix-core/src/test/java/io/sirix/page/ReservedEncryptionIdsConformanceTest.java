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
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The reservations of the 1.0 format for access-group encryption: the {@code incompat} store
 * feature bit (FMT-222) and the three shared required page-extension tags (FMT-223). The refusal of
 * a whole store that carries the bit is in
 * {@code io.sirix.access.ReservedStoreFeatureConformanceTest}.
 */
@DisplayName("Reserved format IDs for access-group encryption")
final class ReservedEncryptionIdsConformanceTest {

  private static final ResourceConfiguration CONFIG =
      new ResourceConfiguration.Builder("reserved-encryption-ids").build();

  private static final int[] RESERVED_TAGS = {0x81, 0x82, 0x83};

  /** What the refusal of each tag of {@link #RESERVED_TAGS} has to name. */
  private static final String[] PURPOSES =
      {"reserved for the key generation", "reserved for the access group", "reserved for the per-record key IDs"};

  private static final int[] PAYLOAD_LENGTHS = {0, 1, 8};

  private static final String FEATURE_RESERVATION = "reserved for access-group encryption";

  /** Offset of the flags byte in every page image: kind, version, flags. */
  private static final int FLAGS = 2;

  /** FMT-216's zero-run overflow fixture: flags {@code 0x03}, 64 zero bytes. */
  private static final String OVERFLOW_IMAGE = "090003400000000300000000ff40be";

  /**
   * FMT-205: an uber page of two revisions without features, and one with the three feature words.
   */
  private static final String PLAIN_UBER_IMAGE = "03000002000000";

  private static final String FEATURE_ENTRY = "c10c000000000100000000000000";

  // ---------------------------------------------------------------------------------------------
  // Images
  // ---------------------------------------------------------------------------------------------

  private static byte[] entry(final int tag, final int payloadLength) {
    final byte[] entry = new byte[2 + payloadLength];
    entry[0] = (byte) tag;
    entry[1] = (byte) payloadLength;
    Arrays.fill(entry, 2, entry.length, (byte) 0x5A);
    return entry;
  }

  private static byte[] concat(final byte[]... parts) {
    int length = 0;
    for (final byte[] part : parts) {
      length += part.length;
    }
    final byte[] result = new byte[length];
    int at = 0;
    for (final byte[] part : parts) {
      System.arraycopy(part, 0, result, at, part.length);
      at += part.length;
    }
    return result;
  }

  /**
   * Gives an image without an extension block the block {@code entries}, directly behind the flags.
   */
  private static byte[] withBlock(final byte[] image, final byte[] entries) {
    assertEquals(0, image[FLAGS] & 0x80, "the image must not carry a block yet");
    final byte[] head = Arrays.copyOf(image, FLAGS + 1);
    head[FLAGS] |= (byte) 0x80;
    return concat(head, new byte[] {(byte) entries.length}, entries,
        Arrays.copyOfRange(image, FLAGS + 1, image.length));
  }

  private static byte[] encode(final Page page) throws IOException {
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    new PagePersister().serializePage(CONFIG, sink, page, SerializationType.DATA);
    return sink.toByteArray();
  }

  private static Page decode(final byte[] image) throws IOException {
    return new PagePersister().deserializePage(CONFIG, new ByteArrayBytesIn(image), SerializationType.DATA);
  }

  private static byte[] indirectPageImage() throws IOException {
    final IndirectPage page = new IndirectPage();
    for (int offset = 0; offset < 3; offset++) {
      page.getOrCreateReference(offset).setKey(4096L + 512L * offset);
    }
    return encode(page);
  }

  private static byte[] revisionRootImage(final boolean reverted) throws IOException {
    final RevisionRootPage root;
    if (reverted) {
      final RevisionRootPage atRevert = new RevisionRootPage(new RevisionRootPage(), 3);
      atRevert.markRevertPublished();
      root = new RevisionRootPage(atRevert, 7);
    } else {
      root = new RevisionRootPage(new RevisionRootPage(), 7);
    }
    root.setCommitTimestamp(Instant.ofEpochSecond(1_700_000_000L));
    return encode(root);
  }

  private static void assertReserved(final Class<? extends RuntimeException> type, final String purpose,
      final Executable read, final String what) {
    final RuntimeException refusal = assertThrows(type, read, what);
    assertTrue(refusal.getMessage().contains(purpose), what + ": " + refusal.getMessage());
    assertTrue(refusal.getMessage().contains("not supported in this version"), what + ": " + refusal.getMessage());
  }

  private static void assertOnlyUnknown(final Class<? extends RuntimeException> type, final String unknown,
      final Executable read, final String what) {
    final RuntimeException refusal = assertThrows(type, read, what);
    assertTrue(refusal.getMessage().contains(unknown), what + ": " + refusal.getMessage());
    assertFalse(refusal.getMessage().contains("reserved"), what + ": " + refusal.getMessage());
  }

  // ---------------------------------------------------------------------------------------------
  // FMT-223: the general envelope reader
  // ---------------------------------------------------------------------------------------------

  @Test
  @DisplayName("a page with a reserved extension tag is refused naming what the tag is reserved for")
  void generalReaderRefusesTheReservedTags() throws IOException {
    final byte[][] images = {indirectPageImage(), HexFormat.of().parseHex(OVERFLOW_IMAGE)};
    for (final byte[] image : images) {
      assertDoesNotThrow(() -> decode(image));
      for (int index = 0; index < RESERVED_TAGS.length; index++) {
        for (final int payloadLength : PAYLOAD_LENGTHS) {
          final String what = "kind " + image[0] + ", tag 0x" + Integer.toHexString(RESERVED_TAGS[index]) + ", payload "
              + payloadLength;
          final byte[] reserved = withBlock(image, entry(RESERVED_TAGS[index], payloadLength));
          assertReserved(IllegalStateException.class, PURPOSES[index], () -> decode(reserved), what);

          // An optional entry in front of it does not hide it.
          final byte[] behindOptional =
              withBlock(image, concat(entry(0x05, 2), entry(RESERVED_TAGS[index], payloadLength)));
          assertReserved(IllegalStateException.class, PURPOSES[index], () -> decode(behindOptional), what);
        }
      }
    }
  }

  @Test
  @DisplayName("the refusal comes before the entry's payload and the page body are read")
  void generalReaderRefusesBeforeThePayload() throws IOException {
    final byte[] image = indirectPageImage();
    for (final int tag : RESERVED_TAGS) {
      final byte[] reserved = withBlock(image, entry(tag, 8));
      final ByteArrayBytesIn source = new ByteArrayBytesIn(reserved);
      source.readByte();
      assertThrows(IllegalStateException.class,
          () -> PageKind.INDIRECTPAGE.deserializePage(CONFIG, source, SerializationType.DATA));
      // kind, version, flags, block length, tag, entry length: the payload starts at 6.
      assertEquals(6, source.position(), "tag 0x" + Integer.toHexString(tag));
    }
  }

  @Test
  @DisplayName("other unassigned required tags stay unknown, and the optional tags 1 to 3 are skipped")
  void otherTagsKeepTheirMeaning() throws IOException {
    final byte[] image = indirectPageImage();
    // 0x84 is reserved by FMT-225 and covered by ReservedIdentifiersConformanceTest.
    for (final int tag : new int[] {0x80, 0x85, 0x90, 0xBF, 0xC1, 0xC2, 0xFF}) {
      final byte[] unknown = withBlock(image, entry(tag, 1));
      assertOnlyUnknown(IllegalStateException.class, "Unknown required page extension " + tag, () -> decode(unknown),
          "tag 0x" + Integer.toHexString(tag));
    }
    for (final int tag : new int[] {0x01, 0x02, 0x03}) {
      // The same low bits without the required bit: an unknown optional entry, dropped on rewrite.
      final Page page = decode(withBlock(image, entry(tag, 1)));
      assertArrayEquals(image, encode(page), "tag 0x" + Integer.toHexString(tag));
    }
  }

  // ---------------------------------------------------------------------------------------------
  // FMT-223: the revision-root reader and the uber-page reader
  // ---------------------------------------------------------------------------------------------

  @Test
  @DisplayName("a revision root with a reserved extension tag is refused naming the reservation")
  void revisionRootReaderRefusesTheReservedTags() throws IOException {
    final byte[] plain = revisionRootImage(false);
    final byte[] reverted = revisionRootImage(true);
    assertEquals(0, ((RevisionRootPage) decode(plain)).getLastRevertRevision());
    assertEquals(3, ((RevisionRootPage) decode(reverted)).getLastRevertRevision());
    // The reverted root's block: length 6, then the last-revert entry of six bytes.
    assertEquals(6, reverted[FLAGS + 1]);
    final byte[] lastRevertEntry = Arrays.copyOfRange(reverted, FLAGS + 2, FLAGS + 8);
    assertEquals(0x41, lastRevertEntry[0]);

    for (int index = 0; index < RESERVED_TAGS.length; index++) {
      for (final int payloadLength : PAYLOAD_LENGTHS) {
        final String what = "tag 0x" + Integer.toHexString(RESERVED_TAGS[index]) + ", payload " + payloadLength;
        final byte[] alone = withBlock(plain, entry(RESERVED_TAGS[index], payloadLength));
        assertReserved(IllegalStateException.class, PURPOSES[index], () -> decode(alone), what);

        final byte[] behindLastRevert =
            withBlock(plain, concat(lastRevertEntry, entry(RESERVED_TAGS[index], payloadLength)));
        assertReserved(IllegalStateException.class, PURPOSES[index], () -> decode(behindLastRevert), what);
      }
    }
    for (final int tag : new int[] {0x85, 0xC1}) {
      final byte[] unknown = withBlock(plain, entry(tag, 1));
      assertOnlyUnknown(IllegalStateException.class, "Unknown required page extension " + tag, () -> decode(unknown),
          "tag 0x" + Integer.toHexString(tag));
    }
  }

  @Test
  @DisplayName("an uber page with a reserved extension tag is refused naming the reservation")
  void uberPageReaderRefusesTheReservedTags() throws IOException {
    final byte[] plain = HexFormat.of().parseHex(PLAIN_UBER_IMAGE);
    final byte[] featureEntry = HexFormat.of().parseHex(FEATURE_ENTRY);
    assertEquals(2, ((UberPage) decode(plain)).getRevisionCount());
    assertEquals(new StoreFeatures(0, 1, 0), ((UberPage) decode(withBlock(plain, featureEntry))).getFeatures());

    for (int index = 0; index < RESERVED_TAGS.length; index++) {
      for (final int payloadLength : PAYLOAD_LENGTHS) {
        final String what = "tag 0x" + Integer.toHexString(RESERVED_TAGS[index]) + ", payload " + payloadLength;
        final byte[] alone = withBlock(plain, entry(RESERVED_TAGS[index], payloadLength));
        assertReserved(UnsupportedStoreFeatureException.class, PURPOSES[index], () -> decode(alone), what);

        // Tags ascend, so a reserved entry stands in front of the feature words.
        final byte[] beforeFeatures =
            withBlock(plain, concat(entry(RESERVED_TAGS[index], payloadLength), featureEntry));
        assertReserved(UnsupportedStoreFeatureException.class, PURPOSES[index], () -> decode(beforeFeatures), what);
      }
    }
    for (final int tag : new int[] {0x85, 0xC2}) {
      final byte[] unknown = withBlock(plain, entry(tag, 1));
      assertOnlyUnknown(UnsupportedStoreFeatureException.class,
          "Unknown required uber extension 0x" + Integer.toHexString(tag), () -> decode(unknown),
          "tag 0x" + Integer.toHexString(tag));
    }
  }

  // ---------------------------------------------------------------------------------------------
  // FMT-223: the writer
  // ---------------------------------------------------------------------------------------------

  private static byte[] written(final PageExtensions extensions) {
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    PageKind.writeVersionAndFlags(sink, (byte) 0, extensions);
    return sink.toByteArray();
  }

  @Test
  @DisplayName("the extension-block writer refuses a reserved tag and keeps its state")
  void writerRefusesTheReservedTags() {
    final byte[] expected =
        written(PageExtensions.builder().add(1, new byte[] {7}).add(0x85, new byte[] {8, 9}).build());
    for (int index = 0; index < RESERVED_TAGS.length; index++) {
      final int tag = RESERVED_TAGS[index];
      final PageExtensions.Builder builder = PageExtensions.builder().add(1, new byte[] {7});
      final IllegalArgumentException refusal =
          assertThrows(IllegalArgumentException.class, () -> builder.add(tag, new byte[] {1}));
      assertTrue(refusal.getMessage().contains(PURPOSES[index]), refusal.getMessage());
      assertTrue(refusal.getMessage().contains("must not be written"), refusal.getMessage());
      assertArrayEquals(expected, written(builder.add(0x85, new byte[] {8, 9}).build()),
          "the refused tag left no trace: tag 0x" + Integer.toHexString(tag));

      final PageExtensions.Builder fresh = PageExtensions.builder();
      assertThrows(IllegalArgumentException.class, () -> fresh.add(tag, new byte[0]));
      assertSame(PageExtensions.EMPTY, fresh.build());
    }
    // The neighbours of the reserved range 0x81 to 0x84 (FMT-223, FMT-225) are still writable.
    assertDoesNotThrow(() -> PageExtensions.builder().add(0x80, new byte[0]).add(0x85, new byte[0]).build());
  }

  // ---------------------------------------------------------------------------------------------
  // FMT-222: the incompat store feature bit
  // ---------------------------------------------------------------------------------------------

  @Test
  @DisplayName("an incompat word with bit 0 is refused on every access level as reserved")
  void incompatBitZeroIsRefusedAsReserved() {
    for (final int incompat : new int[] {0x1, 0x3, 0x11, 0x8000_0001, -1}) {
      final StoreFeatures features = new StoreFeatures(incompat, 0, 0);
      final String what = "incompat 0x" + Integer.toHexString(incompat);
      for (final Executable access : new Executable[] {features::requireReadable, features::requireWritable,
          features::requireToolCompatible}) {
        final UnsupportedStoreFeatureException refusal =
            assertThrows(UnsupportedStoreFeatureException.class, access, what);
        assertTrue(refusal.getMessage().contains(FEATURE_RESERVATION), refusal.getMessage());
        assertTrue(refusal.getMessage().contains("not supported in this version"), refusal.getMessage());
        // The refusal still reports every unknown bit of the word.
        assertTrue(refusal.getMessage().contains("incompat: 0x" + Integer.toHexString(incompat)), refusal.getMessage());
      }
    }
  }

  @Test
  @DisplayName("the other incompat bits never name access-group encryption, and bit 0 of the other words is judged as before")
  void otherFeatureBitsKeepTheirMeaning() {
    for (int bit = 1; bit < Integer.SIZE; bit++) {
      final StoreFeatures features = new StoreFeatures(1 << bit, 0, 0);
      for (final Executable access : new Executable[] {features::requireReadable, features::requireWritable,
          features::requireToolCompatible}) {
        final UnsupportedStoreFeatureException refusal =
            assertThrows(UnsupportedStoreFeatureException.class, access, "incompat bit " + bit);
        assertTrue(refusal.getMessage().contains("Unknown store feature bits in incompat"), refusal.getMessage());
        assertFalse(refusal.getMessage().contains(FEATURE_RESERVATION), refusal.getMessage());
        // Bits 1 to 4 are reserved by FMT-225; every higher bit names no reservation at all.
        assertEquals(bit <= 4, refusal.getMessage().contains("reserved"), refusal.getMessage());
      }
    }
    // FMT-209 owns readOnlyCompat bit 0: known, so every access level passes.
    final StoreFeatures readOnlyCompat = new StoreFeatures(0, 1, 0);
    assertDoesNotThrow(readOnlyCompat::requireReadable);
    assertDoesNotThrow(readOnlyCompat::requireWritable);
    assertDoesNotThrow(readOnlyCompat::requireToolCompatible);
    // compat bit 0 is not reserved for access-group encryption (FMT-225 reserves it for a retention
    // horizon): ordinary access passes and a maintenance tool is refused.
    final StoreFeatures compat = new StoreFeatures(0, 0, 1);
    assertDoesNotThrow(compat::requireReadable);
    assertDoesNotThrow(compat::requireWritable);
    final UnsupportedStoreFeatureException compatRefusal =
        assertThrows(UnsupportedStoreFeatureException.class, compat::requireToolCompatible);
    assertTrue(compatRefusal.getMessage().contains("Unknown store feature bits in compat"), compatRefusal.getMessage());
    assertFalse(compatRefusal.getMessage().contains(FEATURE_RESERVATION), compatRefusal.getMessage());
    // compat bit 2 is unassigned: a maintenance tool is refused as unknown.
    assertOnlyUnknown(UnsupportedStoreFeatureException.class, "Unknown store feature bits in compat",
        new StoreFeatures(0, 0, 4)::requireToolCompatible, "compat bit 2");
    assertDoesNotThrow(StoreFeatures.NONE::requireToolCompatible);
  }
}
