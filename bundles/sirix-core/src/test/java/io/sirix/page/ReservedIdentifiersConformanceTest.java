/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.UnsupportedStoreFeatureException;
import io.sirix.index.IndexType;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.page.interfaces.Page;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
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
 * FMT-224 and FMT-225 at the readers and writers of the format: every retired identifier and every
 * identifier reserved for erasure, retention and ledger hashes is refused where it is read, with an
 * error that names the reservation, and a neighbouring unassigned identifier is refused without
 * one. The store feature bits of FMT-225 are covered on whole words by
 * {@code FormatReservationsTest} and {@code FormatReservationsPropertyTest}, and on a store by
 * {@code io.sirix.format.FormatCompatibilityFixtureTest}.
 */
@DisplayName("Retired and reserved identifiers of the 1.0 format")
final class ReservedIdentifiersConformanceTest {

  private static final ResourceConfiguration CONFIG = new ResourceConfiguration.Builder("reserved-identifiers").build();

  private static final String NOT_SUPPORTED = "not supported in this version";

  private static final String RETIRED = "is permanently unassigned in this format";

  /** Offset of the flags byte in every page image: kind, version, flags. */
  private static final int FLAGS = 2;

  /** FMT-205: an uber page of two revisions without features. */
  private static final String PLAIN_UBER_IMAGE = "03000002000000";

  private static final int[] PAYLOAD_LENGTHS = {0, 1, 8};

  // ---------------------------------------------------------------------------------------------
  // Images and assertions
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

  private static byte[] revisionRootImage() throws IOException {
    final RevisionRootPage root = new RevisionRootPage(new RevisionRootPage(), 7);
    root.setCommitTimestamp(Instant.ofEpochSecond(1_700_000_000L));
    // Every slot the format assigns is present, so the bitmap is the largest a 1.0 writer emits.
    for (int slot = 0; slot < RevisionRootPage.REVISION_ROOT_PAGE_REFERENCE_COUNT; slot++) {
      if (slot != 1 && slot != 13 && slot != 14) { // retired, reserved and taken
        root.getOrCreateReference(slot).setKey(8192L + 512L * slot);
      }
    }
    return encode(root);
  }

  private static String refusalOf(final Class<? extends RuntimeException> type, final Executable read,
      final String what) {
    final String message = assertThrows(type, read, what).getMessage();
    assertTrue(message != null && !message.isEmpty(), what);
    return message;
  }

  private static void assertReserved(final String message, final String reservation, final String what) {
    assertTrue(message.contains(reservation), what + ": " + message);
    assertTrue(message.contains(NOT_SUPPORTED), what + ": " + message);
    assertFalse(message.contains(RETIRED), what + ": " + message);
  }

  private static void assertRetired(final String message, final String subject, final String what) {
    assertTrue(message.contains(subject + " " + RETIRED), what + ": " + message);
    assertFalse(message.contains("reserved"), what + ": " + message);
    assertFalse(message.contains(NOT_SUPPORTED), what + ": " + message);
  }

  private static void assertPlainUnknown(final String message, final String what) {
    assertFalse(message.contains("reserved"), what + ": " + message);
    assertFalse(message.contains("unassigned"), what + ": " + message);
  }

  // ---------------------------------------------------------------------------------------------
  // Page kinds: FMT-224 (7, 14) and FMT-225 (20)
  // ---------------------------------------------------------------------------------------------

  @Test
  @DisplayName("a page image of a retired or reserved page kind is refused naming the reservation")
  void pageKindsAreRefusedWhereAPageIsRead() {
    for (final int id : new int[] {7, 14}) {
      final String what = "page kind " + id;
      assertRetired(refusalOf(IllegalStateException.class, () -> PageKind.getKind((byte) id), what),
          "page kind ID " + id, what);
      assertRetired(refusalOf(IllegalStateException.class, () -> decode(new byte[] {(byte) id, 0, 0}), what),
          "page kind ID " + id, what);
    }
    assertReserved(refusalOf(IllegalStateException.class, () -> PageKind.getKind((byte) 20), "page kind 20"),
        "page kind ID 20 is reserved for redirect pages", "page kind 20");
    final ByteArrayBytesIn source = new ByteArrayBytesIn(new byte[] {20, 0, 0, 1, 2, 3});
    assertReserved(
        refusalOf(IllegalStateException.class,
            () -> new PagePersister().deserializePage(CONFIG, source, SerializationType.DATA), "page kind 20"),
        "page kind ID 20 is reserved for redirect pages", "page kind 20");
    assertEquals(1, source.position(), "the refusal comes before any byte behind the kind is read");

    for (final int id : new int[] {0, 22, 23, 25, 127, 128, 255}) {
      final String what = "page kind " + id;
      final String message = refusalOf(IllegalStateException.class, () -> PageKind.getKind((byte) id), what);
      // An ID that is neither assigned, retired nor reserved keeps the refusal it always had.
      assertEquals("Unknown PageKind id: " + (byte) id + " (0x" + Integer.toHexString(id) + ")", message);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Record kinds: FMT-224 (17, 18, 19, 26, 55) and FMT-225 (46, 47)
  // ---------------------------------------------------------------------------------------------

  /** A slotted page whose slot 0 is populated with a directory entry of the given kind. */
  private static MemorySegment slottedPageWithKind(final Arena arena, final int nodeKindId) {
    final MemorySegment page = arena.allocate(PageLayout.INITIAL_PAGE_SIZE);
    PageLayout.initializePage(page, 0L, 1, IndexType.DOCUMENT.getID(), false);
    PageLayout.setDirEntry(page, 0, 0, 16, nodeKindId);
    return page;
  }

  @Test
  @DisplayName("a record of a retired or reserved kind is refused at the lookup and at the flyweight binding")
  void recordKindsAreRefusedWhereARecordIsRead() {
    final LongHashFunction hash = LongHashFunction.xx3();
    try (final Arena arena = Arena.ofConfined()) {
      for (final int id : new int[] {17, 18, 19, 26, 55}) {
        final String what = "record kind " + id;
        assertRetired(refusalOf(IllegalStateException.class, () -> NodeKind.getKind((byte) id), what),
            "record kind ID " + id, what);
        final MemorySegment page = slottedPageWithKind(arena, id);
        assertEquals(id, PageLayout.getDirNodeKindId(page, 0));
        assertRetired(refusalOf(IllegalArgumentException.class,
            () -> FlyweightNodeFactory.createAndBind(page, 0, 1L, hash), what), "record kind ID " + id, what);
      }
      final int[] reserved = {46, 47};
      final String[] reservations = {"record kind ID 46 is reserved for erasure tombstones",
          "record kind ID 47 is reserved for protected values"};
      for (int index = 0; index < reserved.length; index++) {
        final int id = reserved[index];
        final String what = "record kind " + id;
        assertReserved(refusalOf(IllegalStateException.class, () -> NodeKind.getKind((byte) id), what),
            reservations[index], what);
        final MemorySegment page = slottedPageWithKind(arena, id);
        assertReserved(refusalOf(IllegalArgumentException.class,
            () -> FlyweightNodeFactory.createAndBind(page, 0, 1L, hash), what), reservations[index], what);
      }
      for (final int id : new int[] {10, 21, 54, 57, 63, 64, 200, 255}) {
        final String what = "record kind " + id;
        final String lookup = refusalOf(IllegalStateException.class, () -> NodeKind.getKind((byte) id), what);
        assertTrue(lookup.contains("Unknown NodeKind id: " + id), lookup);
        assertPlainUnknown(lookup, what);
        if (id <= PageLayout.MAX_COMPACT_DIR_NODE_KIND_ID) {
          final MemorySegment page = slottedPageWithKind(arena, id);
          final String binding = refusalOf(IllegalArgumentException.class,
              () -> FlyweightNodeFactory.createAndBind(page, 0, 1L, hash), what);
          assertTrue(binding.contains("Unknown flyweight node kind ID: " + id), binding);
          assertPlainUnknown(binding, what);
        }
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Index type 14, hash form 2 and reference slot 13 (FMT-225)
  // ---------------------------------------------------------------------------------------------

  @Test
  @DisplayName("index type 14 is refused as reserved for the erasure log")
  void theReservedIndexTypeIsRefused() {
    assertReserved(refusalOf(IllegalStateException.class, () -> IndexType.getType((byte) 14), "index type 14"),
        "index type ID 14 is reserved for the erasure log", "index type 14");
    for (final int id : new int[] {-1, 16, 17, 100, 127, -128}) {
      final String message = refusalOf(IllegalStateException.class, () -> IndexType.getType((byte) id), "id " + id);
      assertEquals("Unknown IndexType id: " + id, message);
    }
    for (final IndexType type : IndexType.values()) {
      assertSame(type, IndexType.getType(type.getID()));
    }
  }

  /**
   * The indirect page image with the hash form of its reference block (FMT-228) replaced and a hash
   * behind its first child, written by hand from the kind-4 layout: kind, version, flags, the
   * four-reference delegate ({@code 0}), the reference count, then the block: the base, the hash
   * form, and the children.
   */
  private static byte[] indirectPageWithHashForm(final int hashForm, final byte[] hash) throws IOException {
    final byte[] plain = indirectPageImage();
    final IndirectPage page = (IndirectPage) decode(plain);
    assertEquals(4096L, page.getReferences().get(0).getKey());
    final int formAt = firstHashFormOffset(plain);
    assertEquals(0, plain[formAt], "a block without a hash carries form 0");
    // The first child: 1024 bytes below the base, as a varint of two bytes. Bit 1 says that a hash
    // follows it.
    assertEquals((byte) 0x80, plain[formAt + 1]);
    assertEquals(0x08, plain[formAt + 2]);
    final byte[] head = Arrays.copyOf(plain, formAt);
    return concat(head, new byte[] {(byte) hashForm, (byte) 0x82, 0x08}, hash,
        Arrays.copyOfRange(plain, formAt + 3, plain.length));
  }

  /**
   * The offset of the hash form of the page's reference block: behind the delegate type, the
   * reference count and the base. The largest key of the page is 5120, so the base is 640 frames, a
   * varint of two bytes.
   */
  private static int firstHashFormOffset(final byte[] indirectImage) {
    final int at = FLAGS + 1;
    if (indirectImage[at] == 0 && indirectImage[at + 2] == (byte) 0x80 && indirectImage[at + 3] == 0x05) {
      return at + 4;
    }
    throw new AssertionError("reference block not found in " + HexFormat.of().formatHex(indirectImage));
  }

  @Test
  @DisplayName("hash form 2 is refused as reserved for a 32-byte digest, before a hash is read")
  void theReservedHashFormIsRefused() throws IOException {
    final byte[] eight = {1, 2, 3, 4, 5, 6, 7, 8};
    final IndirectPage hashed = (IndirectPage) decode(indirectPageWithHashForm(3, eight));
    assertEquals(0x0102030405060708L, hashed.getReferences().get(0).getHashAsLong(), "form 3 is read");

    final byte[] digest = new byte[32];
    Arrays.fill(digest, (byte) 0x11);
    final byte[] reserved = indirectPageWithHashForm(2, digest);
    assertReserved(refusalOf(IllegalStateException.class, () -> decode(reserved), "hash form 2"),
        "hash form 2 is reserved for a 32-byte digest", "hash form 2");
    final ByteArrayBytesIn source = new ByteArrayBytesIn(reserved);
    source.readByte();
    assertThrows(IllegalStateException.class,
        () -> PageKind.INDIRECTPAGE.deserializePage(CONFIG, source, SerializationType.DATA));
    assertEquals(firstHashFormOffset(indirectPageImage()) + 1, source.position(),
        "the refusal comes directly behind the form byte");

    for (final int form : new int[] {4, 5, 127, 128, 255}) {
      final byte[] unknown = indirectPageWithHashForm(form, eight);
      final String message = refusalOf(IllegalStateException.class, () -> decode(unknown), "hash form " + form);
      assertTrue(message.contains("Unknown page reference hash form " + form), message);
      assertPlainUnknown(message, "hash form " + form);
    }
  }

  /** The offset of the two-byte bitmap length of a revision root image without an extension block. */
  private static final int REVISION_ROOT_BITMAP_LENGTH = FLAGS + 1;

  /** A revision root whose reference bitmap is replaced by {@code bitmap}, two bytes. */
  private static byte[] revisionRootWithBitmap(final byte[] plain, final int low, final int high) {
    assertEquals(2, plain[REVISION_ROOT_BITMAP_LENGTH], "sixteen slots take a bitmap of two bytes");
    assertEquals(0, plain[REVISION_ROOT_BITMAP_LENGTH + 1]);
    final byte[] image = plain.clone();
    image[REVISION_ROOT_BITMAP_LENGTH + 2] = (byte) low;
    image[REVISION_ROOT_BITMAP_LENGTH + 3] = (byte) high;
    return image;
  }

  @Test
  @DisplayName("a revision root that names reference slot 13 is refused as reserved for the erasure log")
  void theReservedRevisionRootSlotIsRefused() throws IOException {
    final byte[] plain = revisionRootImage();
    assertEquals(16, RevisionRootPage.REVISION_ROOT_PAGE_REFERENCE_COUNT);
    assertEquals((byte) 0xFD, plain[REVISION_ROOT_BITMAP_LENGTH + 2], "slots 0 and 2 to 7 are present");
    assertEquals((byte) 0x9F, plain[REVISION_ROOT_BITMAP_LENGTH + 3], "slots 8 to 12 and 15 are present");
    assertDoesNotThrow(() -> decode(plain));

    // Slot 13 is bit 5 of the second bitmap byte, slot 14 bit 6.
    for (final int high : new int[] {0x3F, 0x20, 0xBF}) {
      assertUnassignedSlotRefused(revisionRootWithBitmap(plain, 0xFD, high),
          "reference slot 13 of a revision root page is reserved for the erasure log");
    }
    for (final int high : new int[] {0x5F, 0x40, 0xDF}) {
      assertUnassignedSlotRefused(revisionRootWithBitmap(plain, 0xFD, high),
          "reference slot 14 of a revision root page is taken by the shape table of a row form");
    }
  }

  private static void assertUnassignedSlotRefused(final byte[] image, final String reservation) {
    final String what = "bitmap high byte 0x" + Integer.toHexString(image[REVISION_ROOT_BITMAP_LENGTH + 3] & 0xFF);
    assertReserved(refusalOf(IllegalStateException.class, () -> decode(image), what), reservation, what);
    final ByteArrayBytesIn source = new ByteArrayBytesIn(image);
    source.readByte();
    assertThrows(IllegalStateException.class,
        () -> PageKind.REVISIONROOTPAGE.deserializePage(CONFIG, source, SerializationType.DATA));
    assertEquals(REVISION_ROOT_BITMAP_LENGTH + 4, source.position(), "no reference is read: " + what);
  }

  @Test
  @DisplayName("a revision root that names a slot above the value page is refused as unknown")
  void anUnknownRevisionRootSlotIsRefused() throws IOException {
    final byte[] plain = revisionRootImage();
    final int references = REVISION_ROOT_BITMAP_LENGTH + 4;
    for (int bit = 0; bit < Byte.SIZE; bit++) {
      final byte[] unknown = concat(Arrays.copyOf(plain, references), new byte[] {(byte) (1 << bit)},
          Arrays.copyOfRange(plain, references, plain.length));
      unknown[REVISION_ROOT_BITMAP_LENGTH] = 3;
      final String what = "slot " + (16 + bit);
      assertEquals("Unknown reference slot " + (16 + bit) + " (known slot count 16)",
          refusalOf(IllegalStateException.class, () -> decode(unknown), what), what);
    }
  }

  @Test
  @DisplayName("a revision root that names reference slot 1 is refused as permanently unassigned")
  void theRetiredRevisionRootSlotIsRefused() throws IOException {
    final byte[] plain = revisionRootImage();
    // Slot 1 is bit 1 of the first bitmap byte.
    for (final int low : new int[] {0xFF, 0x02, 0x03}) {
      final byte[] retired = revisionRootWithBitmap(plain, low, 0x9F);
      final String what = "bitmap low byte 0x" + Integer.toHexString(low);
      assertRetired(refusalOf(IllegalStateException.class, () -> decode(retired), what),
          "reference slot 1 of a revision root page", what);
      final ByteArrayBytesIn source = new ByteArrayBytesIn(retired);
      source.readByte();
      assertThrows(IllegalStateException.class,
          () -> PageKind.REVISIONROOTPAGE.deserializePage(CONFIG, source, SerializationType.DATA));
      assertEquals(REVISION_ROOT_BITMAP_LENGTH + 4, source.position(), "no reference is read: " + what);
    }
  }

  @Test
  @DisplayName("index type 2 is refused as permanently unassigned")
  void theRetiredIndexTypeIsRefused() {
    assertRetired(refusalOf(IllegalStateException.class, () -> IndexType.getType((byte) 2), "index type 2"),
        "index type ID 2", "index type 2");
  }

  // ---------------------------------------------------------------------------------------------
  // Page-extension tags 0x84 and 0x04 (FMT-225)
  // ---------------------------------------------------------------------------------------------

  private static final String REDACTION = "page extension 0x84 is reserved for the redaction record of a page";

  @Test
  @DisplayName("extension tag 0x84 is refused at each reader of an extension block, whatever its payload")
  void theRedactionTagIsRefusedByEveryReader() throws IOException {
    final byte[] indirect = indirectPageImage();
    final byte[] revisionRoot = revisionRootImage();
    final byte[] uber = HexFormat.of().parseHex(PLAIN_UBER_IMAGE);
    assertEquals(2, ((UberPage) decode(uber)).getRevisionCount());
    for (final int payloadLength : PAYLOAD_LENGTHS) {
      final String what = "payload " + payloadLength;
      final byte[] general = withBlock(indirect, entry(0x84, payloadLength));
      assertReserved(refusalOf(IllegalStateException.class, () -> decode(general), what), REDACTION, what);
      // An optional entry in front of it does not hide it.
      final byte[] behindOptional = withBlock(indirect, concat(entry(0x05, 2), entry(0x84, payloadLength)));
      assertReserved(refusalOf(IllegalStateException.class, () -> decode(behindOptional), what), REDACTION, what);

      final byte[] root = withBlock(revisionRoot, entry(0x84, payloadLength));
      assertReserved(refusalOf(IllegalStateException.class, () -> decode(root), what), REDACTION, what);

      final byte[] entryPoint = withBlock(uber, entry(0x84, payloadLength));
      assertReserved(refusalOf(UnsupportedStoreFeatureException.class, () -> decode(entryPoint), what), REDACTION,
          what);
    }
    // The next required tag is unknown at each reader, and names no reservation.
    assertPlainUnknown(
        refusalOf(IllegalStateException.class, () -> decode(withBlock(indirect, entry(0x85, 1))), "tag 0x85"),
        "tag 0x85");
    assertPlainUnknown(
        refusalOf(IllegalStateException.class, () -> decode(withBlock(revisionRoot, entry(0x85, 1))), "tag 0x85"),
        "tag 0x85");
    assertPlainUnknown(
        refusalOf(UnsupportedStoreFeatureException.class, () -> decode(withBlock(uber, entry(0x85, 1))), "tag 0x85"),
        "tag 0x85");
  }

  @Test
  @DisplayName("extension tag 0x04 is skipped by each reader and discarded on rewrite")
  void theDigestTagIsSkippedAndDiscarded() throws IOException {
    final byte[] indirect = indirectPageImage();
    final byte[] revisionRoot = revisionRootImage();
    final byte[] uber = HexFormat.of().parseHex(PLAIN_UBER_IMAGE);
    for (final int payloadLength : new int[] {1, 8, 32}) {
      final String what = "payload " + payloadLength;
      assertArrayEquals(indirect, encode(decode(withBlock(indirect, entry(0x04, payloadLength)))), what);
      assertArrayEquals(revisionRoot, encode(decode(withBlock(revisionRoot, entry(0x04, payloadLength)))), what);
      final UberPage entryPoint = (UberPage) decode(withBlock(uber, entry(0x04, payloadLength)));
      assertEquals(2, entryPoint.getRevisionCount(), what);
      assertEquals(StoreFeatures.NONE, entryPoint.getFeatures(), what);
    }
  }

  private static byte[] written(final PageExtensions extensions) {
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    PageKind.writeVersionAndFlags(sink, (byte) 0, extensions);
    return sink.toByteArray();
  }

  @Test
  @DisplayName("the extension-block writer refuses tags 0x84 and 0x04 and keeps its state")
  void writerRefusesTheReservedTags() {
    final byte[] expected =
        written(PageExtensions.builder().add(1, new byte[] {7}).add(0x85, new byte[] {8, 9}).build());
    final int[] tags = {0x04, 0x84};
    final String[] purposes = {"reserved for the digest of a page", "reserved for the redaction record of a page"};
    for (int index = 0; index < tags.length; index++) {
      final int tag = tags[index];
      final PageExtensions.Builder builder = PageExtensions.builder().add(1, new byte[] {7});
      final IllegalArgumentException refusal =
          assertThrows(IllegalArgumentException.class, () -> builder.add(tag, new byte[] {1}));
      assertTrue(refusal.getMessage().contains(purposes[index]), refusal.getMessage());
      assertTrue(refusal.getMessage().contains("must not be written"), refusal.getMessage());
      assertArrayEquals(expected, written(builder.add(0x85, new byte[] {8, 9}).build()),
          "the refused tag left no trace: tag 0x" + Integer.toHexString(tag));

      final PageExtensions.Builder fresh = PageExtensions.builder();
      assertThrows(IllegalArgumentException.class, () -> fresh.add(tag, new byte[0]));
      assertSame(PageExtensions.EMPTY, fresh.build());
    }
    // The optional neighbours of 0x04 are still writable.
    assertDoesNotThrow(() -> PageExtensions.builder().add(0x03, new byte[0]).add(0x05, new byte[0]).build());
  }
}
