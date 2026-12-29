package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.shorts.ShortArrayList;
import it.unimi.dsi.fastutil.shorts.ShortList;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;

import static io.sirix.page.ReferenceBlockImages.block;
import static io.sirix.page.ReferenceBlockImages.fragment;
import static io.sirix.page.ReferenceBlockImages.reference;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The stored form of child references: hand-written images of each body and each field, and the
 * writer against a second encoder for generated pages.
 */
@Verifies("FMT-228")
final class CompactReferenceBlockTest {

  private static final ResourceConfiguration CONFIGURATION =
      ResourceConfiguration.newBuilder("compact-reference-block").build();

  private static final HexFormat HEX = HexFormat.of();

  @Test
  void aBitmapBodyStoresItsReferencesAsOneBlock() {
    final BitSet slots = new BitSet();
    slots.set(0);
    slots.set(2);
    final List<PageReference> references = List.of(reference(4096, 0x0102030405060708L), reference(4000));

    // Presence: two bytes of length, one byte with slots 0 and 2. Block: base 4096 / 8 = 512,
    // hash form 1, then a child at distance 0 with a hash and a child at distance 96.
    assertImage("0100 05" + "8004 01" + "02 0102030405060708" + "60", bitmapBody(references, slots));
    assertSameReferences(references, readBitmapBody(Constants.INP_REFERENCE_COUNT, bitmapBody(references, slots)));
  }

  @Test
  void aFourSlotBodyStoresItsReferencesBetweenTheCountAndTheOffsets() {
    final List<PageReference> references = List.of(reference(800), reference(160, -1L));
    final ShortList offsets = new ShortArrayList(new short[] {3, 700});

    // Count 2; base 100, hash form 1, distance 0 without a hash, distance 640 with a hash (0x280 | 2,
    // as a varint 82 05); the two offsets as before.
    assertImage("02" + "64 01" + "00" + "8205 FFFFFFFFFFFFFFFF" + "0300 BC02", fourSlotBody(references, offsets));
    final DeserializedReferencesPage4Tuple read =
        SerializationType.DATA.deserializeReferencesPage4(Bytes.wrapForRead(fourSlotBody(references, offsets)));
    assertSameReferences(references, read.references());
    assertEquals(offsets, read.offsets());
  }

  @Test
  void aFullBodyStoresOnlyItsPresentSlots() {
    final PageReference[] slots = new PageReference[Constants.INP_REFERENCE_COUNT];
    slots[1] = reference(24);
    slots[9] = reference(8);

    // Presence: two bytes, slot 1 and slot 9. Block: base 3, hash form 0, distances 0 and 16.
    final byte[] image = fullBody(slots);
    assertImage("0200 0202" + "03 00" + "00" + "10", image);
    final PageReference[] read = SerializationType.DATA.deserializeFullReferencesPage(Bytes.wrapForRead(image));
    for (int slot = 0; slot < slots.length; slot++) {
      if (slots[slot] == null) {
        assertNull(read[slot], "slot " + slot);
      } else {
        assertSameReference(slots[slot], read[slot], "slot " + slot);
      }
    }
  }

  @Test
  void aBodyWithoutChildrenHasNoBlock() {
    assertImage("0000", bitmapBody(List.of(), new BitSet()));
    assertImage("00", fourSlotBody(List.of(), new ShortArrayList()));
    assertImage("0000", fullBody(new PageReference[Constants.INP_REFERENCE_COUNT]));
  }

  /** Entries of two resources in turn, whose owners are shared between neighbours only. */
  @Test
  void anOlderFragmentNamesItsDatabaseAndItsResource() {
    final PageReference newest = reference(4096, 7L);
    final long[][] owners = {{5, 6}, {5, 7}, {8, 7}, {8, 7}, {0, 0}, {0, 7}, {5, 0}, {5, 6}};
    final List<PageFragmentKeyImpl> entries = new ArrayList<>();
    for (final long[] owner : owners) {
      entries.add(new PageFragmentKeyImpl(3, 160, owner[0], owner[1]));
      entries.add(PageFragmentKeyImpl.ofNewest(4, newest, owner[0], owner[1]));
    }
    for (int i = 0; i < entries.size(); i++) {
      assertEquals(owners[i / 2][0], entries.get(i).databaseId(), "entry " + i);
      assertEquals(owners[i / 2][1], entries.get(i).resourceId(), "entry " + i);
      assertEquals(i % 2 == 1, entries.get(i).hasHash());
    }
  }

  @Test
  void aChildWithoutAKeyTakesOneByte() {
    final List<PageReference> references = List.of(new PageReference(), reference(16));
    assertEquals(Constants.NULL_ID_LONG, references.getFirst().getKey());

    // Base 2, hash form 0, the special key 0 (X bit only), distance 0.
    assertImage("0100 03" + "02 00" + "04" + "00", bitmapBody(references, slots(0, 1)));
    assertSameReferences(references,
        readBitmapBody(Constants.INP_REFERENCE_COUNT, bitmapBody(references, slots(0, 1))));
  }

  @Test
  void aKeyThatIsNoFrameOffsetIsStoredRaw() {
    final List<PageReference> references = List.of(reference(13), reference(-8), reference(Long.MIN_VALUE));

    // No regular head key, so base 0; each child is the special key 1 followed by eight bytes.
    assertImage("0100 07" + "00 00" + "0C 0D00000000000000" + "0C F8FFFFFFFFFFFFFF" + "0C 0000000000000080",
        bitmapBody(references, slots(0, 1, 2)));
    assertSameReferences(references,
        readBitmapBody(Constants.INP_REFERENCE_COUNT, bitmapBody(references, slots(0, 1, 2))));
  }

  @Test
  void olderFragmentsAreStoredAsDistancesToTheEntryBefore() {
    final PageReference child = reference(800);
    fragment(child, 7, 640);
    fragment(child, 7, 400);
    fragment(child, 5, 160);

    // Base 100, hash form 0; F bit; three fragments, not raw; revision 7 and (800 - 640) / 8 = 20;
    // revision step 0 and 30; revision step 2 and 30. Signed values are doubled.
    assertImage("0100 01" + "64 00" + "01" + "06" + "07 28" + "00 3C" + "04 3C", bitmapBody(List.of(child), slots(0)));
    assertSameReferences(List.of(child),
        readBitmapBody(Constants.INP_REFERENCE_COUNT, bitmapBody(List.of(child), slots(0))));
  }

  @Test
  void aFragmentMayLieAboveItsHeadOrCarryALaterRevision() {
    final PageReference child = reference(80, 0L);
    fragment(child, 3, 160, 0x0102030405060708L);
    fragment(child, 9, 160, -2L);

    // The order is the writer's duty, so the reader takes negative steps: (80 - 160) / 8 = -10 is
    // written as 19, the revision step 3 - 9 = -6 as 11, an unchanged key as 0. The child has a hash,
    // so each fragment has one behind its key.
    assertImage(
        "0100 01" + "0A 01" + "03 0000000000000000" + "04" + "03 13 0102030405060708" + "0B 00 FFFFFFFFFFFFFFFE",
        bitmapBody(List.of(child), slots(0)));
    assertSameReferences(List.of(child),
        readBitmapBody(Constants.INP_REFERENCE_COUNT, bitmapBody(List.of(child), slots(0))));
  }

  @Test
  void aFragmentListWithAKeyThatIsNoFrameOffsetIsStoredRaw() {
    final PageReference withoutKey = new PageReference();
    fragment(withoutKey, 1, 8);
    final PageReference oddFragment = reference(64);
    fragment(oddFragment, -1, 9);
    fragment(oddFragment, Integer.MIN_VALUE, 0);
    final List<PageReference> references = List.of(withoutKey, oddFragment);

    // Base 8. First child: no key, F; one fragment, raw; revision 1; key 8. Second child: distance 0,
    // F; two fragments, raw; revision -1 as unsigned 32 bit; key 9; step -1 - MIN = 2^31 - 1; key 0.
    assertImage("0100 03" + "08 00" + "05" + "03" + "01 0800000000000000" + "01" + "05" + "FFFFFFFF0F 0900000000000000"
        + "FEFFFFFF0F 0000000000000000", bitmapBody(references, slots(0, 1)));
    assertSameReferences(references,
        readBitmapBody(Constants.INP_REFERENCE_COUNT, bitmapBody(references, slots(0, 1))));
  }

  @Test
  void aHashOfOnlyTheHeadOrOnlyAFragmentIsNotWritten() {
    final PageReference bareFragment = fragment(reference(800, 5L), 3, 160);
    final PageReference bareHead = fragment(reference(800), 3, 160, 5L);
    for (final PageReference child : List.of(bareFragment, bareHead)) {
      final IllegalStateException refusal =
          assertThrows(IllegalStateException.class, () -> bitmapBody(List.of(child), slots(0)));
      assertTrue(refusal.getMessage().contains("160"), refusal.getMessage());
    }
  }

  @Test
  void aReferenceMayListUpTo255Fragments() {
    final PageReference child = reference(8L * 1_000);
    for (int index = 1; index <= 255; index++) {
      fragment(child, 300 - index, 8L * (1_000 - index));
    }
    final byte[] image = bitmapBody(List.of(child), slots(0));
    // Presence 3 bytes, base 2, hash form 1, key 1, count 2, first revision 2 and gap 1, then 254
    // times a revision step and a gap of one byte each.
    assertEquals(3 + 2 + 1 + 1 + 2 + 2 + 1 + 254 * 2, image.length);
    assertSameReferences(List.of(child), readBitmapBody(Constants.INP_REFERENCE_COUNT, image));

    fragment(child, 1, 0);
    final IllegalStateException refusal =
        assertThrows(IllegalStateException.class, () -> bitmapBody(List.of(child), slots(0)));
    assertTrue(refusal.getMessage().contains("256"), refusal.getMessage());
  }

  @Test
  void aHotIndirectPageStoresItsChildrenAsOneBlockWithTheirHashes() throws IOException {
    final PageReference left = reference(4_096, 77L);
    fragment(left, 4, 2_048, 78L);
    final PageReference right = reference(1_024);
    final byte[] image = pageImage(HOTIndirectPage.createBiNode(11L, 5, 3, left, right));

    // The block: base 512, hash form 1; distance 0 with a hash (77) and one fragment (revision 4, 256
    // frames back, hash 78); distance 3072 (0xC00, as a varint 80 18) without a hash.
    final byte[] expected = hex("8004 01" + "03 000000000000004D" + "02 04 8004 000000000000004E" + "8018");
    assertArrayEquals(expected, block(Arrays.asList(left, right)));
    assertArrayEquals(expected, Arrays.copyOfRange(image, image.length - expected.length, image.length),
        "a HOT indirect page ends with its reference block: " + HEX.formatHex(image));

    // Nothing in front of the block depends on the references.
    final byte[] other = pageImage(HOTIndirectPage.createBiNode(11L, 5, 3, reference(8), reference(16)));
    final byte[] otherBlock = block(Arrays.asList(reference(8), reference(16)));
    assertArrayEquals(Arrays.copyOfRange(image, 0, image.length - expected.length),
        Arrays.copyOfRange(other, 0, other.length - otherBlock.length));

    final HOTIndirectPage read = (HOTIndirectPage) new PagePersister().deserializePage(CONFIGURATION,
        Bytes.wrapForRead(image), SerializationType.DATA);
    assertSameReference(left, read.getChildReference(0), "left child");
    assertSameReference(right, read.getChildReference(1), "right child");
  }

  /** I1: the writer emits what the wire table says, and reading it returns the references. */
  @Test
  void everyBodyWritesWhatTheTableSaysAndReadsItBack() {
    final Random random = new Random(0x1395);
    for (int round = 0; round < 3_000; round++) {
      final int count = round % 7 == 0
          ? random.nextInt(4)
          : random.nextInt(40);
      final long near = 8L * random.nextInt(1, 1 << (3 + random.nextInt(27)));
      final List<PageReference> references = new ArrayList<>(count);
      for (int index = 0; index < count; index++) {
        references.add(randomReference(random, near, round % 5 == 0));
      }

      final BitSet slots = new BitSet();
      final PageReference[] full = new PageReference[Constants.INP_REFERENCE_COUNT];
      int slot = -1;
      for (final PageReference reference : references) {
        slot += 1 + random.nextInt(20);
        slots.set(slot);
        full[slot] = reference;
      }
      final String label = "round " + round;

      final byte[] bitmap = bitmapBody(references, slots);
      assertArrayEquals(concat(bitSet(slots), block(asNullable(references))), bitmap, label);
      assertSameReferences(references, readBitmapBody(Constants.INP_REFERENCE_COUNT, bitmap));

      final byte[] fullImage = fullBody(full);
      assertArrayEquals(bitmap, fullImage, label + ": the full body and the bitmap body store the same bytes");
      final PageReference[] readFull =
          SerializationType.DATA.deserializeFullReferencesPage(Bytes.wrapForRead(fullImage));
      for (int index = 0; index < full.length; index++) {
        if (full[index] == null) {
          assertNull(readFull[index], label);
        } else {
          assertSameReference(full[index], readFull[index], label);
        }
      }

      if (count <= 4) {
        final ShortList offsets = new ShortArrayList();
        for (int index = 0; index < count; index++) {
          offsets.add((short) (index * 3));
        }
        final byte[] fourSlot = fourSlotBody(references, offsets);
        final byte[] expected = concat(new byte[] {(byte) count}, block(asNullable(references)));
        assertArrayEquals(expected, Arrays.copyOfRange(fourSlot, 0, expected.length), label);
        assertEquals(expected.length + 2 * count, fourSlot.length, label);
        final DeserializedReferencesPage4Tuple read =
            SerializationType.DATA.deserializeReferencesPage4(Bytes.wrapForRead(fourSlot));
        assertSameReferences(references, read.references());
        assertEquals(offsets, read.offsets(), label);
      }
    }
  }

  @Test
  void aHotIndirectPageWritesAMissingChildAsAReferenceWithoutAKey() throws IOException {
    final PageReference left = reference(800);
    final HOTIndirectPage page = HOTIndirectPage.createBiNode(11L, 5, 3, left, reference(160));
    page.setChildReference(1, null);
    final byte[] image = pageImage(page);

    final byte[] expected = hex("64 00" + "00" + "04");
    assertArrayEquals(expected, block(Arrays.asList(left, null)));
    assertArrayEquals(expected, Arrays.copyOfRange(image, image.length - expected.length, image.length),
        HEX.formatHex(image));

    final HOTIndirectPage read = (HOTIndirectPage) new PagePersister().deserializePage(CONFIGURATION,
        Bytes.wrapForRead(image), SerializationType.DATA);
    assertEquals(800, read.getChildReference(0).getKey());
    assertEquals(Constants.NULL_ID_LONG, read.getChildReference(1).getKey());
    assertTrue(read.getChildReference(1).getPageFragments().isEmpty());
  }

  /** I1 for a HOT indirect page. */
  @Test
  void everyHotIndirectPageWritesWhatTheTableSaysAndReadsItBack() throws IOException {
    final Random random = new Random(0x13950);
    for (int round = 0; round < 1_000; round++) {
      final long near = 8L * random.nextInt(1, 1 << (3 + random.nextInt(27)));
      final PageReference left = randomReference(random, near, round % 5 == 0);
      final PageReference right = randomReference(random, near, round % 5 == 0);
      final byte[] image = pageImage(HOTIndirectPage.createBiNode(round, 5, 3, left, right));
      final byte[] expected = block(Arrays.asList(left, right));
      assertArrayEquals(expected, Arrays.copyOfRange(image, image.length - expected.length, image.length),
          "round " + round);

      final HOTIndirectPage read = (HOTIndirectPage) new PagePersister().deserializePage(CONFIGURATION,
          Bytes.wrapForRead(image), SerializationType.DATA);
      for (int child = 0; child < 2; child++) {
        final PageReference written = child == 0
            ? left
            : right;
        assertSameReference(written, read.getChildReference(child), "round " + round);
      }
    }
  }

  private static PageReference randomReference(final Random random, final long near, final boolean odd) {
    final PageReference reference = new PageReference();
    reference.setKey(randomKey(random, near, odd));
    if (random.nextInt(3) != 0) {
      reference.setHash(random.nextInt(8) == 0
          ? 0L
          : random.nextLong());
    }
    final int fragments = switch (random.nextInt(8)) {
      case 0, 1, 2 -> 0;
      case 3 -> 1;
      case 4 -> 2;
      case 5 -> 7;
      case 6 -> 31;
      default -> random.nextInt(400) == 0
          ? 255
          : 3;
    };
    int revision = random.nextInt(8) == 0
        ? random.nextInt()
        : random.nextInt(1, 100_000);
    long key = reference.getKey();
    for (int index = 0; index < fragments; index++) {
      revision = odd
          ? random.nextInt()
          : revision - random.nextInt(3);
      key = odd && random.nextInt(4) == 0
          ? randomKey(random, near, true)
          : Math.max(0, (ReferenceBlockImages.isRegular(key)
              ? key
              : near) - 8L * random.nextInt(1, 5_000));
      if (reference.hasHash()) {
        fragment(reference, revision, key, random.nextLong());
      } else {
        fragment(reference, revision, key);
      }
    }
    return reference;
  }

  private static long randomKey(final Random random, final long near, final boolean odd) {
    if (!odd) {
      return Math.max(0, near - 8L * random.nextInt(1 << random.nextInt(1, 24)));
    }
    return switch (random.nextInt(8)) {
      case 0 -> Constants.NULL_ID_LONG;
      case 1 -> random.nextLong();
      case 2 -> near + random.nextInt(1, 8);
      case 3 -> -8L * random.nextInt(1, 100);
      case 4 -> Long.MAX_VALUE - random.nextInt(16);
      case 5 -> 0;
      default -> Math.max(0, near - 8L * random.nextInt(1 << 20));
    };
  }

  private static void assertImage(final String expectedHex, final byte[] actual) {
    assertEquals(HEX.formatHex(hex(expectedHex)), HEX.formatHex(actual));
  }

  private static byte[] hex(final String spaced) {
    return HEX.parseHex(spaced.replace(" ", ""));
  }

  private static void assertSameReferences(final List<PageReference> expected, final List<PageReference> actual) {
    assertEquals(expected.size(), actual.size());
    for (int index = 0; index < expected.size(); index++) {
      assertSameReference(expected.get(index), actual.get(index), "child " + index);
    }
  }

  private static void assertSameReference(final PageReference expected, final PageReference actual,
      final String label) {
    assertEquals(expected.getKey(), actual.getKey(), label);
    assertEquals(expected.hasHash(), actual.hasHash(), label);
    assertEquals(expected.getHashAsLong(), actual.getHashAsLong(), label);
    final List<PageFragmentKey> fragments = expected.getPageFragments();
    assertEquals(fragments.size(), actual.getPageFragments().size(), label);
    for (int index = 0; index < fragments.size(); index++) {
      assertEquals(fragments.get(index).revision(), actual.getPageFragments().get(index).revision(), label);
      assertEquals(fragments.get(index).key(), actual.getPageFragments().get(index).key(), label);
      assertEquals(fragments.get(index).hasHash(), actual.getPageFragments().get(index).hasHash(), label);
      assertEquals(fragments.get(index).hash(), actual.getPageFragments().get(index).hash(), label);
    }
  }

  private static List<@Nullable PageReference> asNullable(final List<PageReference> references) {
    return new ArrayList<>(references);
  }

  private static BitSet slots(final int... slots) {
    final BitSet bits = new BitSet();
    for (final int slot : slots) {
      bits.set(slot);
    }
    return bits;
  }

  private static byte[] bitSet(final BitSet slots) {
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    SerializationType.serializeBitSet(sink, slots);
    return sink.toByteArray();
  }

  private static byte[] bitmapBody(final List<PageReference> references, final BitSet slots) {
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    SerializationType.DATA.serializeBitmapReferencesPage(sink, references, slots);
    return sink.toByteArray();
  }

  private static List<PageReference> readBitmapBody(final int slotCount, final byte[] image) {
    return SerializationType.DATA.deserializeBitmapReferencesPage(slotCount, Bytes.wrapForRead(image)).getReferences();
  }

  private static byte[] fourSlotBody(final List<PageReference> references, final ShortList offsets) {
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    SerializationType.DATA.serializeReferencesPage4(sink, references, offsets);
    return sink.toByteArray();
  }

  private static byte[] fullBody(final PageReference[] slots) {
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    SerializationType.DATA.serializeFullReferencesPage(sink, slots);
    return sink.toByteArray();
  }

  private static byte[] pageImage(final HOTIndirectPage page) throws IOException {
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    new PagePersister().serializePage(CONFIGURATION, sink, page, SerializationType.DATA);
    return sink.toByteArray();
  }

  private static byte[] concat(final byte[] first, final byte[] second) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.writeBytes(first);
    out.writeBytes(second);
    return out.toByteArray();
  }
}
