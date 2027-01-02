/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.node.Bytes;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.SerializationType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import java.io.IOException;
import java.util.Arrays;
import java.util.Random;
import java.util.TreeSet;
import net.jqwik.api.lifecycle.AddLifecycleHook;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A node names its key bytes by their distance from the first one, so where in the key they lie
 * does not matter (FMT-305). The model tests the bits of a key one by one.
 */
@Verifies("FMT-305")
@AddLifecycleHook(ExhaustiveStructuralChecks.class)
class HOTExtractionDistancePropertyTest {

  private static final int KEY_BYTES = 4096;
  private static final ResourceConfiguration CONFIG = ResourceConfiguration.newBuilder("extraction-distance").build();

  /**
   * Bytes in front of the leading bit: kind, version, flags, page key, revision, height, two ids,
   * count.
   */
  private static final int HEADER_BYTES = 3 + 1 + 4 + 3 + 4;

  @Property(tries = 400)
  void aNodeRoutesOnTheSameBitsWhereverTheyLie(@ForAll @IntRange(max = KEY_BYTES - 256) final int firstByte,
      @ForAll @IntRange(min = 8, max = 255) final int span, @ForAll final long seed) throws IOException {
    final Random random = new Random(seed);
    assertRoutesOn(bits(random, firstByte, span), firstByte, span, random);
  }

  /** The leading bit may be bit 0, the first of the key. */
  @Example
  void aNodeRoutesOnTheFirstBitOfTheKey() throws IOException {
    assertRoutesOn(new int[] {0, 9, 700}, 0, 87, new Random(1));
  }

  private static void assertRoutesOn(final int[] bits, final int firstByte, final int span, final Random random)
      throws IOException {
    try (final HOTIndirectPage node = node(bits)) {
      assertEquals(HOTIndirectPage.LayoutType.MULTI_MASK, node.getLayoutType(), "one node names the whole span");
      final byte[] image = image(node);
      try (final HOTIndirectPage cold = read(image)) {
        for (final HOTIndirectPage page : new HOTIndirectPage[] {node, cold}) {
          assertArrayEquals(bits, page.getDiscriminativeBits());
          for (int bit = firstByte * 8 - 9; bit < (firstByte + span) * 8 + 17; bit++) {
            assertEquals(Arrays.binarySearch(bits, bit) >= 0, page.isDiscriminativeBit(bit), "bit " + bit);
          }
          for (int round = 0; round < 16; round++) {
            final byte[] key = new byte[random.nextInt(4) == 0
                ? firstByte + random.nextInt(span + 1)
                : KEY_BYTES];
            random.nextBytes(key);
            assertEquals(expectedChild(bits, key), page.findChildIndex(key), "key of " + key.length + " bytes");
          }
        }
        assertArrayEquals(image, image(cold), "the page has one form");
      }
    }
  }

  @Example
  void aPageWithAnotherFormOfTheDistancesIsRefused() throws IOException {
    final int[] bits = {8003, 8100, 9000};
    final byte[] image;
    try (final HOTIndirectPage node = node(bits)) {
      assertArrayEquals(new byte[] {0, 12, 125}, node.getExtractionPositions(), "distances from byte 1000");
      image = image(node);
    }
    final int positions = HEADER_BYTES + 4;
    assertArrayEquals(new byte[] {0, 12, 125}, Arrays.copyOfRange(image, positions, positions + 3), "fixture offset");
    refused(image, positions, 1, "the first distance is not zero");
    refused(image, positions + 1, 0, "a distance is repeated");
    refused(image, positions + 1, 126, "the distances decrease");
    refused(image, HEADER_BYTES, image[HEADER_BYTES] ^ 1, "the leading bit is not the first mask bit");
    refused(image, HEADER_BYTES + 1, 0x80, "the leading bit is negative");
  }

  private static void refused(final byte[] image, final int offset, final int value, final String what) {
    final byte[] damaged = image.clone();
    damaged[offset] = (byte) value;
    final IllegalStateException refusal = assertThrows(IllegalStateException.class, () -> read(damaged), what);
    assertTrue(refusal.getMessage().contains("Corrupt HOT indirect extraction"), refusal.getMessage());
  }

  /** Two to twelve bits, with one in the first and one in the last byte of the span. */
  private static int[] bits(final Random random, final int firstByte, final int span) {
    final TreeSet<Integer> bits = new TreeSet<>();
    bits.add(firstByte * 8 + random.nextInt(8));
    bits.add((firstByte + span) * 8 + random.nextInt(8));
    final int more = random.nextInt(11);
    for (int i = 0; i < more; i++) {
      bits.add((firstByte + random.nextInt(span + 1)) * 8 + random.nextInt(8));
    }
    return bits.stream().mapToInt(Integer::intValue).toArray();
  }

  /** A node with child 0 for no bit and one child per single bit, last bit first. */
  private static HOTIndirectPage node(final int[] bits) {
    final int[] partials = new int[bits.length + 1];
    final PageReference[] children = new PageReference[partials.length];
    for (int child = 0; child < partials.length; child++) {
      partials[child] = child == 0
          ? 0
          : 1 << (child - 1);
      children[child] = new PageReference().setKey(8L * (child + 1));
    }
    final HOTIndirectPage node =
        HOTBulkBuilder.assembleIndirect(bits, partials, children, 1, 1, IndexType.NAME, () -> 1L);
    assertNotNull(node);
    return node;
  }

  /** The child of the most significant bit the key has set, as subset matching selects it. */
  private static int expectedChild(final int[] bits, final byte[] key) {
    for (int i = 0; i < bits.length; i++) {
      final int position = bits[i] >>> 3;
      if (position < key.length && (key[position] & (0x80 >>> (bits[i] & 7))) != 0) {
        return bits.length - i;
      }
    }
    return 0;
  }

  private static byte[] image(final HOTIndirectPage node) throws IOException {
    try (final MemorySegmentBytesOut sink = new MemorySegmentBytesOut(1024)) {
      new PagePersister().serializePage(CONFIG, sink, node, SerializationType.DATA);
      return sink.toByteArray();
    }
  }

  private static HOTIndirectPage read(final byte[] image) throws IOException {
    return (HOTIndirectPage) new PagePersister().deserializePage(CONFIG, Bytes.wrapForRead(image),
        SerializationType.DATA);
  }
}
