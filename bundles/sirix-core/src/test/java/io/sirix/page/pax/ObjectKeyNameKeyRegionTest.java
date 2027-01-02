/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.pax;

import io.sirix.exception.SirixIOException;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.Random;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link ObjectKeyNameKeyRegion}'s bitmap expansion: the round-trip, and the corrupt
 * shape where the bitmap disagrees with the declared count — which must be a {@code -1} refusal,
 * never an out-of-bounds throw, because callers size their output to the declared count.
 */
@DisplayName("ObjectKeyNameKeyRegion")
final class ObjectKeyNameKeyRegionTest {

  /** Set to "buildtime"/"runtime" by GraalVM, never set on HotSpot. */
  private static final String NATIVE_IMAGE_PROPERTY = "org.graalvm.nativeimage.imagecode";

  /** The A/B flag that forces the scalar tails on the JVM. */
  private static final String SCALAR_ONLY_PROPERTY = "sirix.pax.scalarOnly";

  /** Slots spread across several bitmap words, in bitmap order. */
  private static final int[] SLOTS = {3, 64, 130, 700, 1023};

  private static final int[] NAME_KEYS = {7, 7, 9, 7, 11};

  @Test
  @DisplayName("decodeSlotsInto: round-trip in bitmap order")
  void decodeSlotsRoundTrip() {
    final byte[] wire = ObjectKeyNameKeyRegion.encode(NAME_KEYS, SLOTS, SLOTS.length);
    assertNotNull(wire);
    final MemorySegment seg = PaxTestSegments.of(wire);
    final int[] out = new int[SLOTS.length];
    assertEquals(SLOTS.length, ObjectKeyNameKeyRegion.decodeSlotsInto(seg, out));
    assertArrayEquals(SLOTS, out);
  }

  /** Any number of fields of any number of names, also of more than fit into one vector and of a name on every slot. */
  @Property(tries = 3_000)
  void theSlotsOfANameAreThoseThatHaveIt(@ForAll final long seed) {
    final Random random = new Random(seed);
    final int names = 1 + random.nextInt(random.nextBoolean()
        ? 4
        : 60);
    final int sparse = 1 + random.nextInt(5);
    final int[] slots = IntStream.range(0, 1_024).filter(_ -> random.nextInt(sparse) == 0).toArray();
    final int[] nameKeys = Arrays.stream(slots).map(_ -> random.nextInt(names) * 7 - 9).toArray();
    final byte[] wire = ObjectKeyNameKeyRegion.encode(nameKeys, slots, slots.length);
    assertNotNull(wire);
    final MemorySegment payload = PaxTestSegments.of(wire);
    final int[] found = new int[slots.length];
    for (int name = 0; name <= names; name++) {
      final int nameKey = name * 7 - 9;
      final int[] expected =
          IntStream.range(0, slots.length).filter(i -> nameKeys[i] == nameKey).map(i -> slots[i]).toArray();
      assertEquals(expected.length, ObjectKeyNameKeyRegion.findMatchingSlots(payload, nameKey, found));
      assertArrayEquals(expected, Arrays.copyOf(found, expected.length));
    }
  }

  @Test
  void aNameWithoutASlotIsRefused() {
    final byte[] wire = ObjectKeyNameKeyRegion.encode(NAME_KEYS, SLOTS, SLOTS.length);
    assertNotNull(wire);
    final int bitmap = 1 + (wire[0] & 0xFF) * 4 + 2;
    wire[bitmap + 1_023 / 8] = 0; // the last of the five, which has the name 11
    final MemorySegment payload = PaxTestSegments.of(wire);
    final int[] found = new int[SLOTS.length];
    assertEquals(3, ObjectKeyNameKeyRegion.findMatchingSlots(payload, 7, found));
    assertThrows(SirixIOException.class, () -> ObjectKeyNameKeyRegion.findMatchingSlots(payload, 11, found));
  }

  @Test
  @DisplayName("decodeSlotsInto: a bitmap popcount above the declared count answers -1, not a throw")
  void bitmapPopcountAboveDeclaredCountDeclines() {
    final byte[] wire = ObjectKeyNameKeyRegion.encode(NAME_KEYS, SLOTS, SLOTS.length);
    assertNotNull(wire);
    // Understate okCount while leaving all five bitmap bits set. Callers size out[] to the
    // declared count, so the extra set bits used to overrun the array before the count check ran.
    final int numUnique = wire[0] & 0xFF;
    final int countOffset = 1 + numUnique * 4;
    final int declaredCount = 3;
    wire[countOffset] = (byte) declaredCount;
    wire[countOffset + 1] = 0;
    final MemorySegment seg = PaxTestSegments.of(wire);
    assertEquals(declaredCount, ObjectKeyNameKeyRegion.count(seg));
    final int[] out = new int[declaredCount];
    assertEquals(-1, ObjectKeyNameKeyRegion.decodeSlotsInto(seg, out));
  }

  @Test
  @DisplayName("decodeSlotsInto: an undersized output array answers -1")
  void undersizedOutputDeclines() {
    final byte[] wire = ObjectKeyNameKeyRegion.encode(NAME_KEYS, SLOTS, SLOTS.length);
    assertNotNull(wire);
    final MemorySegment seg = PaxTestSegments.of(wire);
    final int[] out = new int[SLOTS.length - 1];
    assertEquals(-1, ObjectKeyNameKeyRegion.decodeSlotsInto(seg, out));
  }

  @Test
  @DisplayName("encodeInto is wire-identical across large/small/large scratch reuse")
  void encodeIntoIsWireIdenticalAcrossScratchReuse() {
    final int[] fullSlots = new int[1024];
    final int[] fullNameKeys = new int[1024];
    for (int i = 0; i < fullSlots.length; i++) {
      fullSlots[i] = i;
      fullNameKeys[i] = 10_000 + i % 105;
    }
    final byte[] expectedFull = ObjectKeyNameKeyRegion.encode(fullNameKeys, fullSlots, fullSlots.length);
    final byte[] expectedSmall = ObjectKeyNameKeyRegion.encode(NAME_KEYS, SLOTS, SLOTS.length);
    final byte[] reusable = new byte[ObjectKeyNameKeyRegion.maxEncodedSize(1024)];

    int length = ObjectKeyNameKeyRegion.encodeInto(fullNameKeys, fullSlots, fullSlots.length, reusable);
    assertEquals(expectedFull.length, length);
    assertArrayEquals(expectedFull, Arrays.copyOf(reusable, length));

    Arrays.fill(reusable, (byte) 0x5A);
    length = ObjectKeyNameKeyRegion.encodeInto(NAME_KEYS, SLOTS, SLOTS.length, reusable);
    assertEquals(expectedSmall.length, length);
    assertArrayEquals(expectedSmall, Arrays.copyOf(reusable, length),
        "a smaller page must not retain bitmap or dictionary bytes from the full page");

    Arrays.fill(reusable, (byte) 0xA5);
    length = ObjectKeyNameKeyRegion.encodeInto(fullNameKeys, fullSlots, fullSlots.length, reusable);
    assertArrayEquals(expectedFull, Arrays.copyOf(reusable, length));
  }

  @Test
  @DisplayName("encodeInto retains the exact V1 little-endian wire layout")
  void encodeIntoMatchesFixedWireFixture() {
    final byte[] expected = new byte[141];
    expected[0] = 2; // dictionary size
    expected[1] = 0x04;
    expected[2] = 0x03;
    expected[3] = 0x02;
    expected[4] = 0x01;
    expected[5] = (byte) 0xFE;
    expected[6] = (byte) 0xFF;
    expected[7] = (byte) 0xFF;
    expected[8] = (byte) 0xFF;
    expected[9] = 2; // OBJECT_KEY count, little-endian short
    expected[11] = 1; // slot 0
    expected[19] = 2; // slot 65: bit 1 of bitmap word 1
    expected[140] = 1; // dictionary ids 0, 1
    final byte[] reusable = new byte[expected.length];

    final int length = ObjectKeyNameKeyRegion.encodeInto(new int[] {0x01020304, -2}, new int[] {0, 65}, 2, reusable);

    assertEquals(expected.length, length);
    assertArrayEquals(expected, reusable);
  }

  @Test
  @DisplayName("encodeInto preserves the 255-entry dictionary ceiling and validates storage")
  void encodeIntoRefusalAndValidation() {
    final int[] slots = new int[256];
    final int[] distinctNameKeys = new int[256];
    for (int i = 0; i < slots.length; i++) {
      slots[i] = i;
      distinctNameKeys[i] = i;
    }
    final byte[] reusable = new byte[ObjectKeyNameKeyRegion.maxEncodedSize(1024)];
    assertEquals(ObjectKeyNameKeyRegion.ENCODE_FAILED,
        ObjectKeyNameKeyRegion.encodeInto(distinctNameKeys, slots, slots.length, reusable));
    assertNull(ObjectKeyNameKeyRegion.encode(distinctNameKeys, slots, slots.length));

    final byte[] expected = ObjectKeyNameKeyRegion.encode(NAME_KEYS, SLOTS, SLOTS.length);
    assertThrows(IllegalArgumentException.class,
        () -> ObjectKeyNameKeyRegion.encodeInto(NAME_KEYS, SLOTS, SLOTS.length, new byte[expected.length - 1]));
    assertThrows(IllegalArgumentException.class,
        () -> ObjectKeyNameKeyRegion.encodeInto(new int[] {7}, new int[] {1024}, 1, reusable));

    final byte[] empty = ObjectKeyNameKeyRegion.encode(new int[0], new int[0], 0);
    assertNotNull(empty, "the legacy encoder publishes an empty, zero-bitmap column");
    assertEquals(ObjectKeyNameKeyRegion.maxEncodedSize(0), empty.length);
  }

  /**
   * The SIMD loops must not run inside a GraalVM native image: the compiler miscompiles
   * {@code ByteVector.fromMemorySegment} over a NATIVE segment there (oracle/graal#14255) and the
   * process segfaults. This pins BOTH terms of the decision, because the class shipped a javadoc
   * claiming the image was excluded while reading only {@code sirix.pax.scalarOnly} — a property
   * nothing in the tree sets, so the guard was inert exactly where it mattered.
   *
   * <p>
   * Scope, stated rather than implied: this exercises {@code vectorLoopsEnabled()}, the live
   * decision. {@code VECTOR_OK} itself is a {@code static final} frozen at class initialization so
   * the hot loop guard folds away, and no in-process test can re-evaluate it.
   * </p>
   */
  @Test
  @DisplayName("the vector loops are refused in a native image and by the scalar-only flag")
  void vectorLoopsAreRefusedInANativeImage() {
    final String imageCode = System.getProperty(NATIVE_IMAGE_PROPERTY);
    final String scalarOnly = System.getProperty(SCALAR_ONLY_PROPERTY);
    try {
      System.clearProperty(NATIVE_IMAGE_PROPERTY);
      System.clearProperty(SCALAR_ONLY_PROPERTY);
      assertTrue(ObjectKeyNameKeyRegion.vectorLoopsEnabled(),
          "on a plain JVM with no flags the SIMD loops are the point of this region");

      System.setProperty(NATIVE_IMAGE_PROPERTY, "runtime");
      assertFalse(ObjectKeyNameKeyRegion.vectorLoopsEnabled(),
          "inside the image the loops segfault (oracle/graal#14255), so presence of the property must refuse them");

      System.setProperty(NATIVE_IMAGE_PROPERTY, "buildtime");
      assertFalse(ObjectKeyNameKeyRegion.vectorLoopsEnabled(),
          "the builder sets 'buildtime' while initializing classes; checking presence, not a value, is what keeps"
              + " a build-time-initialized constant correct");

      System.clearProperty(NATIVE_IMAGE_PROPERTY);
      System.setProperty(SCALAR_ONLY_PROPERTY, "true");
      assertFalse(ObjectKeyNameKeyRegion.vectorLoopsEnabled(), "the A/B flag still forces the scalar tails on the JVM");
    } finally {
      restore(NATIVE_IMAGE_PROPERTY, imageCode);
      restore(SCALAR_ONLY_PROPERTY, scalarOnly);
    }
  }

  private static void restore(final String key, final String value) {
    if (value == null) {
      System.clearProperty(key);
    } else {
      System.setProperty(key, value);
    }
  }
}
