package io.sirix.index.aggregate;

import io.sirix.index.aggregate.TemporalAggregateStorage.GroupHead;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The stored bytes of aggregate group heads and the refusal of damaged ones (FMT-602). */
final class TemporalAggregateHeadFormatConformanceTest {
  @Test
  @Verifies("FMT-602")
  void headBytesArePinned() {
    // One part: id 1000 in tier 1, 25 rows, 300 checkpoint weight, no delta.
    final byte[] single = new GroupHead(25, 1, new long[] {1000}, new byte[] {1}, 300, 0).encode();
    assertEquals("01" + "19" + "ac02" + "00" + "e807" + "00" + "01", HexFormat.of().formatHex(single));
    // Ids 1000, 1003, 1010 in tiers 2, 0, 1: ten differences need four bits, so seven bits a row.
    final byte[] several =
        new GroupHead(25, 2, new long[] {1000, 1003, 1010}, new byte[] {2, 0, 1}, 5000, 129).encode();
    assertEquals("03" + "19" + "8827" + "8101" + "e807" + "04" + "a08106", HexFormat.of().formatHex(several));
  }

  @Test
  @Verifies("FMT-602")
  void headsRoundTripWithTheBytesOfThePlainModel() {
    final SplittableRandom random = new SplittableRandom(602);
    for (int run = 0; run < 2000; run++) {
      final int tier = 1 + random.nextInt(TemporalAggregateParts.MAX_TIERS);
      final int count = 1 + random.nextInt(15 * tier + 1);
      final long[] ids = new long[count];
      final byte[] tiers = new byte[count];
      final long origin = 1 + (random.nextLong() >>> (1 + random.nextInt(62)));
      for (int at = 0; at < count; at++) {
        ids[at] = Math.max(1, origin + (random.nextLong() >>> 1 + random.nextInt(63)) & Long.MAX_VALUE);
        tiers[at] = (byte) (at == 0
            ? tier
            : (at - 1) / 15);
      }
      final GroupHead head = new GroupHead(random.nextLong() >>> 1 + random.nextInt(63), tier, ids, tiers,
          1 + (random.nextLong() >>> 2 + random.nextInt(62)), random.nextLong() >>> 1 + random.nextInt(63));
      final byte[] bytes = head.encode();
      assertArrayEquals(model(head), bytes);
      final GroupHead decoded = GroupHead.decode(bytes);
      assertEquals(head.rows(), decoded.rows());
      assertEquals(tier, decoded.checkpointTier());
      assertEquals(head.checkpointWeight(), decoded.checkpointWeight());
      assertEquals(head.deltaWeight(), decoded.deltaWeight());
      assertArrayEquals(ids, decoded.parts());
      assertArrayEquals(tiers, decoded.tiers());
    }
  }

  /** Ids and tiers of one, two and three parts for every width an id may have, up to 63 bits. */
  @Test
  @Verifies("FMT-602")
  void idsOfEveryWidthRoundTrip() {
    for (int width = 0; width < Long.SIZE; width++) {
      final long largest = (1L << width) - 1;
      for (int count = 1; count <= 3; count++) {
        // An id is at least 1 and at most 2^63 - 1, so the widest ids start at 1 and lose one value.
        final long base = width == 63
            ? 0
            : 1;
        final long[] ids = {base + largest, 1, Math.max(1, base + (largest >>> 1))};
        final GroupHead head =
            new GroupHead(1, 6, Arrays.copyOf(ids, count), Arrays.copyOf(new byte[] {6, 5, 4}, count));
        final byte[] bytes = head.encode();
        assertArrayEquals(model(head), bytes);
        assertArrayEquals(head.parts(), GroupHead.decode(bytes).parts());
        assertArrayEquals(head.tiers(), GroupHead.decode(bytes).tiers());
      }
    }
  }

  /** Fifteen parts of every tier below the checkpoint are allowed in any order, sixteen of none. */
  @Test
  @Verifies("FMT-602")
  void aTierHasFewerThanSixteenParts() {
    final int full = TemporalAggregateParts.MAX_PARTS;
    for (final boolean ascending : new boolean[] {true, false}) {
      final long[] ids = new long[full];
      final byte[] tiers = new byte[full];
      Arrays.setAll(ids, at -> at + 1L);
      tiers[0] = TemporalAggregateParts.MAX_TIERS;
      for (int at = 1; at < full; at++) {
        final int tier = (at - 1) / 15;
        tiers[at] = (byte) (ascending
            ? tier
            : TemporalAggregateParts.MAX_TIERS - 1 - tier);
      }
      final GroupHead head = new GroupHead(1, tiers[0], ids, tiers);
      assertArrayEquals(tiers, GroupHead.decode(head.encode()).tiers());
    }
    for (int tier = 0; tier < TemporalAggregateParts.MAX_TIERS; tier++) {
      final long[] ids = new long[17];
      final byte[] tiers = new byte[17];
      Arrays.setAll(ids, at -> at + 1L);
      Arrays.fill(tiers, (byte) tier);
      tiers[0] = TemporalAggregateParts.MAX_TIERS;
      assertThrows(IllegalArgumentException.class,
          () -> new GroupHead(1, TemporalAggregateParts.MAX_TIERS, ids, tiers));
      assertEquals(16, new GroupHead(1, TemporalAggregateParts.MAX_TIERS, Arrays.copyOf(ids, 16),
          Arrays.copyOf(tiers, 16)).parts().length);
    }
  }

  private static byte[] model(final GroupHead head) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    final long[] ids = head.parts();
    out.write(ids.length);
    final long base = Arrays.stream(ids).min().orElseThrow();
    for (final long number : new long[] {head.rows(), head.checkpointWeight(), head.deltaWeight(), base}) {
      TemporalAggregatePartImage.unsigned(out, BigInteger.valueOf(number));
    }
    final int width = TemporalAggregatePartImage.bits(Arrays.stream(ids).max().orElseThrow() - base);
    out.write(width);
    BigInteger packed = BigInteger.ZERO;
    for (int at = ids.length - 1; at >= 0; at--) {
      packed = packed.shiftLeft(3).or(BigInteger.valueOf(head.tiers()[at]));
      packed = packed.shiftLeft(width).or(BigInteger.valueOf(ids[at] - base));
    }
    for (int at = 0; at < (ids.length * (width + 3) + 7) / 8; at++) {
      out.write(packed.shiftRight(8 * at).intValue());
    }
    return out.toByteArray();
  }

  @Test
  @Verifies("FMT-602")
  void damagedHeadsAreRefused() {
    final byte[] stored = new GroupHead(25, 2, new long[] {1000, 1003, 1010}, new byte[] {2, 0, 1}, 5000, 129).encode();
    for (int length = 0; length < stored.length; length++) {
      final byte[] damaged = Arrays.copyOf(stored, length);
      assertThrows(IllegalStateException.class, () -> GroupHead.decode(damaged));
    }
    refused(Arrays.copyOf(stored, stored.length + 1));
    refused(changed(stored, 0, 0));
    refused(changed(stored, 0, 92));
    refused(changed(stored, stored.length - 1, 0x26));
    refused(changed(stored, stored.length - 1, 0x86));
    refused(HexFormat.of().parseHex("01" + "9900" + "ac02" + "00" + "e807" + "00" + "01"));
    refused(HexFormat.of().parseHex("01" + "19" + "00" + "00" + "e807" + "00" + "01"));
    refused(HexFormat.of().parseHex("01" + "19" + "ac02" + "00" + "00" + "00" + "01"));
    refused(HexFormat.of().parseHex("01" + "19" + "ac02" + "00" + "e807" + "00" + "00"));
    refused(HexFormat.of().parseHex("01" + "19" + "ac02" + "00" + "e807" + "00" + "07"));
    // Ids of 64 bits, and 92 parts in a head of the right length.
    refused(HexFormat.of().parseHex("01" + "19" + "ac02" + "00" + "e807" + "40" + "00".repeat(8) + "01"));
    refused(HexFormat.of().parseHex("5c" + "19" + "ac02" + "00" + "e807" + "00" + "06" + "00".repeat(34)));
    // A base and a difference whose sum leaves the range of part ids.
    refused(HexFormat.of().parseHex("01" + "19" + "ac02" + "00" + "ffffffffffffffff7f" + "01" + "03"));
    refused(HexFormat.of().parseHex("01" + "80808080808080808001" + "ac02" + "00" + "e807" + "00" + "01"));
  }

  /**
   * A head has one form: its base is the smallest part id and its width the smallest that holds the
   * largest difference. The part with the id 2 is base 2 and no bit, and not base 1 and one bit.
   */
  @Test
  @Verifies("FMT-602")
  void aHeadWhoseBaseOrWidthIsNotTheSmallestIsRefused() {
    final HexFormat hex = HexFormat.of();
    assertEquals("01000100020001", hex.formatHex(new GroupHead(0, 1, new long[] {2}, new byte[] {1}, 1, 0).encode()));
    assertArrayEquals(new long[] {2}, GroupHead.decode(hex.parseHex("01000100020001")).parts());
    final String refusal = "Temporal aggregate group head whose base or width is not the smallest";
    assertEquals(refusal,
        assertThrows(IllegalStateException.class, () -> GroupHead.decode(hex.parseHex("01000100010103"))).getMessage());
    // Ids 1000, 1003 and 1010 in the tiers 2, 0 and 1: from the base 1000 in four bits.
    assertEquals("03" + "19" + "8827" + "8101" + "e807" + "04" + "a08106",
        hex.formatHex(new GroupHead(25, 2, new long[] {1000, 1003, 1010}, new byte[] {2, 0, 1}, 5000, 129).encode()));
    // The same ids from the base 999, and from the base 1000 in five bits.
    assertEquals(refusal, assertThrows(IllegalStateException.class,
        () -> GroupHead.decode(hex.parseHex("03" + "19" + "8827" + "8101" + "e707" + "04" + "21c206"))).getMessage());
    assertEquals(refusal, assertThrows(IllegalStateException.class,
        () -> GroupHead.decode(hex.parseHex("03" + "19" + "8827" + "8101" + "e807" + "05" + "40032a"))).getMessage());
    // A base of 2^64 - 1 and a difference of 3: the id wraps around and comes back as 2.
    assertEquals(refusal, assertThrows(IllegalStateException.class,
        () -> GroupHead.decode(hex.parseHex("01000100" + "ffffffffffffffffff01" + "02" + "07"))).getMessage());
  }

  /**
   * Any byte of a head may be damaged. The head is then refused, or it is the head of what it says:
   * encoding what was read gives the same bytes back.
   */
  @Test
  @Verifies("FMT-602")
  void everyChangedByteOfAHeadIsRefusedOrIsTheHeadOfWhatItSays() {
    final SplittableRandom random = new SplittableRandom(6021);
    int accepted = 0;
    int refused = 0;
    for (int run = 0; run < 60; run++) {
      final int tier = 1 + random.nextInt(3);
      final int count = 1 + random.nextInt(15 * tier + 1);
      final long[] ids = new long[count];
      final byte[] tiers = new byte[count];
      final long origin = 1 + (random.nextLong() >>> (1 + random.nextInt(62)));
      for (int at = 0; at < count; at++) {
        ids[at] = Math.max(1, origin + (random.nextLong() >>> 1 + random.nextInt(63)) & Long.MAX_VALUE);
        tiers[at] = (byte) (at == 0
            ? tier
            : (at - 1) / 15);
      }
      final byte[] bytes = new GroupHead(random.nextLong() >>> 1 + random.nextInt(63), tier, ids, tiers,
          1 + (random.nextLong() >>> 2 + random.nextInt(62)), random.nextLong() >>> 1 + random.nextInt(63)).encode();
      for (int at = 0; at < bytes.length; at++) {
        for (int value = 0; value < 256; value++) {
          if (value == (bytes[at] & 255)) {
            continue;
          }
          final byte[] damaged = bytes.clone();
          damaged[at] = (byte) value;
          final GroupHead head;
          try {
            head = GroupHead.decode(damaged);
          } catch (final IllegalStateException _) {
            refused++;
            continue;
          }
          accepted++;
          assertArrayEquals(damaged, head.encode(),
              "byte " + at + " of " + HexFormat.of().formatHex(bytes) + " changed to " + value);
        }
      }
    }
    assertTrue(accepted > 0 && refused > 0, accepted + " heads read and " + refused + " refused");
  }

  @Test
  @Verifies("FMT-602")
  void aTierFollowsTheWeightInStepsOfSixteen() {
    for (final long weight : new long[] {1, 4, 255, 256}) {
      assertEquals(0, TemporalAggregateStorage.tierForWeight(weight));
    }
    // ceil(W / 256) reaches 16 one above 15 * 256.
    long units = 16;
    for (int tier = 1; tier <= 5; tier++) {
      assertEquals(tier - 1, TemporalAggregateStorage.tierForWeight(256 * (units - 1)));
      assertEquals(tier, TemporalAggregateStorage.tierForWeight(256 * (units - 1) + 1));
      assertEquals(tier, TemporalAggregateStorage.tierForWeight(256 * units));
      units *= 16;
    }
    assertEquals(5, TemporalAggregateStorage.tierForWeight(256 * units));
    assertEquals(5, TemporalAggregateStorage.tierForWeight(1L << 60));
  }

  @Test
  @Verifies("FMT-404")
  void aHeadInTheEightByteFormIsRefused() {
    refused(ByteBuffer.allocate(41)
                      .putLong(25)
                      .putInt(1)
                      .putInt(1)
                      .putLong(300)
                      .putLong(0)
                      .putLong(1000)
                      .put((byte) 1)
                      .array());
  }

  private static byte[] changed(final byte[] stored, final int at, final int value) {
    final byte[] copy = stored.clone();
    copy[at] = (byte) value;
    return copy;
  }

  private static void refused(final byte[] stored) {
    assertThrows(IllegalStateException.class, () -> GroupHead.decode(stored), HexFormat.of().formatHex(stored));
  }
}
