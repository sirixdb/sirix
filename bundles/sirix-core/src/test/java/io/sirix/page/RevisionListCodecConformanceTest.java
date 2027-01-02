/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.RevisionListCodec;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.page.pax.BitUnpackSimd;
import io.sirix.spec.Verifies;
import me.lemire.integercompression.differential.IntegratedIntCompressor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The packed history of FMT-241 against the bytes that {@link NodeHistoryImage} derives from the
 * text.
 */
@Verifies("FMT-241")
final class RevisionListCodecConformanceTest {

  private static final int KIND_FLAG_AND_LENGTH = 6;

  @AfterEach
  void restoreWarmup() {
    BitUnpackSimd.resetWarmupForTesting();
  }

  /** What a record of kind 35 says after its kind. */
  private static byte[] record(final int[] revisions) {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    NodeKind.REVISION_REFERENCES_NODE.serialize(sink, new RevisionReferencesNode(7, revisions), null);
    return sink.toByteArray();
  }

  private static int[] read(final byte[] recordBytes) {
    return ((RevisionReferencesNode) NodeKind.REVISION_REFERENCES_NODE.deserialize(Bytes.wrapForRead(recordBytes), 7,
        null, null)).getRevisions();
  }

  private static int[] decode(final int... bytes) {
    final byte[] source = new byte[bytes.length + RevisionListCodec.SLACK];
    int[] first = null;
    // What lies behind a list must not matter: not even bytes that continue it. Neither must it whether
    // the process has decoded enough for vectors.
    for (final int behind : new int[] {0xFF, 0, 1, 0x20}) {
      Arrays.fill(source, (byte) behind);
      for (int i = 0; i < bytes.length; i++) {
        source[i] = (byte) bytes[i];
      }
      BitUnpackSimd.setWarmupRemainingForTesting(Integer.MAX_VALUE);
      final int[] said = RevisionListCodec.decode(MemorySegment.ofArray(source), 0, bytes.length);
      BitUnpackSimd.setWarmupRemainingForTesting(0);
      assertArrayEquals(said, RevisionListCodec.decode(MemorySegment.ofArray(source), 0, bytes.length), "vectors");
      if (behind == 0xFF) {
        first = said;
      } else {
        assertArrayEquals(first, said, "bytes " + behind + " behind the list");
      }
    }
    return first;
  }

  /** Revisions with the given gaps between them. */
  private static int[] list(final int first, final long... gaps) {
    final int[] list = new int[gaps.length + 1];
    list[0] = first;
    for (int i = 0; i < gaps.length; i++) {
      list[i + 1] = Math.toIntExact(list[i] + gaps[i] + 1);
    }
    return list;
  }

  private static void assertPacked(final int[] revisions) {
    final byte[] recordBytes = record(revisions);
    final byte[] packed = NodeHistoryImage.packed(revisions);
    assertEquals(1, recordBytes[0], "the compression flag");
    assertArrayEquals(packed, Arrays.copyOfRange(recordBytes, KIND_FLAG_AND_LENGTH - 1, recordBytes.length));
    BitUnpackSimd.setWarmupRemainingForTesting(Integer.MAX_VALUE);
    assertArrayEquals(revisions, read(recordBytes));
    BitUnpackSimd.setWarmupRemainingForTesting(0);
    assertArrayEquals(revisions, read(recordBytes), "vectors");
    final int before = 4 * new IntegratedIntCompressor().compress(revisions).length;
    assertTrue(packed.length <= before, packed.length + " bytes, " + before + " before");
  }

  @Test
  void bytesOfListsArePinned() {
    final long[] even = new long[10];
    Arrays.fill(even, 2);
    // 11 revisions from 300 on, width 2: 10 10 10 10 | 10 10 10 10 | 10 10.
    assertEquals("0b" + "ac02" + "02" + "aaaa0a", hex(list(300, even)));

    final long[] burst = new long[12];
    burst[3] = 5;
    burst[11] = 1000;
    // Width 0, two outliers of 5 + 10 bits: 3 | 5 << 5 = 0xa3 and 11 | 1000 << 5 = 0x7d0b.
    assertEquals("0d" + "01" + "20" + "0a02" + "a380853e", hex(list(1, burst)));
  }

  private static String hex(final int[] revisions) {
    final byte[] recordBytes = record(revisions);
    assertPacked(revisions);
    return HexFormat.of().formatHex(recordBytes, KIND_FLAG_AND_LENGTH - 1, recordBytes.length);
  }

  /** Blocks of 1, 31, 32 and 33 gaps, with every width and with outliers of every width. */
  @ParameterizedTest
  @ValueSource(ints = {10, 11, 31, 32, 33, 63, 64, 65, 200})
  void everyWidthIsPackedAndRead(final int gaps) {
    for (int width = 0; width < 31; width++) {
      final long[] even = new long[gaps];
      if (width < 20) {
        Arrays.fill(even, (1L << width) - 1);
        assertPacked(list(0, even));
      }
      for (int wide = width + 1; wide <= 30; wide++) {
        final long[] mixed = even.clone();
        if (width >= 20) {
          Arrays.fill(mixed, 0);
        }
        mixed[gaps - 1] = (1L << wide) - 1;
        assertPacked(list(3, mixed));
        if (wide < 28) {
          mixed[0] = 1L << wide - 1;
          mixed[gaps / 2] = (1L << wide) - 1;
          assertPacked(list(3, mixed));
        }
      }
    }
  }

  /** Gaps of every width that follow no rule, in blocks that are whole and in one that is not. */
  @ParameterizedTest
  @ValueSource(ints = {33, 63, 64, 96, 111, 380})
  void irregularGapsOfEveryWidthArePackedAndRead(final int gaps) {
    final Random random = new Random(20_261_225);
    for (int width = 1; width < 22; width++) {
      final long[] irregular = new long[gaps];
      Arrays.setAll(irregular, i -> random.nextLong());
      for (int i = 0; i < gaps; i++) {
        irregular[i] &= (1L << width) - 1;
      }
      assertPacked(list(7, irregular));
      for (int i = random.nextInt(9); i < gaps; i += 9 + random.nextInt(9)) {
        irregular[i] |= 1L << width + random.nextInt(4);
      }
      assertPacked(list(7, irregular));
    }
  }

  @Test
  void theLargestRevisionIsPackedAndRead() {
    final long[] gaps = new long[10];
    gaps[9] = Integer.MAX_VALUE - 10L;
    final int[] revisions = list(0, gaps);
    assertEquals(Integer.MAX_VALUE, revisions[10]);
    assertPacked(revisions);
    final int[] last = new int[11];
    Arrays.setAll(last, i -> Integer.MAX_VALUE - 10 + i);
    assertPacked(last);
  }

  @Test
  void randomListsArePackedAndRead() {
    final Random random = new Random(20261225);
    for (int round = 0; round < 20_000; round++) {
      final long[] gaps = new long[10 + random.nextInt(round % 50 == 0
          ? 600
          : 90)];
      final int low = random.nextInt(8);
      final int high = low + random.nextInt(14);
      final int share = 1 + random.nextInt(40);
      for (int i = 0; i < gaps.length; i++) {
        gaps[i] = random.nextInt(1 << (random.nextInt(share) == 0
            ? high
            : low));
      }
      assertPacked(list(random.nextInt(1 << random.nextInt(28)), gaps));
    }
  }

  /** Up to ten revisions a record lists them one by one, as before. */
  @Test
  void aShortListIsNotPacked() {
    final int[] ten = list(3, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    final byte[] recordBytes = record(ten);
    assertEquals(0, recordBytes[0]);
    assertEquals(5 + 4 * 10, recordBytes.length);
    assertArrayEquals(ten, read(recordBytes));
  }

  @Test
  void whatIsNoPackedHistoryIsRefused() {
    assertArrayEquals(new int[] {5}, decode(1, 5), "fixture: the shortest list");
    assertArrayEquals(new int[] {5, 7, 8, 9}, decode(4, 5, 0x20, 1, 1, 1 << 5), "fixture: an outlier");
    assertArrayEquals(new int[] {5, 7}, decode(2, 5, 0x20, 1, 1, 1 << 5), "every gap may be an outlier");
    assertArrayEquals(new int[] {Integer.MAX_VALUE}, decode(1, 0xFF, 0xFF, 0xFF, 0xFF, 7));
    final String[] what = {"no byte", "no revision", "no first revision", "a needless byte in the number",
        "a needless byte in the first revision", "a first revision beyond an int", "a varint without end", "no block",
        "a cut block", "a byte behind the last block", "a repetition without its bytes", "head bit 7",
        "no outlier width", "outliers of width 0", "outliers beyond 31 bits", "no outlier", "more outliers than gaps",
        "a cut lane of outliers", "outliers out of order", "an outlier twice", "outliers and a repetition of all",
        "outliers and head bit 7", "a repetition of one gap in one", "head bit 7 in place of outliers",
        "an outlier behind the last gap", "a cut number", "a cut first revision", "more revisions than bytes",
        "a revision beyond an int", "an outlier of no more bits than the others", "such an outlier beside a real one"};
    final int[][] bytes = {{}, {0, 5}, {1}, {0x81, 0, 5}, {1, 0x85, 0}, {1, 0xFF, 0xFF, 0xFF, 0xFF, 8},
        {1, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0}, {2, 5}, {9, 5, 2, 0}, {2, 5, 0, 0}, {2, 5, 0x40}, {2, 5, 0x80},
        {2, 5, 0x20}, {2, 5, 0x20, 0, 1, 0}, {2, 5, 0x21, 31, 1, 0, 1 << 5, 0, 0, 0, 0}, {2, 5, 0x20, 1, 0},
        {2, 5, 0x20, 1, 2, 0, 0}, {4, 5, 0x20, 4, 1, 1}, {4, 5, 0x20, 3, 2, 1 << 5 | 1, 1 << 5},
        {4, 5, 0x20, 3, 2, 1 << 5 | 1, 1 << 5 | 1}, {2, 5, 0x60, 1, 1, 1 << 5}, {2, 5, 0xA0, 1, 1, 1 << 5},
        {2, 5, 0x40, 1, 1, 1 << 5}, {2, 5, 0x80, 1, 1, 1 << 5}, {2, 5, 0x20, 1, 1, 1 << 5 | 1}, {0x81}, {1, 0x85},
        {34, 5, 0}, {2, 0xFF, 0xFF, 0xFF, 0xFF, 7, 0}, {2, 5, 0x20, 1, 1, 0}, {4, 5, 0x20, 3, 2, 1 << 5, 1}};
    assertEquals(what.length, bytes.length);
    for (int i = 0; i < what.length; i++) {
      assertNull(decode(bytes[i]), what[i]);
    }
  }

  /** Gaps that repeat: the period, how often, and what surrounds the repetition. */
  @Test
  void gapsThatRepeatArePackedAndRead() {
    final Random random = new Random(20261226);
    for (int period = 1; period <= 34; period++) {
      for (final int repeated : new int[] {10, 31, 32, 33, 34, 63, 64, 65, 66, 96, 97, 200}) {
        for (int before = 0; before <= 3; before++) {
          for (final int behind : new int[] {0, 1, 40}) {
            final long[] gaps = new long[before + repeated + behind];
            for (int i = 0; i < gaps.length; i++) {
              gaps[i] = i >= before + period && i < before + repeated
                  ? gaps[i - period]
                  : random.nextInt(i % 7 == 0
                      ? 3_000
                      : 12);
            }
            assertPacked(list(5, gaps));
          }
        }
      }
    }
  }

  @Test
  void bytesOfRepeatingGapsArePinned() {
    final long[] tenth = new long[299];
    Arrays.fill(tenth, 9);
    // Width 4, period 1, 10 groups, the gap 9.
    assertEquals("ac02" + "01" + "44" + "01" + "0a" + "09", hex(list(1, tenth)));
    tenth[0] = 3;
    // The first gap stands alone in front of the repetition: 3 | 9 << 4.
    assertEquals("ac02" + "01" + "44" + "41" + "0a" + "93", hex(list(1, tenth)));

    final long[] week = new long[64];
    for (int i = 0; i < week.length; i++) {
      week[i] = i % 5 == 4
          ? 2
          : 0;
    }
    // Width 2, period 5, 2 groups, the gaps 0 0 0 0 2.
    assertEquals("41" + "01" + "42" + "05" + "02" + "0002", hex(list(1, week)));

    final long[] every = new long[65 * 32];
    // One block covers 64 groups; the last group has a block of its own.
    assertEquals("a110" + "01" + "40" + "01" + "40" + "00", hex(list(1, every)));
  }

  /** The bytes of a list do not grow with the number of its changes when they come regularly. */
  @Test
  void aRegularHistoryStaysSmall() {
    for (final int changes : new int[] {100, 1_000, 2_000}) {
      final long[] gaps = new long[changes];
      Arrays.fill(gaps, 6);
      gaps[0] = 77;
      assertTrue(NodeHistoryImage.packed(list(9, gaps)).length <= 9, changes + " changes");
      assertPacked(list(9, gaps));
    }
  }

  @Test
  void whatIsNoRepetitionIsRefused() {
    final int[] ones = new int[33];
    Arrays.setAll(ones, i -> 5 + 2 * i);
    assertArrayEquals(ones, decode(33, 5, 0x41, 1, 1, 1), "fixture: 32 gaps of 1");
    assertArrayEquals(new int[] {5, 6, 8, 10}, decode(4, 5, 0x41, 0x41, 1, 2), "fixture: a gap that stands alone");
    final int[] far = new int[66];
    Arrays.setAll(far, i -> 5 + i);
    assertArrayEquals(far, decode(66, 5, 0x40, 1, 3), "fixture: a last group of one gap");
    assertArrayEquals(far, decode(66, 5, 0x40, 32, 3), "fixture: the longest period");
    assertArrayEquals(far, decode(66, 5, 0x40, 0x40 | 31, 3), "fixture: the longest period behind a gap");
    assertArrayEquals(new int[] {5, 7, 8, 10, 11}, decode(5, 5, 0x60, 2, 1, 1, 1, 1 << 5), "fixture: an outlier");
    final Object[][] damaged = {{"no period", new int[] {33, 5, 0x40, 0, 1}},
        {"period 33", new int[] {66, 5, 0x40, 33, 3}},
        {"a gap alone in front of period 32", new int[] {66, 5, 0x40, 0x40 | 32, 3}},
        {"bit 7 of the period", new int[] {66, 5, 0x40, 0x81, 3}}, {"no group", new int[] {33, 5, 0x40, 1, 0}},
        {"an empty group", new int[] {33, 5, 0x40, 1, 2}}, {"an empty group behind two", new int[] {65, 5, 0x40, 1, 3}},
        {"65 groups", new int[] {0xA1, 0x10, 5, 0x40, 1, 65}}, {"nothing repeats", new int[] {3, 5, 0x40, 2, 1}},
        {"nothing repeats behind a gap alone", new int[] {3, 5, 0x40, 0x41, 1}},
        {"a gap alone in a second block", new int[] {66, 5, 0, 0x40, 0x41, 2}},
        {"head bit 7", new int[] {33, 5, 0xC0, 1, 1}},
        {"head bit 7 in place of bit 6", new int[] {33, 5, 0x80, 1, 1, 1, 1, 1 << 5}},
        {"a cut lane", new int[] {33, 5, 0x44, 8, 1, 0}}, {"a byte behind", new int[] {33, 5, 0x40, 1, 1, 0}},
        {"cut in front of the groups", new int[] {33, 5, 0x40, 1}},
        {"a repetition beyond an int", new int[] {33, 5, 0x5E, 1, 1, 0, 0, 0, 0x20}},
        // Each repeated step of 2^31 would lead back below the limit.
        {"held gaps beyond an int", new int[] {3, 5, 0x5F, 1, 1, 0xFF, 0xFF, 0xFF, 0x7F}}};
    for (final Object[] entry : damaged) {
      assertNull(decode((int[]) entry[1]), (String) entry[0]);
    }
  }

  @Test
  void aDamagedRecordIsRefused() {
    final byte[] recordBytes = record(list(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0));
    final byte[] head = recordBytes.clone();
    head[recordBytes.length - 1] = 0x40;
    assertThrows(IllegalStateException.class, () -> read(head), "no packed history");
    for (final int length : new int[] {-1, 0, recordBytes.length}) {
      final byte[] damaged = recordBytes.clone();
      for (int i = 0; i < 4; i++) {
        damaged[1 + i] = (byte) (length >>> 8 * i);
      }
      final String said = assertThrows(IllegalStateException.class, () -> read(damaged)).getMessage();
      assertTrue(said.contains(length == 0
          ? "is damaged"
          : "declares " + length + " bytes"), said);
    }
  }

  /** A repetition may end at the largest revision, and not one behind it. */
  @Test
  void aRepetitionUpToTheLargestRevisionIsRead() {
    // Width 4, period 1, 4 groups, the gap 9: 128 revisions, each 10 behind the one before.
    final long[] nines = new long[128];
    Arrays.fill(nines, 9);
    final int[] last = list(Integer.MAX_VALUE - 1_280, nines);
    assertEquals(Integer.MAX_VALUE, last[128]);
    assertPacked(last);
    final int[] behind = {0x81, 1, 0x80, 0xF6, 0xFF, 0xFF, 7, 0x44, 1, 4, 9};
    assertNull(decode(behind), "the last revision is 2^31");
    behind[2] = 0xFF;
    behind[3] = 0xF5;
    assertArrayEquals(last, decode(behind), "fixture: the same list one revision earlier");
  }

  /** The bound for the number of revisions counts the bytes of the list, wherever it lies. */
  @Test
  void theNumberOfRevisionsIsBoundedByTheBytes() {
    for (final int from : new int[] {0, 1, 40}) {
      for (int behindFirst = 1; behindFirst <= 6; behindFirst++) {
        final int most = 1 + 683 * behindFirst;
        for (final int count : new int[] {most, most + 1}) {
          final byte[] source = new byte[from + 3 + behindFirst + RevisionListCodec.SLACK];
          source[from] = (byte) (count | 0x80);
          source[from + 1] = (byte) (count >>> 7);
          assertEquals(count == most
              ? count
              : -1, RevisionListCodec.count(MemorySegment.ofArray(source), from, from + 3 + behindFirst),
              count + " revisions with " + behindFirst + " bytes from " + from);
        }
      }
    }
  }

  /** Whole blocks go through code of their own, which must see a revision beyond an int as well. */
  @Test
  void aWholeBlockBeyondAnIntIsRefused() {
    assertNull(decode(33, 0xFF, 0xFF, 0xFF, 0xFF, 7, 0), "32 gaps of 0 behind the largest revision");
    assertArrayEquals(list(5, new long[32]), decode(33, 5, 0), "32 gaps of 0");

    // 32 outliers of 31 bits: their sum is beyond 2^35, and its lowest 32 bits are a small number. The
    // blocks of 32 gaps of 0 behind them make the list long enough for vectors.
    final int[] block = new int[1 + 1 + 3 + 32 * 36 / 8 + 2];
    block[0] = 97;
    block[1] = 5;
    block[2] = 0x20;
    block[3] = 31;
    block[4] = 32;
    for (int i = 0; i < 32; i++) {
      final long outlier = 1L << 35 | i;
      for (int bit = 0; bit < 36; bit++) {
        final int at = i * 36 + bit;
        block[5 + at / 8] |= (int) (outlier >> bit & 1) << at % 8;
      }
    }
    assertNull(decode(block), "a sum of gaps that wraps around");
  }
}
