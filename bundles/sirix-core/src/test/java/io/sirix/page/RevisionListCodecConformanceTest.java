/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.RevisionListCodec;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.spec.Verifies;
import me.lemire.integercompression.differential.IntegratedIntCompressor;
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

  /** What a record of kind 35 says after its kind. */
  private static byte[] record(final int[] revisions) {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    NodeKind.REVISION_REFERENCES_NODE.serialize(sink, new RevisionReferencesNode(7, revisions), null);
    return sink.toByteArray();
  }

  private static int[] read(final byte[] record) {
    return ((RevisionReferencesNode) NodeKind.REVISION_REFERENCES_NODE.deserialize(Bytes.wrapForRead(record), 7, null,
        null)).getRevisions();
  }

  private static int[] decode(final int... bytes) {
    final byte[] source = new byte[bytes.length + RevisionListCodec.SLACK];
    int[] first = null;
    // What lies behind a list must not matter: not even bytes that continue it.
    for (final int behind : new int[] {0xFF, 0, 1, 0x20}) {
      Arrays.fill(source, (byte) behind);
      for (int i = 0; i < bytes.length; i++) {
        source[i] = (byte) bytes[i];
      }
      final int[] said = RevisionListCodec.decode(MemorySegment.ofArray(source), 0, bytes.length);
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
    final byte[] record = record(revisions);
    final byte[] packed = NodeHistoryImage.packed(revisions);
    assertEquals(1, record[0], "the compression flag");
    assertArrayEquals(packed, Arrays.copyOfRange(record, KIND_FLAG_AND_LENGTH - 1, record.length));
    assertArrayEquals(revisions, read(record));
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
    final byte[] record = record(revisions);
    assertPacked(revisions);
    return HexFormat.of().formatHex(record, KIND_FLAG_AND_LENGTH - 1, record.length);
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
    final byte[] record = record(ten);
    assertEquals(0, record[0]);
    assertEquals(5 + 4 * 10, record.length);
    assertArrayEquals(ten, read(record));
  }

  @Test
  void whatIsNoPackedHistoryIsRefused() {
    assertArrayEquals(new int[] {5}, decode(1, 5), "fixture: the shortest list");
    assertArrayEquals(new int[] {5, 7, 8, 9}, decode(4, 5, 0x20, 1, 1, 1 << 5), "fixture: an outlier");
    assertArrayEquals(new int[] {5, 7}, decode(2, 5, 0x20, 1, 1, 1 << 5), "every gap may be an outlier");
    assertArrayEquals(new int[] {Integer.MAX_VALUE}, decode(1, 0xFF, 0xFF, 0xFF, 0xFF, 7));
    final String[] what = {"no byte", "no revision", "no first revision", "a needless byte in the number",
        "a needless byte in the first revision", "a first revision beyond an int", "a varint without end", "no block",
        "a cut block", "a byte behind the last block", "head bit 6", "head bit 7", "no outlier width",
        "outliers of width 0", "outliers beyond 31 bits", "no outlier", "more outliers than gaps",
        "a cut lane of outliers", "outliers out of order", "an outlier twice", "outliers and head bit 6",
        "outliers and head bit 7", "head bit 6 in place of outliers", "head bit 7 in place of outliers",
        "an outlier behind the last gap", "a cut number", "a cut first revision", "more revisions than bytes",
        "a revision beyond an int"};
    final int[][] bytes = {{}, {0, 5}, {1}, {0x81, 0, 5}, {1, 0x85, 0}, {1, 0xFF, 0xFF, 0xFF, 0xFF, 8},
        {1, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0}, {2, 5}, {9, 5, 2, 0}, {2, 5, 0, 0}, {2, 5, 0x40}, {2, 5, 0x80},
        {2, 5, 0x20}, {2, 5, 0x20, 0, 1, 0}, {2, 5, 0x21, 31, 1, 0, 0, 0, 0, 0, 0}, {2, 5, 0x20, 1, 0},
        {2, 5, 0x20, 1, 2, 0, 0}, {4, 5, 0x20, 4, 1, 1}, {4, 5, 0x20, 3, 2, 1 << 5 | 1, 1 << 5},
        {4, 5, 0x20, 3, 2, 1 << 5 | 1, 1 << 5 | 1}, {2, 5, 0x60, 1, 1, 1 << 5}, {2, 5, 0xA0, 1, 1, 1 << 5},
        {2, 5, 0x40, 1, 1, 1 << 5}, {2, 5, 0x80, 1, 1, 1 << 5}, {2, 5, 0x20, 1, 1, 1 << 5 | 1}, {0x81}, {1, 0x85},
        {34, 5, 0}, {2, 0xFF, 0xFF, 0xFF, 0xFF, 7, 0}};
    assertEquals(what.length, bytes.length);
    for (int i = 0; i < what.length; i++) {
      assertNull(decode(bytes[i]), what[i]);
    }
  }

  @Test
  void aDamagedRecordIsRefused() {
    final byte[] record = record(list(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0));
    final byte[] head = record.clone();
    head[record.length - 1] = 0x40;
    assertThrows(IllegalStateException.class, () -> read(head), "no packed history");
    for (final int length : new int[] {-1, 0, record.length}) {
      final byte[] damaged = record.clone();
      for (int i = 0; i < 4; i++) {
        damaged[1 + i] = (byte) (length >>> 8 * i);
      }
      final String said = assertThrows(IllegalStateException.class, () -> read(damaged)).getMessage();
      assertTrue(said.contains(length == 0
          ? "is damaged"
          : "declares " + length + " bytes"), said);
    }
  }
}
