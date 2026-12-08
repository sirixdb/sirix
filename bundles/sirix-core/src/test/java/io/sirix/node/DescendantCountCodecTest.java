/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.node;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-501: the descendant-count field is an unsigned LEB128 varint of minimal length, seven value
 * bits per byte, least significant group first, the high bit set on every byte except the last.
 *
 * <p>
 * The expected bytes and widths are written by hand from that sentence, at both sides of every
 * width boundary: 2^(7k) - 1 is the largest count of k bytes and 2^(7k) the smallest of k + 1. A
 * count is at most 2^63 - 1, which takes nine bytes.
 *
 * <p>
 * Both decoders are covered: the record-image decoder, which reads from a stream, and the page
 * reader, which is told where the field ends. Only the field reader takes a field of no bytes for a
 * record without a count; the page reader refuses it. A malformed field is refused with an
 * {@link IllegalStateException} whose message names what is wrong with it, as the table in
 * {@code docs/DISK_FORMAT.md} lists: a damaged store is diagnosed from that message.
 */
final class DescendantCountCodecTest {

  private static final HexFormat HEX = HexFormat.of();

  @ParameterizedTest(name = "{0} is {1}")
  @CsvSource({"0,00", "1,01", "127,7f", "128,8001", "16383,ff7f", "16384,808001", "2097151,ffff7f", "2097152,80808001",
      "268435455,ffffff7f", "268435456,8080808001", "34359738367,ffffffff7f", "34359738368,808080808001",
      "4398046511103,ffffffffff7f", "4398046511104,80808080808001", "562949953421311,ffffffffffff7f",
      "562949953421312,8080808080808001", "72057594037927935,ffffffffffffff7f", "72057594037927936,808080808080808001",
      "9223372036854775807,ffffffffffffffff7f"})
  @DisplayName("FMT-501: a count is written as its minimal LEB128 bytes and read back, by both encoders and decoders")
  void countsRoundTripAsMinimalLeb128(final long count, final String expectedHex) {
    final byte[] expected = HEX.parseHex(expectedHex);

    assertEquals(expected.length, DescendantCountCodec.width(count), "width");

    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    DescendantCountCodec.encode(sink, count);
    assertArrayEquals(expected, sink.toByteArray(), "record image bytes");
    assertEquals(count, DescendantCountCodec.decode(Bytes.wrapForRead(expected)), "record image decoder");

    try (final Arena arena = Arena.ofConfined()) {
      // A guard byte on either side shows that the writer stays inside the field.
      final MemorySegment page = arena.allocate(expected.length + 2);
      page.fill((byte) 0x5A);
      assertEquals(expected.length, DescendantCountCodec.write(page, 1, count), "bytes written");
      final byte[] written = page.asSlice(1, expected.length).toArray(ValueLayout.JAVA_BYTE);
      assertArrayEquals(expected, written, "page bytes");
      assertEquals((byte) 0x5A, page.get(ValueLayout.JAVA_BYTE, 0), "byte before the field");
      assertEquals((byte) 0x5A, page.get(ValueLayout.JAVA_BYTE, expected.length + 1), "byte after the field");
      assertEquals(count, DescendantCountCodec.read(page, 1, 1 + expected.length), "page reader");
      assertEquals(count, DescendantCountCodec.readField(page, 1, 1 + expected.length), "field reader");
    }
  }

  @Test
  @DisplayName("FMT-501: a record without a count field reads as zero and no byte is decoded")
  void anAbsentFieldReadsAsZero() {
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment page = arena.allocate(4);
      // Every byte around the empty field is a malformed count; none of them may be looked at.
      page.fill((byte) 0x80);
      assertEquals(0L, DescendantCountCodec.readField(page, 2, 2));
    }
  }

  @Test
  @DisplayName("FMT-501: a count of the field's width is written in place and its neighbours stay")
  void aCountOfTheFieldsWidthIsWrittenInPlace() {
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment page = arena.allocate(5);
      page.fill((byte) 0x7F);
      // 300 is the two bytes AC 02; the field is the two bytes at offsets 1 and 2.
      assertTrue(DescendantCountCodec.writeInPlace(page, 1, 3, 300L));
      assertArrayEquals(new byte[] {0x7F, (byte) 0xAC, 0x02, 0x7F, 0x7F}, page.toArray(ValueLayout.JAVA_BYTE));
      assertEquals(300L, DescendantCountCodec.readField(page, 1, 3));
    }
  }

  @ParameterizedTest(name = "a count of {1} byte(s) for a field of 2")
  @CsvSource({"127, 1", "16384, 3"})
  @DisplayName("FMT-501: a count of another width is not written in place and no byte changes")
  void aCountOfAnotherWidthIsNotWrittenInPlace(final long count, final int width) {
    assertEquals(width, DescendantCountCodec.width(count));
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment page = arena.allocate(5);
      page.fill((byte) 0x7F);
      assertFalse(DescendantCountCodec.writeInPlace(page, 1, 3, count));
      assertArrayEquals(new byte[] {0x7F, 0x7F, 0x7F, 0x7F, 0x7F}, page.toArray(ValueLayout.JAVA_BYTE));
    }
  }

  @Test
  @DisplayName("FMT-501: a record without a count field has nothing to write and no byte changes")
  void anAbsentFieldHasNothingToWrite() {
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment page = arena.allocate(4);
      page.fill((byte) 0x7F);
      assertTrue(DescendantCountCodec.writeInPlace(page, 2, 2, 300L));
      assertArrayEquals(new byte[] {0x7F, 0x7F, 0x7F, 0x7F}, page.toArray(ValueLayout.JAVA_BYTE));
    }
  }

  @Test
  @DisplayName("FMT-501: the page reader refuses a count field of no bytes and decodes no neighbour")
  void thePageReaderRefusesAFieldOfNoBytes() {
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment page = arena.allocate(4);
      // Each byte around the field would be a valid one-byte count; none of them is the field.
      page.fill((byte) 0x01);
      final IllegalStateException refusal =
          assertThrows(IllegalStateException.class, () -> DescendantCountCodec.read(page, 2, 2));
      assertTrue(refusal.getMessage().contains("does not end within its record"), refusal.getMessage());
    }
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({"-1", "-9223372036854775808"})
  @DisplayName("FMT-501: the writer refuses a negative count")
  void negativeCountsAreRefused(final long count) {
    final IllegalArgumentException refusal =
        assertThrows(IllegalArgumentException.class, () -> DescendantCountCodec.requireStorable(count));
    assertTrue(refusal.getMessage().contains(Long.toString(count)), refusal.getMessage());
    final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
    assertThrows(IllegalArgumentException.class, () -> DescendantCountCodec.encode(sink, count));
    assertEquals(0, sink.toByteArray().length, "nothing was appended");
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({"0", "1", "9223372036854775807"})
  @DisplayName("FMT-501: a storable count passes the writer's check unchanged")
  void storableCountsPass(final long count) {
    assertEquals(count, DescendantCountCodec.requireStorable(count));
  }

  @ParameterizedTest(name = "{0}: {1}")
  @CsvSource({"an empty image,'',does not end within its record",
      "a continuation byte at the end of the image,80,does not end within its record",
      "two continuation bytes at the end of the image,8080,does not end within its record",
      "a zero last byte,8000,not minimal", "a zero last byte after two groups,ff8000,not minimal",
      "nine continuation bytes,808080808080808080,longer than 9 bytes",
      "2^63 in ten bytes,80808080808080808001,longer than 9 bytes",
      "eleven bytes,8080808080808080808001,longer than 9 bytes"})
  @DisplayName("FMT-501: the record-image decoder refuses a malformed count and names the fault")
  void theImageDecoderNamesTheFault(final String name, final String hex, final String fault) {
    final byte[] image = HEX.parseHex(hex);
    final IllegalStateException refusal =
        assertThrows(IllegalStateException.class, () -> DescendantCountCodec.decode(Bytes.wrapForRead(image)));
    assertTrue(refusal.getMessage().contains(fault), name + ": " + refusal.getMessage());
  }

  @ParameterizedTest(name = "{0}: {1}")
  @CsvSource({"one byte with the continuation bit,80,does not end within its record",
      "a last byte with the continuation bit,8080,does not end within its record",
      "a last byte with the continuation bit after a full group,ff80,does not end within its record",
      "a zero last byte,8000,not minimal", "a zero last byte after two groups,ff8000,not minimal",
      "a zero byte before the last,0001,ends before the bytes its record gives it",
      "a final group before the last byte,7f01,ends before the bytes its record gives it",
      "a final group in the middle,807f01,ends before the bytes its record gives it",
      "2^63 in ten bytes,80808080808080808001,longer than 9 bytes",
      "eleven bytes,8080808080808080808001,longer than 9 bytes"})
  @DisplayName("FMT-501: the page reader refuses a malformed field and names the fault")
  void thePageReaderNamesTheFault(final String name, final String hex, final String fault) {
    final byte[] field = HEX.parseHex(hex);
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment page = arena.allocate(field.length + 2);
      MemorySegment.copy(field, 0, page, ValueLayout.JAVA_BYTE, 1, field.length);
      final IllegalStateException refusal =
          assertThrows(IllegalStateException.class, () -> DescendantCountCodec.read(page, 1, 1 + field.length));
      assertTrue(refusal.getMessage().contains(fault), name + ": " + refusal.getMessage());
      final IllegalStateException viaField =
          assertThrows(IllegalStateException.class, () -> DescendantCountCodec.readField(page, 1, 1 + field.length));
      assertTrue(viaField.getMessage().contains(fault), name + ": " + viaField.getMessage());
    }
  }
}
