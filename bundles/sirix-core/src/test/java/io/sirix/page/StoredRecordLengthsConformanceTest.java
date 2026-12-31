package io.sirix.page;

import io.sirix.exception.SirixIOException;
import io.sirix.node.NodeKind;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigInteger;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-246 for the records of a page, against a model that reads the bytes as FMT-263 and FMT-264
 * describe them, one after the other and with numbers of any size.
 */
@Verifies("FMT-246")
final class StoredRecordLengthsConformanceTest {

  private static final long PAGE_KEY = 3;

  /** Where the record stands in the heap. */
  private static final int HEAP_OFFSET = 9;

  /** A kind with its number of offsets and the place of the offset of its last field, which is variable. */
  private record Kind(NodeKind kind, int offsets, boolean number, boolean keys) {
  }

  private static final List<Kind> KINDS = List.of(new Kind(NodeKind.STRING_VALUE, 6, false, false),
      new Kind(NodeKind.OBJECT_NAMED_STRING, 8, false, false), new Kind(NodeKind.TEXT, 6, false, false),
      new Kind(NodeKind.COMMENT, 6, false, false), new Kind(NodeKind.PROCESSING_INSTRUCTION, 14, false, false),
      new Kind(NodeKind.ATTRIBUTE, 8, false, false), new Kind(NodeKind.NUMBER_VALUE, 6, true, false),
      new Kind(NodeKind.OBJECT_NAMED_NUMBER, 8, true, false), new Kind(NodeKind.ELEMENT, 15, false, true));

  /** The bytes of a record from its last field on. Small numbers are frequent, so that many records are intact. */
  @Provide
  Arbitrary<byte[]> payloads() {
    final Arbitrary<Byte> small = Arbitraries.bytes().between((byte) 0, (byte) 12);
    final Arbitrary<Byte> any = Arbitraries.bytes();
    return Arbitraries.frequencyOf(Tuple.of(4, small), Tuple.of(1, any))
                      .array(byte[].class)
                      .ofMinSize(0)
                      .ofMaxSize(80);
  }

  @Property(tries = 20_000)
  @Label("a page is refused exactly if a length of its record goes beyond the record")
  void againstTheModel(@ForAll("payloads") final byte[] payload, @ForAll @IntRange(max = 8) final int kindIndex,
      @ForAll @IntRange(max = 5) final int fieldBytes, @ForAll final boolean deweyIds,
      @ForAll @Size(max = 9) final byte[] deweyId, @ForAll @IntRange(max = 1_023) final int slot) {
    final Kind kind = KINDS.get(kindIndex);
    final byte[] record = record(kind, fieldBytes, payload);
    assertPage(intact(kind, record), record, kind.kind(), deweyIds
        ? deweyId
        : null, slot);
  }

  @Test
  @DisplayName("a value of each length up to the longest record fits exactly, and one byte more does not")
  void everyLength() {
    for (final Kind kind : KINDS) {
      if (kind.keys()) {
        continue;
      }
      for (int length = 0; length < 480; length++) {
        for (int stored = Math.max(length - 1, 0); stored <= length + 1; stored++) {
          final ByteArrayOutputStream payload = new ByteArrayOutputStream();
          payload.write(kind.number()
              ? 4
              : 0);
          varint(payload, kind.number()
              ? stored
              : 2L * stored);
          payload.writeBytes(new byte[length]);
          final byte[] record = record(kind, 3, payload.toByteArray());
          assertEquals(stored <= length, intact(kind, record));
          assertPage(stored <= length, record, kind.kind(), null, 7);
        }
      }
    }
  }

  @Test
  @DisplayName("a length above 32 or 64 bits is refused, also where its low bits would fit")
  void lengthsAboveTheirType() {
    for (final Kind kind : KINDS) {
      for (final BigInteger wrong : List.of(BigInteger.ONE.shiftLeft(33), BigInteger.ONE.shiftLeft(63),
          BigInteger.ONE.shiftLeft(64), BigInteger.ONE.shiftLeft(70))) {
        final ByteArrayOutputStream payload = new ByteArrayOutputStream();
        if (!kind.keys()) {
          payload.write(kind.number()
              ? 5
              : 0);
        }
        BigInteger rest = wrong;
        while (rest.bitLength() > 7) {
          payload.write((rest.intValue() & 0x7F) | 0x80);
          rest = rest.shiftRight(7);
        }
        payload.write(rest.intValue());
        payload.writeBytes(new byte[20]);
        assertPage(false, record(kind, 0, payload.toByteArray()), kind.kind(), null, 1_023);
      }
    }
  }

  @Test
  @DisplayName("a DeweyID longer than its record is refused, one that fills the record of no fields is not")
  void deweyIdLengths() {
    try (final Arena arena = Arena.ofConfined()) {
      final byte[] record = record(KINDS.getFirst(), 0, new byte[] {0, 0});
      final byte[] deweyId = {1, 2, 3};
      final MemorySegment page = page(arena, record, NodeKind.STRING_VALUE.getId(), deweyId, 5);
      final long trailer = PageLayout.HEAP_START + (long) HEAP_OFFSET + record.length + deweyId.length;
      assertDoesNotThrow(() -> StoredRecordLengths.requireInPage(page, PAGE_KEY));
      for (final int wrong : new int[] {record.length + deweyId.length + 1, 0x7FFF, 0xFFFF}) {
        page.set(ValueLayout.JAVA_SHORT_UNALIGNED, trailer, (short) wrong);
        assertTrue(refusal(page).contains("DeweyID"));
      }
      // A slot of kind 0 may hold a DeweyID alone; its record is on a page of its own.
      final MemorySegment alone = page(arena, new byte[0], 0, deweyId, 5);
      assertDoesNotThrow(() -> StoredRecordLengths.requireInPage(alone, PAGE_KEY));
    }
  }

  private static void assertPage(final boolean intact, final byte[] record, final NodeKind kind, final byte[] deweyId,
      final int slot) {
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment page = page(arena, record, kind.getId(), deweyId, slot);
      final short[] slots = {0, (short) slot};
      if (intact) {
        assertDoesNotThrow(() -> StoredRecordLengths.requireInPage(page, PAGE_KEY));
        assertDoesNotThrow(() -> StoredRecordLengths.requireInChunk(page, slots, 1, 2, PAGE_KEY));
        if (deweyId == null) {
          assertDoesNotThrow(() -> decoded(page, record));
        }
      } else {
        assertTrue(refusal(page).startsWith("Corrupt record " + (PAGE_KEY * 1_024 + slot) + " of page 3: "));
        assertThrows(SirixIOException.class,
            () -> StoredRecordLengths.requireInChunk(page, slots, 1, 2, PAGE_KEY));
        if (deweyId == null) {
          assertEquals(refusal(page), assertThrows(SirixIOException.class, () -> decoded(page, record)).getMessage());
        }
      }
      // The chunk in front of it holds no record of this slot.
      assertDoesNotThrow(() -> StoredRecordLengths.requireInChunk(page, slots, 1, 1, PAGE_KEY));
    }
  }

  /** The same check with what a decode knows of the record: its template and its length. */
  private static void decoded(final MemorySegment page, final byte[] record) {
    final int offsets = NodeFieldLayout.fieldCountForKind(record[0]);
    final byte[] templates = new byte[3 + 2 + offsets];
    // The template of the record stands behind one that no record has.
    templates[1] = 1;
    templates[3] = record[0];
    templates[4] = (byte) offsets;
    System.arraycopy(record, 1, templates, 5, offsets);
    StoredRecordLengths.requireInDecoded(page, PageLayout.HEAP_START + HEAP_OFFSET, templates, new int[] {0, 3},
        new byte[] {1}, new int[] {record.length}, 0, 1, PAGE_KEY);
  }

  private static String refusal(final MemorySegment page) {
    return assertThrows(SirixIOException.class, () -> StoredRecordLengths.requireInPage(page, PAGE_KEY)).getMessage();
  }

  /** A page with one record behind other bytes, and bytes behind it that would continue any length. */
  private static MemorySegment page(final Arena arena, final byte[] record, final int kindId, final byte[] deweyId,
      final int slot) {
    final MemorySegment page = arena.allocate(PageLayout.HEAP_START + 2_048L);
    PageLayout.initializePage(page, PAGE_KEY, 1, (byte) 0, deweyId != null);
    page.asSlice(PageLayout.HEAP_START).fill((byte) 0);
    long end = PageLayout.HEAP_START + HEAP_OFFSET;
    MemorySegment.copy(record, 0, page, ValueLayout.JAVA_BYTE, end, record.length);
    end += record.length;
    if (deweyId != null) {
      MemorySegment.copy(deweyId, 0, page, ValueLayout.JAVA_BYTE, end, deweyId.length);
      end += deweyId.length;
      page.set(ValueLayout.JAVA_SHORT_UNALIGNED, end, (short) deweyId.length);
      end += Short.BYTES;
    }
    PageLayout.setDirEntry(page, slot, HEAP_OFFSET, (int) (end - PageLayout.HEAP_START - HEAP_OFFSET), kindId);
    PageLayout.markSlotPopulated(page, slot);
    return page;
  }

  private static byte[] record(final Kind kind, final int fieldBytes, final byte[] payload) {
    final byte[] record = new byte[1 + kind.offsets() + fieldBytes + payload.length];
    record[0] = kind.kind().getId();
    record[kind.offsets()] = (byte) fieldBytes;
    System.arraycopy(payload, 0, record, record.length - payload.length, payload.length);
    return record;
  }

  private static void varint(final ByteArrayOutputStream out, final long number) {
    long rest = number;
    while (rest > 0x7F) {
      out.write((int) ((rest & 0x7F) | 0x80));
      rest >>>= 7;
    }
    out.write((int) rest);
  }

  /** The model: read the last field of the record byte by byte. */
  private static boolean intact(final Kind kind, final byte[] record) {
    final Reader reader = new Reader(record, 1 + kind.offsets() + record[kind.offsets()]);
    if (kind.keys()) {
      final boolean attributes = reader.keys();
      return attributes && reader.keys();
    }
    if (reader.position >= record.length) {
      return false;
    }
    final int first = record[reader.position++];
    if (kind.number()) {
      // FMT-219: 4 is an integer and 5 a decimal of any size, each with an unsigned length.
      return (first != 4 && first != 5) || reader.fits(reader.number());
    }
    return reader.fits(signed(reader.number()));
  }

  private static BigInteger signed(final BigInteger zigzag) {
    if (zigzag == null) {
      return null;
    }
    return zigzag.testBit(0)
        ? zigzag.add(BigInteger.ONE).shiftRight(1).negate()
        : zigzag.shiftRight(1);
  }

  private static final class Reader {
    private final byte[] record;
    private int position;

    Reader(final byte[] record, final int position) {
      this.record = record;
      this.position = position;
    }

    /** The next number, seven bits a byte and the lowest first, or null if the record ends before it does. */
    BigInteger number() {
      BigInteger number = BigInteger.ZERO;
      for (int shift = 0; position < record.length; shift += 7) {
        final int next = record[position++];
        number = number.add(BigInteger.valueOf(next & 0x7F).shiftLeft(shift));
        if (next >= 0) {
          return number;
        }
      }
      return null;
    }

    boolean fits(final BigInteger length) {
      return length != null && length.signum() >= 0
          && length.compareTo(BigInteger.valueOf(record.length - position)) <= 0;
    }

    boolean keys() {
      final BigInteger count = signed(number());
      if (!fits(count)) {
        return false;
      }
      for (int key = 0; key < count.intValue(); key++) {
        if (number() == null) {
          return false;
        }
      }
      return true;
    }
  }
}
