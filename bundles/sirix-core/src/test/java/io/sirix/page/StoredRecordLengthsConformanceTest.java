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
import org.junit.jupiter.api.function.Executable;

import java.io.ByteArrayOutputStream;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-246 for the records of a page, against a model that reads the bytes as FMT-295 and FMT-296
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
        assertEquals(refusal(page),
            assertThrows(SirixIOException.class, () -> decoded(page, record, deweyId)).getMessage());
      }
      // A DeweyID that takes the bytes of the value leaves the value too long.
      final byte[] text = record(KINDS.getFirst(), 0, new byte[] {0, 4, 65, 66});
      final MemorySegment cut = page(arena, text, NodeKind.STRING_VALUE.getId(), deweyId, 5);
      assertEquals(0, decoded(cut, text, deweyId));
      cut.set(ValueLayout.JAVA_SHORT_UNALIGNED,
          PageLayout.HEAP_START + (long) HEAP_OFFSET + text.length + deweyId.length, (short) (deweyId.length + 1));
      assertTrue(refusal(cut).endsWith("2 as the size of its value, with 1 bytes left"));
      assertEquals(refusal(cut), assertThrows(SirixIOException.class, () -> decoded(cut, text, deweyId)).getMessage());
      // A slot of kind 0 may hold a DeweyID alone; its record is on a page of its own.
      final MemorySegment alone = page(arena, new byte[0], 0, deweyId, 5);
      assertDoesNotThrow(() -> StoredRecordLengths.requireInPage(alone, PAGE_KEY));
      assertEquals(0, decoded(alone, new byte[0], deweyId));
    }
  }

  @Test
  @DisplayName("a DeweyID without a byte in front of its length is refused")
  void deweyIdWithoutBytes() {
    try (final Arena arena = Arena.ofConfined()) {
      final MemorySegment page = page(arena, new byte[0], 0, new byte[0], 5);
      assertDoesNotThrow(() -> StoredRecordLengths.requireInPage(page, PAGE_KEY));
      assertEquals(0, decoded(page, new byte[0], new byte[0]));
      page.set(ValueLayout.JAVA_SHORT_UNALIGNED, PageLayout.HEAP_START + (long) HEAP_OFFSET, (short) 7);
      final String refusal = "Corrupt record 3077 of page 3: 7 as the size of its DeweyID, with 0 bytes left";
      assertEquals(refusal, refusal(page));
      assertEquals(refusal,
          assertThrows(SirixIOException.class, () -> decoded(page, new byte[0], new byte[0])).getMessage());
    }
  }

  @Test
  @DisplayName("a refusal says what is wrong with the record")
  void refusals() {
    final Kind text = KINDS.getFirst();
    assertEquals("5 as the size of its value, with 3 bytes left", refusal(record(text, 2, new byte[] {0, 10, 1, 2, 3}), 5));
    assertEquals("it ends in front of or inside the size of its value", refusal(record(text, 2, new byte[0]), 5));
    assertEquals("it ends in front of or inside the size of its value", refusal(record(text, 0, new byte[0]), 5));
    assertEquals("it ends inside its offset table", refusal(Arrays.copyOf(record(text, 0, new byte[0]), 6), 5));
    final Kind number = KINDS.get(6);
    assertEquals("it ends in front of its number", refusal(record(number, 0, new byte[0]), 5));
    try (final Arena arena = Arena.ofConfined()) {
      final byte[] record = record(text, 0, new byte[] {0, 0});
      final MemorySegment page = page(arena, record, text.kind().getId(), new byte[] {1, 2, 3}, 5);
      page.set(ValueLayout.JAVA_SHORT_UNALIGNED, PageLayout.HEAP_START + (long) HEAP_OFFSET + record.length + 3,
          (short) 300);
      assertEquals("Corrupt record 3077 of page 3: 300 as the size of its DeweyID, with " + (record.length + 3)
          + " bytes left", refusal(page));
    }
  }

  @Test
  @DisplayName("a length written with more bytes than it needs is read as that length")
  void paddedLength() {
    // 5 as a zigzag number is 10; nine groups of seven bits.
    final byte[] payload = {0, (byte) 0x8A, -128, -128, -128, -128, -128, -128, -128, 0, 1, 2, 3, 4, 5};
    assertPage(true, record(KINDS.getFirst(), 1, payload), NodeKind.STRING_VALUE, null, 70);
    assertPage(false, record(KINDS.getFirst(), 1, Arrays.copyOf(payload, payload.length - 1)), NodeKind.STRING_VALUE,
        null, 70);
  }

  @Test
  @DisplayName("only the slots of the bitmap are records, whatever the heap looks like")
  void theHeapIsNoDirectory() {
    try (final Arena arena = Arena.ofConfined()) {
      final Kind text = KINDS.getFirst();
      final byte[] record = record(text, 0, new byte[] {0, 2, 65});
      final MemorySegment page = page(arena, record, text.kind().getId(), null, 0);
      // As the directory entry of a text that is shorter than its offset table.
      PageLayout.setDirEntry(page, 9, 1, 3, text.kind().getId());
      final long damaged = PageLayout.getDirEntry(page, 9);
      PageLayout.clearDirEntry(page, 9);
      for (long offset = PageLayout.HEAP_START + 64L; offset < page.byteSize(); offset += Long.BYTES) {
        page.set(ValueLayout.JAVA_LONG_UNALIGNED, offset, damaged);
      }
      // The bitmap of the slots that a version keeps from its predecessor names no records either.
      for (int slot = 8; slot < 64; slot++) {
        PageLayout.markSlotPreserved(page, slot);
      }
      assertDoesNotThrow(() -> StoredRecordLengths.requireInPage(page, PAGE_KEY));
    }
  }

  @Test
  @DisplayName("a number is not continued by the byte behind its record")
  void numberCutByTheRecord() {
    final Kind element = KINDS.getLast();
    // One namespace whose key has a second byte, and the zeros behind the record would end it.
    final byte[] record = record(element, 0, new byte[] {0, 2, -128});
    assertPage(false, record, NodeKind.ELEMENT, null, 5);
    assertEquals("it ends in front of or inside the size of its namespaces", refusal(record, 5));
    assertPage(true, record(element, 0, new byte[] {0, 2, -128, 0}), NodeKind.ELEMENT, null, 5);
  }

  @Test
  @DisplayName("a last byte of 0 is no empty list when the byte in front of it goes on into it")
  void emptyListOfTwoBytes() {
    final Kind element = KINDS.getLast();
    // Two attributes, then a number of namespaces of two bytes: -64, or 0 written too long.
    assertPage(false, record(element, 0, new byte[] {4, 0, 0, -1, 0}), NodeKind.ELEMENT, null, 5);
    assertPage(true, record(element, 0, new byte[] {4, 0, 0, -128, 0}), NodeKind.ELEMENT, null, 5);
  }

  @Test
  @DisplayName("the refusal names the slot of the record, at whichever rank it stands")
  void theDamagedRecordIsNamed() {
    final int[] slots = {3, 4, 63, 64, 130, 131, 191, 192, 1_022, 1_023};
    final Kind text = KINDS.getFirst();
    final byte[] intact = record(text, 1, new byte[] {0, 4, 65, 66});
    final byte[] damaged = record(text, 1, new byte[] {0, 6, 65, 66});
    final short[] ranks = new short[slots.length];
    for (int rank = 0; rank < slots.length; rank++) {
      ranks[rank] = (short) slots[rank];
    }
    for (int wrong = 0; wrong < slots.length; wrong++) {
      try (final Arena arena = Arena.ofConfined()) {
        // The last record ends with the memory of the page.
        final MemorySegment page = arena.allocate(PageLayout.HEAP_START + (long) intact.length * slots.length);
        PageLayout.initializePage(page, PAGE_KEY, 1, (byte) 0, false);
        for (int rank = 0; rank < slots.length; rank++) {
          MemorySegment.copy(rank == wrong
              ? damaged
              : intact, 0, page, ValueLayout.JAVA_BYTE, PageLayout.HEAP_START + (long) intact.length * rank, intact.length);
          PageLayout.setDirEntry(page, slots[rank], intact.length * rank, intact.length, text.kind().getId());
          PageLayout.markSlotPopulated(page, slots[rank]);
        }
        final String refusal = "Corrupt record " + (3 * 1_024 + slots[wrong])
            + " of page 3: 3 as the size of its value, with 2 bytes left";
        assertEquals(refusal, refusal(page));
        assertEquals(refusal, assertThrows(SirixIOException.class,
            () -> StoredRecordLengths.requireInChunk(page, ranks, 0, slots.length, PAGE_KEY)).getMessage());
        for (int from = 0; from < slots.length; from++) {
          final int first = from;
          final Executable check = () -> decoded(page, first, slots.length, intact);
          if (first <= wrong) {
            assertEquals(refusal, assertThrows(SirixIOException.class, check).getMessage());
          } else {
            assertDoesNotThrow(check);
          }
        }
        final int behind = wrong;
        assertDoesNotThrow(() -> decoded(page, 0, behind, intact));
      }
    }
  }

  @Test
  @DisplayName("one load decides a value below 8,192 bytes, a number below 128 and a list of keys of eight bytes")
  void oneLoadDecides() {
    final Kind text = KINDS.getFirst();
    for (int length = 0; length < 8_192; length++) {
      final ByteArrayOutputStream payload = new ByteArrayOutputStream();
      payload.write(1);
      varint(payload, 2L * length);
      payload.writeBytes(new byte[length]);
      assertLoads(0, text, payload.toByteArray());
    }
    for (final Kind number : KINDS.subList(6, 8)) {
      for (int length = 0; length < 128; length++) {
        for (final int tag : new int[] {4, 5}) {
          final byte[] payload = new byte[2 + length];
          payload[0] = (byte) tag;
          payload[1] = (byte) length;
          assertLoads(0, number, payload);
        }
      }
      for (final int tag : new int[] {0, 1, 2, 3}) {
        assertLoads(0, number, new byte[] {(byte) tag, -1, -1, -1, -1});
        assertLoads(0, number, new byte[] {(byte) tag});
      }
    }
    final Kind element = KINDS.getLast();
    // Keys of one byte, and keys of two: the count, the keys, and an empty list behind them.
    for (int keys = 0; keys <= 6; keys++) {
      final byte[] payload = new byte[keys + 2];
      Arrays.fill(payload, 1, keys + 1, (byte) 0x7F);
      payload[0] = (byte) (2 * keys);
      assertLoads(0, element, payload);
    }
    for (int keys = 1; keys <= 3; keys++) {
      final byte[] payload = new byte[2 * keys + 2];
      for (int key = 0; key < keys; key++) {
        payload[1 + 2 * key] = (byte) 0xFF;
        payload[2 + 2 * key] = 1;
      }
      payload[0] = (byte) (2 * keys);
      assertLoads(0, element, payload);
    }
    // What the load cannot answer: a longer list, one of namespaces, longer lengths.
    assertLoads(1, element, new byte[] {14, 1, 2, 3, 4, 5, 6, 7, 0});
    assertLoads(1, element, new byte[] {2, 1, 2, 1});
    assertLoads(1, text, longValue(8_192));
  }

  @Test
  @DisplayName("one comparison decides a value below 64 bytes, an element without attributes and a plain number")
  void oneComparisonDecidesTheUsualPayloads() {
    final long text = plan(KINDS.getFirst());
    for (int length = 0; length < 64; length++) {
      assertFalse(StoredRecordLengths.unusual(word(1, 2 * length, 0xFF), length, text), "a value of " + length);
      assertTrue(StoredRecordLengths.unusual(word(1, 2 * length + 2, 0xFF), length, text), "a value behind its end");
      assertTrue(StoredRecordLengths.unusual(word(1, 2 * length, 0xFF), length + 1, text), "a byte behind the value");
    }
    assertTrue(StoredRecordLengths.unusual(word(1, 0x80, 1), 65, text), "a length of two bytes");
    assertFalse(StoredRecordLengths.unusual(word(0, 0, 0xFF), 0, plan(KINDS.getLast())), "no attributes");
    assertTrue(StoredRecordLengths.unusual(word(2, 1, 0), 1, plan(KINDS.getLast())), "one attribute");
    final long number = plan(KINDS.get(6));
    for (final int tag : new int[] {0, 1, 2, 3}) {
      assertFalse(StoredRecordLengths.unusual(word(tag, 0xFF, 0xFF), 3, number), "a number of tag " + tag);
    }
    assertTrue(StoredRecordLengths.unusual(word(1, 0, 0), -2, number), "a number without its tag");
  }

  @Test
  @DisplayName("the first eight bytes decide a length of one byte up to the end of the record")
  void theFirstBytesDecide() {
    final long text = plan(KINDS.getFirst());
    for (int length = 0; length < 64; length++) {
      assertTrue(StoredRecordLengths.fit(word(1, 2 * length, 0), length, text), "a value to the end");
      assertTrue(StoredRecordLengths.fit(word(1, 2 * length, 0), length + 70, text), "a value with bytes behind it");
      assertFalse(StoredRecordLengths.fit(word(1, 2 * length, 0), length - 1, text), "a value behind the end");
      assertFalse(StoredRecordLengths.fit(word(1, 2 * length + 1, 0), 100, text), "a negative length");
    }
    // Two lists in exactly eight bytes, and one byte more, which the first eight do not show.
    final long element = plan(KINDS.getLast());
    assertTrue(StoredRecordLengths.fit(0x0001_0101_0101_010CL, 6, element));
    assertFalse(StoredRecordLengths.fit(0x0101_0101_0101_010EL, 7, element));
  }

  private static long plan(final Kind kind) {
    final byte[] template = new byte[2 + kind.offsets()];
    template[0] = kind.kind().getId();
    template[1] = (byte) kind.offsets();
    return StoredRecordLengths.plan(template, 0);
  }

  /** The first bytes of a payload, and the third one again in all that follow. */
  private static long word(final int first, final int second, final int others) {
    return first | (long) second << 8 | (others * 0x0101_0101_0101L) << 16;
  }

  private static byte[] longValue(final int length) {
    final ByteArrayOutputStream payload = new ByteArrayOutputStream();
    payload.write(0);
    varint(payload, 2L * length);
    payload.writeBytes(new byte[length]);
    return payload.toByteArray();
  }

  /** An intact record behind another one, where eight bytes behind the start of its payload just fit in the page. */
  private static void assertLoads(final int longer, final Kind kind, final byte[] payload) {
    final byte[] record = record(kind, 2, payload);
    assertTrue(intact(kind, record));
    for (final byte neighbour : new byte[] {0, -1}) {
      try (final Arena arena = Arena.ofConfined()) {
        final long start = PageLayout.HEAP_START + (long) HEAP_OFFSET + record.length - payload.length;
        final MemorySegment page = arena.allocate(start + Math.max(payload.length, Long.BYTES));
        PageLayout.initializePage(page, PAGE_KEY, 1, (byte) 0, false);
        page.asSlice(PageLayout.HEAP_START).fill(neighbour);
        MemorySegment.copy(record, 0, page, ValueLayout.JAVA_BYTE, PageLayout.HEAP_START + (long) HEAP_OFFSET,
            record.length);
        PageLayout.setDirEntry(page, 9, HEAP_OFFSET, record.length, kind.kind().getId());
        PageLayout.markSlotPopulated(page, 9);
        assertEquals(longer, decoded(page, record, null), () -> kind + " with " + payload.length + " bytes");
      }
    }
  }

  private static String refusal(final byte[] record, final int slot) {
    try (final Arena arena = Arena.ofConfined()) {
      final String refusal = refusal(page(arena, record, record[0], null, slot));
      final String named = "Corrupt record " + (PAGE_KEY * 1_024 + slot) + " of page 3: ";
      assertTrue(refusal.startsWith(named), refusal);
      return refusal.substring(named.length());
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
        assertDoesNotThrow(() -> decoded(page, record, deweyId));
      } else {
        assertTrue(refusal(page).startsWith("Corrupt record " + (PAGE_KEY * 1_024 + slot) + " of page 3: "));
        assertThrows(SirixIOException.class,
            () -> StoredRecordLengths.requireInChunk(page, slots, 1, 2, PAGE_KEY));
        assertEquals(refusal(page),
            assertThrows(SirixIOException.class, () -> decoded(page, record, deweyId)).getMessage());
      }
      // The chunk in front of it holds no record of this slot.
      assertDoesNotThrow(() -> StoredRecordLengths.requireInChunk(page, slots, 1, 1, PAGE_KEY));
    }
  }

  /** The same check with what a decode knows of the record: its template and its length. */
  private static int decoded(final MemorySegment page, final byte[] record, final byte[] deweyId) {
    final int length = record.length + (deweyId == null
        ? 0
        : deweyId.length + Short.BYTES);
    return decoded(page, PageLayout.HEAP_START + HEAP_OFFSET, 0, 1, record, length, deweyId != null);
  }

  /** The records of a page, all of the length of this one and with its offsets, from one rank to another. */
  private static int decoded(final MemorySegment page, final int from, final int to, final byte[] record) {
    return decoded(page, PageLayout.HEAP_START + (long) from * record.length, from, to, record, record.length, false);
  }

  private static int decoded(final MemorySegment page, final long firstBase, final int from, final int to,
      final byte[] record, final int length, final boolean deweyIds) {
    final int offsets = record.length == 0
        ? 0
        : NodeFieldLayout.fieldCountForKind(record[0]);
    final byte[] template = new byte[2 + offsets];
    if (offsets > 0) {
      template[0] = record[0];
      template[1] = (byte) offsets;
      System.arraycopy(record, 1, template, 2, Math.min(offsets, record.length - 1));
    }
    final byte[] templateIds = new byte[to];
    Arrays.fill(templateIds, (byte) 1);
    final int[] lengths = new int[to];
    Arrays.fill(lengths, length);
    // The template of the record stands behind one that no record has.
    final long[] plans = {StoredRecordLengths.plan(new byte[] {0, 1, 0}, 0), StoredRecordLengths.plan(template, 0)};
    return StoredRecordLengths.requireInDecoded(page, firstBase, plans, templateIds, lengths, from, to, deweyIds,
        PAGE_KEY);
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
