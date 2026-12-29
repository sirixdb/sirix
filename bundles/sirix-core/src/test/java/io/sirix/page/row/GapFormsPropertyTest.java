/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.lang.foreign.MemorySegment;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What docs/ENCODING_GAP.md counts is right only if every form gives each value back byte for byte. */
final class GapFormsPropertyTest {

  /** Texts of one length and few letters behind a common start, as identifiers are. */
  @Provide
  Arbitrary<List<String>> identifiers() {
    final Arbitrary<String> alphabets = Arbitraries.of("0123456789", "0123456789abcdef", "abcdefghijklmnopqrstuvwxyz234567",
        "234567abcdefghijklmnopqrstuvwxyz", "-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz", "ab", "x");
    return Combinators.combine(alphabets, Arbitraries.integers().between(0, 70), Arbitraries.of("", "did:plc:", "bafyrei"))
                      .as((alphabet, length, start) -> Arbitraries.strings()
                                                                  .withChars(alphabet)
                                                                  .ofLength(length)
                                                                  .map(text -> start + text)
                                                                  .list()
                                                                  .ofMinSize(1)
                                                                  .ofMaxSize(40))
                      .flatMap(lists -> lists);
  }

  @Property
  void packedIdentifiersComeBack(@ForAll("identifiers") final List<String> texts) {
    final byte[][] values = texts.stream().map(text -> text.getBytes(ISO_8859_1)).toArray(byte[][]::new);
    final byte[] all = new byte[texts.size() * texts.getFirst().length() + 8];
    final int[] starts = new int[texts.size() + 1];
    for (int i = 0; i < values.length; i++) {
      starts[i + 1] = starts[i] + values[i].length;
      System.arraycopy(values[i], 0, all, starts[i], values[i].length);
    }
    final GapWrites writes = new GapWrites();
    assertTrue(writes.fits(all, starts, values.length));
    final byte[] packed = new byte[all.length + 16];
    writes.pack(all, starts, values.length, packed);

    final byte[] common = Arrays.copyOf(values[0], writes.common);
    final byte[] letters = lettersOf(writes);
    final GapReads.Letters reader = new GapReads.Letters(letters.length == 0
        ? new byte[] {'0'}
        : letters);
    for (int i = 0; i < values.length; i++) {
      assertArrayEquals(values[i],
          GapReads.ofOneLength(MemorySegment.ofArray(packed), 0, i, reader, common, values[i].length));
    }
  }

  private static byte[] lettersOf(final GapWrites writes) {
    final StringBuilder letters = new StringBuilder();
    for (char letter = 0; letter < 128; letter++) {
      if (((letter < 64
          ? writes.low
          : writes.high) >>> letter & 1) != 0) {
        letters.append(letter);
      }
    }
    return letters.toString().getBytes(ISO_8859_1);
  }

  @Property
  void aColumnOfTextsComesBackFromEachFormItHas(@ForAll("identifiers") final List<String> texts) {
    final byte[][] values = texts.stream().map(text -> text.getBytes(ISO_8859_1)).toArray(byte[][]::new);
    for (final int form : new int[] {GapColumn.DIGITS, GapColumn.LETTERS, GapColumn.TEMPLATE}) {
      final byte[] stored = GapColumn.encode(values, form);
      if (stored != null) {
        assertArrayEquals(values, GapColumn.decode(stored, values.length));
      }
    }
  }

  @Property
  void digitsAreThoseOfTheNumber(@ForAll final long number) {
    final byte[] text = Long.toString(number).getBytes(ISO_8859_1);
    assertArrayEquals(text, GapReads.digits(number));
    assertEquals(number, GapColumn.wholeNumber(text));
  }

  @Property
  void aTextThatIsAnotherSpellingOfANumberIsNoNumber(@ForAll final long number) {
    // A leading zero or plus sign would be lost.
    assertNull(GapColumn.wholeNumber(("0" + Math.abs(number >> 8)).getBytes(ISO_8859_1)));
    assertNull(GapColumn.wholeNumber(("+" + Math.abs(number >> 8)).getBytes(ISO_8859_1)));
  }

  @Property
  void decimalsComeBackWithTheirScale(@ForAll final List<Integer> unscaled) {
    if (unscaled.isEmpty()) {
      return;
    }
    // Trailing zeros are part of a decimal: 1.50 is not 1.5.
    final byte[][] values =
        unscaled.stream().map(number -> GapColumn.bytesOf(BigDecimal.valueOf(number, 2))).toArray(byte[][]::new);
    final byte[] stored = GapColumn.encode(values, GapColumn.DECIMALS);
    assertNotNull(stored);
    assertArrayEquals(values, GapColumn.decode(stored, values.length));

    final byte[][] mixed = new byte[unscaled.size()][];
    for (int i = 0; i < mixed.length; i++) {
      mixed[i] = GapColumn.bytesOf(BigDecimal.valueOf(unscaled.get(i), i % 4));
    }
    final byte[] scales = GapColumn.encode(mixed, GapColumn.MIXED_DECIMALS);
    if (mixed.length > 1) {
      assertNotNull(scales);
      assertArrayEquals(mixed, GapColumn.decode(scales, mixed.length));
    }
  }

  @Property
  void aCodedTextComesBackInItsLength(@ForAll final List<byte[]> texts) {
    final byte[] all = new byte[texts.stream().mapToInt(text -> text.length).sum() + 8];
    final int[] starts = new int[texts.size() + 1];
    for (int i = 0; i < texts.size(); i++) {
      starts[i + 1] = starts[i] + texts.get(i).length;
      System.arraycopy(texts.get(i), 0, all, starts[i], texts.get(i).length);
    }
    final GapSymbolTable table = GapSymbolTable.train(all, starts, texts.size());
    final byte[] coded = new byte[2 * all.length];
    for (final byte[] text : texts) {
      final int end = table.encode(text, 0, text.length, coded, 0);
      assertEquals(text.length, table.decodedLength(coded, 0, end));
      assertArrayEquals(text,
          GapReads.ofSymbols(MemorySegment.ofArray(coded), 0, end, text.length, table.symbols, table.lengths));
    }
  }
}
