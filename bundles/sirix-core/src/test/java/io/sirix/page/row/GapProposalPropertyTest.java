/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.util.List;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Section 7 of docs/ENCODING_GAP.md: a column in a proposed layout gives every value back byte for byte, or is refused. */
final class GapProposalPropertyTest {

  /** Number bytes of FMT-219 with tag 5: the length, the number with its high byte first, the scale in zigzag form. */
  private static byte[] decimal(final BigInteger number, final int scale) {
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    final byte[] magnitude = number.toByteArray();
    bytes.write(5);
    bytes.write(magnitude.length);
    bytes.writeBytes(magnitude);
    for (int left = scale << 1 ^ scale >> 31; ; left >>>= 7) {
      if (left < 128) {
        bytes.write(left);
        return bytes.toByteArray();
      }
      bytes.write(left & 127 | 128);
    }
  }

  private static byte[][] texts(final List<String> texts) {
    return texts.stream().map(text -> text.getBytes(ISO_8859_1)).toArray(byte[][]::new);
  }

  @Provide
  Arbitrary<List<byte[]>> decimals() {
    final Arbitrary<Long> numbers = Arbitraries.oneOf(Arbitraries.longs(), Arbitraries.longs().between(-2_000, 2_000),
        Arbitraries.of(Long.MIN_VALUE, Long.MAX_VALUE, 0L, -1L, 127L, 128L, -128L, -129L),
        Arbitraries.longs().between(-9, 9).map(number -> number * 1_000));
    return Arbitraries.integers()
                      .between(0, 63)
                      .flatMap(most -> Combinators.combine(numbers, Arbitraries.integers().between(most / 2, most))
                                                  .as((number, scale) -> decimal(BigInteger.valueOf(number), scale))
                                                  .list()
                                                  .ofMinSize(1)
                                                  .ofMaxSize(60));
  }

  @Property
  void decimalsComeBackOrStayAsTheyAre(@ForAll("decimals") final List<byte[]> decimals) {
    final byte[][] values = decimals.toArray(byte[][]::new);
    final byte[] stored = GapProposal.encode(values, GapProposal.NUMBERS);
    if (stored != null) {
      final byte[][] back = GapProposal.decode(stored, values.length);
      assertEquals(values.length, back.length);
      for (int i = 0; i < values.length; i++) {
        assertArrayEquals(values[i], back[i]);
      }
    }
  }

  @Property
  void wholeNumbersAsTextsComeBack(@ForAll final List<Long> numbers) {
    if (numbers.isEmpty()) {
      return;
    }
    final byte[][] values = texts(numbers.stream().map(String::valueOf).toList());
    final byte[] stored = GapProposal.encode(values, GapProposal.NUMBERS);
    assertNotNull(stored);
    assertArrayEquals(values, GapProposal.decode(stored, values.length));
  }

  @Provide
  Arbitrary<List<String>> identifiers() {
    return Combinators.combine(Arbitraries.of("0123456789", "0123456789abcdef", "abcdefghijklmnopqrstuvwxyz234567", "acegikmo",
        "-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz"), Arbitraries.integers().between(8, 80),
        Arbitraries.of("", "did:plc:"))
                      .as((alphabet, length, start) -> Arbitraries.strings()
                                                                  .withChars(alphabet)
                                                                  .ofLength(length)
                                                                  .map(text -> start + text)
                                                                  .list()
                                                                  .ofMinSize(1)
                                                                  .ofMaxSize(30))
                      .flatMap(lists -> lists)
                      // Every other column repeats its texts, so that it has a dictionary.
                      .flatMap(texts -> Arbitraries.of(true, false).map(twice -> {
                        if (!twice) {
                          return texts;
                        }
                        return Stream.concat(texts.stream(), texts.stream()).toList();
                      }));
  }

  @Property
  void identifiersComeBack(@ForAll("identifiers") final List<String> identifiers) {
    final byte[][] values = texts(identifiers);
    final byte[] stored = GapProposal.encode(values, GapProposal.LETTERS);
    assertNotNull(stored);
    assertArrayEquals(values, GapProposal.decode(stored, values.length));
  }

  @Example
  void otherSpellingsOfANumberAreNotTaken() {
    for (final String text : List.of("+1", "01", "-0", "1.0", "1e3", "", " 1", "9223372036854775808", "-")) {
      assertNull(GapProposal.encode(texts(List.of("17", text)), GapProposal.NUMBERS), text);
    }
  }

  @Example
  void decimalsThatWouldComeBackWithOtherBytesAreNotTaken() {
    final byte[] fits = decimal(BigInteger.valueOf(1234), 2);
    final byte[][] others = {
        // more than 64 bits, a negative scale, a scale of two bytes, a longer spelling of the number, a plain double
        decimal(BigInteger.ONE.shiftLeft(64), 2), decimal(BigInteger.ONE, -1), decimal(BigInteger.ONE, 64), {5, 2, 0, 1, 4},
        {5, 1, 1, 4, 0}, {1, 1, 1, 4}, {5}};
    for (final byte[] other : others) {
      assertNull(GapProposal.encode(new byte[][] {fits, other}, GapProposal.NUMBERS));
    }
  }

  @Example
  void textsThatHaveNoCommonLengthOrTooManyLettersAreNotTaken() {
    assertNull(GapProposal.encode(texts(List.of("abcdefgh", "abcdefghi")), GapProposal.LETTERS));
    assertNull(GapProposal.encode(texts(List.of("abcdefg", "abcdefh")), GapProposal.LETTERS));
    assertNull(GapProposal.encode(texts(List.of("abcdefg\u00e9", "bbcdefgh")), GapProposal.LETTERS));
    final StringBuilder all = new StringBuilder();
    for (char letter = ' '; letter < 127; letter++) {
      all.append(letter);
    }
    assertNull(GapProposal.encode(texts(List.of(all.toString(), all.reverse().toString())), GapProposal.LETTERS));
  }
}
