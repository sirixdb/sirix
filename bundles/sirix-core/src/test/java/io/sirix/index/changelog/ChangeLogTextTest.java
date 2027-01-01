/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.changelog;

import io.sirix.exception.UnstorableTextException;
import io.sirix.index.changelog.ChangeLogSlab.Entry;
import io.sirix.index.changelog.ChangeLogSlab.Row;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The texts of the change log are kept exactly or refused, and a slab of any size has all its
 * chunks.
 */
@Verifies("FMT-237")
final class ChangeLogTextTest {

  /** The longest slab FMT-237 allows. */
  private static final int LONGEST_SLAB = Integer.MAX_VALUE - 8;

  private static final byte[] KINDS = {ChangeLogSlab.STRING, ChangeLogSlab.STRING_SET};

  /** Halves of pairs at the start, in the middle and at the end, alone and in the wrong order. */
  private static final List<String> HALVES =
      List.of("\uD83D", "\uDE00", "a\uD83D", "\uD83Da", "a\uDE00b", "\uDE00\uD83D", "?\uD83D", "\uD83D\uD83D\uDE00");

  /**
   * Four bytes each: a lone continuation, a cut sequence, an overlong form, a half of a pair, no
   * UTF-8 byte.
   */
  private static final List<String> NO_UTF8 = List.of("61806262", "6161c361", "616161c3", "c0806161", "eda08061",
      "61eda080", "ff616161", "616161fe", "f4908080");

  @Provide
  Arbitrary<Integer> slabBytes() {
    return Arbitraries.oneOf(Arbitraries.integers().between(1, 5 * ChangeLogStorage.CHUNK_BYTES),
        Arbitraries.integers().between(LONGEST_SLAB - 3 * ChangeLogStorage.CHUNK_BYTES, LONGEST_SLAB),
        Arbitraries.integers().between(1, LONGEST_SLAB));
  }

  @Property(tries = 2_000)
  void theChunksOfASlabHoldAllItsBytes(@ForAll("slabBytes") final int bytes) {
    final int chunks = ChangeLogStorage.chunks(bytes);
    final long full = chunks - 1L;
    assertEquals(bytes, full * ChangeLogStorage.CHUNK_BYTES + ChangeLogStorage.chunkBytes(bytes, chunks - 1));
    assertEquals(chunks > 1
        ? ChangeLogStorage.CHUNK_BYTES
        : bytes, ChangeLogStorage.chunkBytes(bytes, 0));
    final int last = ChangeLogStorage.chunkBytes(bytes, chunks - 1);
    assertEquals(last, Math.clamp(last, 1, ChangeLogStorage.CHUNK_BYTES));
  }

  private static Row row(final String text, final String... set) {
    final Row row = new Row(true, KINDS.length);
    row.flags[0] = ChangeLogSlab.PRESENT;
    row.flags[1] = ChangeLogSlab.PRESENT;
    row.text[0] = text;
    row.text[1] = set;
    return row;
  }

  private static ChangeLogSlab slab(final String text, final String... set) {
    return new ChangeLogSlab(1, 2, 1, KINDS, List.of(new Entry(7, new long[] {3}, null, row(text, set))));
  }

  @Provide
  Arbitrary<String> texts() {
    return Arbitraries.of("", "?", "\uFFFD", "a", "\u00e4", "\u20ac", "\uD83D\uDE00", "\u0000")
                      .list()
                      .ofMaxSize(6)
                      .map(parts -> String.join("", parts));
  }

  @Property(tries = 300)
  void aTextIsReadAsItWasWritten(@ForAll("texts") final String text, @ForAll("texts") final String member) {
    final Row read =
        Objects.requireNonNull(ChangeLogSlab.decode(slab(text, member, text).encode()).entries().getFirst().after());
    assertEquals(text, read.text[0]);
    assertArrayEquals(new String[] {member, text}, (String[]) read.text[1]);

    final byte[] key = Objects.requireNonNull(ChangeLogGroupKey.encode(row(text), KINDS, List.of(0)));
    assertEquals(text, ChangeLogGroupKey.stringAt(key, ChangeLogGroupKey.first(key)));
    assertEquals(key.length, ChangeLogGroupKey.end(key, ChangeLogGroupKey.first(key)));
  }

  @Example
  void halfAPairIsRefused() {
    for (final String half : HALVES) {
      assertThrows(UnstorableTextException.class, () -> slab(half, "a").encode());
      assertThrows(UnstorableTextException.class, () -> slab("a", "b", half).encode());
      assertThrows(UnstorableTextException.class, () -> ChangeLogGroupKey.encode(row(half), KINDS, List.of(0)));
    }
  }

  @Example
  void bytesThatAreNoTextAreRefused() {
    final String text = HexFormat.of().formatHex("wxyz".getBytes(StandardCharsets.UTF_8));
    final String slab = HexFormat.of().formatHex(slab("wxyz", "a").encode());
    final String key =
        HexFormat.of().formatHex(Objects.requireNonNull(ChangeLogGroupKey.encode(row("wxyz"), KINDS, List.of(0))));
    for (final String bytes : NO_UTF8) {
      final byte[] damagedSlab = HexFormat.of().parseHex(slab.replace(text, bytes));
      assertThrows(IllegalStateException.class, () -> ChangeLogSlab.decode(damagedSlab), bytes);
      final byte[] damagedKey = HexFormat.of().parseHex(key.replace(text, bytes));
      assertThrows(IllegalStateException.class, () -> ChangeLogGroupKey.stringAt(damagedKey, 1), bytes);
    }
    assertEquals("a\uFFFD",
        Objects.requireNonNull(ChangeLogSlab.decode(HexFormat.of().parseHex(slab.replace(text, "61efbfbd")))
                                            .entries()
                                            .getFirst()
                                            .after()).text[0]);
  }
}
