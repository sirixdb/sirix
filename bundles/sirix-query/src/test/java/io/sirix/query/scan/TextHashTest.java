/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** FMT-279 rule 3: a count of different texts must not depend on where a page has a text, nor on what stands beside it. */
@Verifies("FMT-279")
final class TextHashTest {

  private static final int LONGEST = 70;

  @Test
  void aTextHasOneNumberWhereverItStands() {
    final Random random = new Random(3);
    try (Arena arena = Arena.ofConfined()) {
      for (int length = 0; length <= LONGEST; length++) {
        final byte[] text = new byte[length];
        random.nextBytes(text);
        final long expected = TextHash.of(text, 0, length);
        for (int before = 0; before < 9; before++) {
          // The array and the memory end with the text, so a read behind it fails.
          final byte[] larger = new byte[before + length];
          random.nextBytes(larger);
          System.arraycopy(text, 0, larger, before, length);
          assertEquals(expected, TextHash.of(larger, before, length));
          final MemorySegment memory = arena.allocate(before + length);
          MemorySegment.copy(larger, 0, memory, ValueLayout.JAVA_BYTE, 0, larger.length);
          assertEquals(expected, TextHash.of(memory, before, length));
        }
        final byte[] followed = Arrays.copyOf(text, length + 9);
        random.nextBytes(followed);
        System.arraycopy(text, 0, followed, 0, length);
        assertEquals(expected, TextHash.of(followed, 0, length));
      }
    }
  }

  @Test
  void textsOfOneByteRepeatedDifferByTheirLength() {
    for (final byte each : new byte[] {0, 1, ' ', 'a', -1}) {
      final LongOpenHashSet numbers = new LongOpenHashSet();
      final byte[] text = new byte[LONGEST];
      Arrays.fill(text, each);
      for (int length = 0; length <= LONGEST; length++) {
        assertTrue(numbers.add(TextHash.of(text, 0, length)), "length " + length + " of byte " + each);
      }
    }
  }

  @Test
  void everyBitOfATextCounts() {
    final Random random = new Random(4);
    for (int length = 1; length <= LONGEST; length++) {
      final byte[] text = new byte[length];
      random.nextBytes(text);
      final LongOpenHashSet numbers = new LongOpenHashSet();
      numbers.add(TextHash.of(text, 0, length));
      for (int bit = 0; bit < 8 * length; bit++) {
        text[bit >>> 3] ^= (byte) (1 << (bit & 7));
        assertTrue(numbers.add(TextHash.of(text, 0, length)), "bit " + bit + " of " + length + " bytes");
        text[bit >>> 3] ^= (byte) (1 << (bit & 7));
      }
    }
  }

  /** A difference must not be undone by one in the bytes behind it. */
  @Test
  void noTwoBitsOfATextUndoEachOther() {
    final Random random = new Random(5);
    for (final int length : new int[] {3, 7, 8, 12, 16, 21, 24}) {
      final byte[] text = new byte[length];
      random.nextBytes(text);
      final LongOpenHashSet numbers = new LongOpenHashSet();
      for (int first = 0; first < 8 * length; first++) {
        text[first >>> 3] ^= (byte) (1 << (first & 7));
        for (int second = first + 1; second < 8 * length; second++) {
          text[second >>> 3] ^= (byte) (1 << (second & 7));
          assertTrue(numbers.add(TextHash.of(text, 0, length)), "bits " + first + " and " + second + " of " + length + " bytes");
          text[second >>> 3] ^= (byte) (1 << (second & 7));
        }
        text[first >>> 3] ^= (byte) (1 << (first & 7));
      }
    }
  }

  @Test
  void aMillionTextsThatAreAlikeHaveAMillionNumbers() {
    for (final String front : new String[] {"", "a", "http://example.org/item?id="}) {
      for (final String behind : new String[] {"", "/details.html"}) {
        final LongOpenHashSet numbers = new LongOpenHashSet(1_000_000);
        for (int i = 0; i < 1_000_000; i++) {
          final byte[] text = (front + i + behind).getBytes(StandardCharsets.UTF_8);
          numbers.add(TextHash.of(text, 0, text.length));
        }
        assertEquals(1_000_000, numbers.size(), front + "…" + behind);
      }
    }
  }
}
