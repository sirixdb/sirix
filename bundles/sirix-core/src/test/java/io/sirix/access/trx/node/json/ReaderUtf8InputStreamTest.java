/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.exception.UnstorableTextException;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * TXN-921: the bytes a bulk load gets from a reader are the reader's text, however it hands it out.
 */
@Verifies("TXN-921")
class ReaderUtf8InputStreamTest {

  private static final String TEXT = "a\u00E9\u65E5\uD83D\uDE00\0?".repeat(5_000);

  /** Hands out at most {@code portion} chars, and every other time none, as a reader may. */
  private static Reader inPortions(final String text, final int portion) {
    return new Reader() {
      private int at;
      private boolean pause;

      @Override
      public int read(final char[] target, final int offset, final int length) {
        pause = !pause;
        if (pause) {
          return 0;
        }
        if (at == text.length()) {
          return -1;
        }
        final int count = Math.min(Math.min(portion, length), text.length() - at);
        text.getChars(at, at + count, target, offset);
        at += count;
        return count;
      }

      @Override
      public void close() {
        // Nothing to close.
      }
    };
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 4095, 8191, 8192, 100_000})
  void everyPortionGivesTheSameBytes(final int portion) throws IOException {
    try (InputStream stream = new ReaderUtf8InputStream(inPortions(TEXT, portion))) {
      assertEquals(TEXT, new String(stream.readAllBytes(), StandardCharsets.UTF_8));
      assertEquals(-1, stream.read());
    }
    try (InputStream stream = new ReaderUtf8InputStream(inPortions("\u00FF", portion))) {
      assertEquals(0xC3, stream.read());
      assertEquals(0xBF, stream.read());
      assertEquals(-1, stream.read());
    }
  }

  @Test
  void theRefusalNamesThePlaceOfTheHalf() {
    for (final int index : new int[] {0, 1, 8_191, 8_192, 20_000}) {
      for (final String behind : new String[] {"", "b"}) {
        final String text = "a".repeat(index) + '\uD800' + behind;
        try (InputStream stream = new ReaderUtf8InputStream(inPortions(text, 1_000))) {
          final String message = assertThrows(UnstorableTextException.class, stream::readAllBytes).getMessage();
          assertTrue(message.contains("U+D800 at index " + index + ","), message);
        } catch (final IOException failure) {
          throw new AssertionError(failure);
        }
      }
    }
  }
}
