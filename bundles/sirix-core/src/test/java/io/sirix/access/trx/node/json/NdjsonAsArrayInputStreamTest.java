/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.sirix.spec.Verifies;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Lines of JSON as one array, which has a comma between two records and nowhere else (TXN-922). */
@Verifies("TXN-922")
final class NdjsonAsArrayInputStreamTest {

  @ParameterizedTest(name = "{0}, at most {1}")
  @CsvSource(delimiter = '|', ignoreLeadingAndTrailingWhitespace = true, textBlock = """
      1~2~3        | 9 | [1,2,3]
      1~2~3~       | 9 | [1,2,3]
      1~~2~ ~~3~~  | 9 | [1,2,3]
      ~~1          | 9 | [1]
      1 ~ 2        | 9 | [1,2]
      {"a": 1}~[2] | 9 | [{"a":1},[2]]
      1~2~3        | 2 | [1,2]
      1~~2~~3      | 1 | [1]
      1~2~         | 2 | [1,2]
      1~2          | 2 | [1,2]
      ~            | 9 | []
      1~~          | 1 | [1]
      1,~2         | 9 | [1,,2]
      """)
  @DisplayName("whatever the sizes of the reads")
  void linesBecomeElements(final String lines, final long limit, final String expected) throws IOException {
    final byte[] bytes = lines.replace('~', '\n').getBytes(StandardCharsets.UTF_8);
    for (int source = 1; source <= bytes.length + 1; source++) {
      for (int target = 1; target <= bytes.length + 3; target++) {
        assertEquals(expected, read(new NdjsonAsArrayInputStream(new Blocks(bytes, source), limit), target),
            source + " bytes of " + target);
      }
    }
  }

  /** A zero is no blank and no end: the reader of JSON has to see it, to refuse it. */
  @Test
  void aZeroByteIsGivenOn() throws IOException {
    final byte[] bytes = "1\n\0\n2".getBytes(StandardCharsets.UTF_8);
    for (int source = 1; source <= bytes.length; source++) {
      assertEquals("[1,\0,2]", read(new NdjsonAsArrayInputStream(new Blocks(bytes, source)), 8), source + " bytes");
    }
  }

  @Test
  @DisplayName("a source that gives nothing for once is not at its end")
  void aSourceMayPause() throws IOException {
    final byte[] bytes = "1\n2\n".getBytes(StandardCharsets.UTF_8);
    final InputStream pausing = new Blocks(bytes, 1) {
      private boolean isPause;

      @Override
      public synchronized int read(final byte[] target, final int offset, final int length) {
        isPause = !isPause;
        return isPause
            ? 0
            : super.read(target, offset, length);
      }
    };
    assertEquals("[1,2]", read(new NdjsonAsArrayInputStream(pausing), 8));
  }

  @Test
  void anEmptyInputIsAnEmptyArray() throws IOException {
    try (var in = new NdjsonAsArrayInputStream(new ByteArrayInputStream(new byte[0]))) {
      assertEquals('[', in.read());
      assertEquals(']', in.read());
      assertEquals(-1, in.read());
    }
  }

  @Test
  @DisplayName("a read gives at least one byte if its source does")
  void aReadGivesSomething() throws IOException {
    final byte[] bytes = "1\n\n2\n".getBytes(StandardCharsets.UTF_8);
    for (int source = 1; source <= bytes.length; source++) {
      try (var in = new NdjsonAsArrayInputStream(new Blocks(bytes, source))) {
        final byte[] block = new byte[8];
        int n;
        do {
          n = in.read(block, 0, block.length);
          assertNotEquals(0, n, source + " bytes");
        } while (n > 0);
      }
    }
  }

  @Test
  void aLimitWithoutARecordIsRefused() {
    final InputStream nothing = InputStream.nullInputStream();
    assertThrows(IllegalArgumentException.class, () -> new NdjsonAsArrayInputStream(nothing, 0));
  }

  /**
   * The bytes without blanks, which a reader of JSON does not see. They are taken in the middle of
   * the block, where its first and its last byte have to stay as they are.
   */
  private static String read(final InputStream in, final int blockSize) throws IOException {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    final byte[] block = new byte[blockSize + 2];
    try (in) {
      for (int n = in.read(block, 1, blockSize); n >= 0; n = in.read(block, 1, blockSize)) {
        out.write(block, 1, n);
        assertEquals(0, block[0]);
        assertEquals(0, block[blockSize + 1]);
      }
    }
    return out.toString(StandardCharsets.UTF_8).replaceAll("[ \\n]", "");
  }

  /** At most so many bytes for one read. */
  private static class Blocks extends ByteArrayInputStream {
    private final int size;

    Blocks(final byte[] bytes, final int size) {
      super(bytes);
      this.size = size;
    }

    @Override
    public synchronized int read(final byte[] target, final int offset, final int length) {
      return super.read(target, offset, Math.min(size, length));
    }
  }
}
