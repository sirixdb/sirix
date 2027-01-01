/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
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

  @Test
  void anEmptyInputIsAnEmptyArray() throws IOException {
    try (var in = new NdjsonAsArrayInputStream(new ByteArrayInputStream(new byte[0]))) {
      assertEquals('[', in.read());
      assertEquals(']', in.read());
      assertEquals(-1, in.read());
    }
  }

  @Test
  void aLimitWithoutARecordIsRefused() {
    final InputStream nothing = InputStream.nullInputStream();
    assertThrows(IllegalArgumentException.class, () -> new NdjsonAsArrayInputStream(nothing, 0));
  }

  /** The bytes without blanks, which a reader of JSON does not see. */
  private static String read(final InputStream in, final int blockSize) throws IOException {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    final byte[] block = new byte[blockSize];
    try (in) {
      for (int n = in.read(block); n >= 0; n = in.read(block)) {
        out.write(block, 0, n);
      }
    }
    return out.toString(StandardCharsets.UTF_8).replaceAll("[ \\n]", "");
  }

  /** At most so many bytes for one read. */
  private static final class Blocks extends ByteArrayInputStream {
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
