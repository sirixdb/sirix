package io.sirix.service.json.serialize;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** REST-303/305/309: a diff value has the plain read's JSON escaping, without per-value scratch. */
@Isolated
final class DiffReadWireAllocationBudgetTest {
  private static final String[] VALUES = {"plain", "a\"b\\c/d\b\f\n\r\t\u0000\u001F", "\u007F\u0080\u009F\u00A0\u00BF",
      "\u2000\u2030\u20FF\u2100\u2FFF", "é€中😀/\u2028", "plain".repeat(32), "é€中😀".repeat(32),
      "a\"b\\c/d\n\u2028".repeat(32)};
  private static final byte[][] UTF8 = new byte[VALUES.length][];

  static {
    for (int i = 0; i < VALUES.length; i++) {
      UTF8[i] = VALUES[i].getBytes(StandardCharsets.UTF_8);
    }
  }

  @Test
  void diffStringsUseThePlainReadEscapingContract() throws IOException {
    final var output = new ByteArrayOutputStream();
    final var writer = new DiffReadJsonWriter(output, false);
    final var expected = new StringBuilder("[");
    writer.array();
    for (int i = 0; i < VALUES.length; i++) {
      if (i != 0) {
        expected.append(',');
      }
      expected.append('"').append(StringValue.escape(VALUES[i])).append('"');
      writer.string(UTF8[i]);
    }
    writer.endArray();
    writer.flush();
    assertEquals(expected.append(']').toString(), output.toString(StandardCharsets.UTF_8));
  }

  @Test
  void repeatedEscapedUtf8ValuesAllocateNoScratchBeyondOutput() throws Exception {
    final var target = new CountingOutput();
    final var writer = new DiffReadJsonWriter(target, false);
    writer.array();
    final var windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "diff UTF-8 value output", 16_384,
        3, (operations, plantedObjects) -> {
          final long before = target.count;
          for (int i = 0; i < operations; i++) {
            writer.string(UTF8[i % UTF8.length]);
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          writer.flush();
          return target.count - before;
        });
    writer.endArray();
    writer.flush();
    for (int i = 0; i < windows.results().length; i++) {
      assertTrue(windows.results()[i] > 0, "each measured window must emit real bytes");
    }
    assertTrue(target.sum != 0, "the measured writer must emit nonzero bytes");
  }

  private static final class CountingOutput extends OutputStream {
    private long count;
    private long sum;

    @Override
    public void write(final int value) {
      count++;
      sum += value & 0xff;
    }

    @Override
    public void write(final byte[] values, final int offset, final int length) {
      count += length;
      for (int i = offset; i < offset + length; i++) {
        sum += values[i] & 0xff;
      }
    }
  }
}
