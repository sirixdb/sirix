package io.sirix.service.json.serialize;

import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** REST-303/305/309: a diff value has the plain read's JSON escaping, without per-value scratch. */
@Isolated
final class DiffReadWireAllocationBudgetTest {
  private static final String[] VALUES = {"plain", "a\"b\\c/d\b\f\n\r\t\u0000\u001F", "\u007F\u0080\u009F\u00A0\u00BF",
      "\u2000\u2030\u20FF\u2100\u2FFF", "é€中😀/\u2028"};
  private static final byte[][] UTF8 = new byte[VALUES.length][];
  private static volatile String allocationWitness;
  private static volatile long byteWitness;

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
  void repeatedEscapedUtf8ValuesAllocateNoScratchBeyondOutput() throws IOException {
    final var platform = ManagementFactory.getThreadMXBean();
    assumeTrue(platform instanceof ThreadMXBean);
    final var bean = (ThreadMXBean) platform;
    assumeTrue(bean.isThreadAllocatedMemorySupported());
    if (!bean.isThreadAllocatedMemoryEnabled()) {
      bean.setThreadAllocatedMemoryEnabled(true);
    }
    final long thread = Thread.currentThread().threadId();
    final var target = new CountingOutput();
    final var writer = new DiffReadJsonWriter(target, false);
    writer.array();
    long actual = 0;
    long witness = 0;
    // Warm the same call sites that the measurement uses; the output target has no growth.
    for (int pass = 0; pass < 9; pass++) {
      actual = 0;
      witness = 0;
      for (int i = 0; i < 16_384; i++) {
        final byte[] bytes = UTF8[i % UTF8.length];
        final long before = bean.getThreadAllocatedBytes(thread);
        writer.string(bytes);
        actual += bean.getThreadAllocatedBytes(thread) - before;
        final long control = bean.getThreadAllocatedBytes(thread);
        allocationWitness = StringValue.escape(new String(bytes, StandardCharsets.UTF_8));
        witness += bean.getThreadAllocatedBytes(thread) - control;
      }
    }
    writer.endArray();
    writer.flush();
    byteWitness = target.sum;
    assertTrue(target.count > 0 && byteWitness != 0, "the measured writer must emit real bytes");
    assertTrue(witness > 0, "materializing an escaped String must allocate");
    assertEquals(0, actual, "one more escaped diff value must not allocate scratch");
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
