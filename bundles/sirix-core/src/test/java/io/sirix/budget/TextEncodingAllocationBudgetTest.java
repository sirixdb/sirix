/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.management.ThreadMXBean;
import io.sirix.spec.Verifies;
import io.sirix.utils.Utf8;
import java.nio.charset.StandardCharsets;
import java.util.function.Function;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * TXN-921: the refusal of half a surrogate pair is part of the encoding and allocates nothing of
 * its own. A text costs the bytes that {@link String#getBytes} costs, which wrote the {@code ?}; so
 * a check that builds an encoder, a buffer or a copy is seen.
 */
@Isolated
final class TextEncodingAllocationBudgetTest {

  private static final int CALLS = 2_000;

  private static final int WINDOWS = 9;

  /** Where each result goes, so that the compiler cannot leave out the call that is measured. */
  @SuppressWarnings("java:S1068")
  private static Object sink;

  /** The bytes of {@link #CALLS} calls; the smallest window has nothing of the JVM's own in it. */
  private static long allocated(final Function<String, Object> call, final String text) {
    final ThreadMXBean counter = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    long least = Long.MAX_VALUE;
    for (int window = 0; window < WINDOWS; window++) {
      final long before = counter.getThreadAllocatedBytes(thread);
      for (int i = 0; i < CALLS; i++) {
        sink = call.apply(text);
      }
      least = Math.min(least, counter.getThreadAllocatedBytes(thread) - before);
    }
    return least;
  }

  @ParameterizedTest
  @CsvSource({"a,2", "a,100", "a,1000", "?,16", "é,15", "é,1000", "日,8", "日,800", "😀,100", "é?,50", "日?,50"})
  @Verifies("TXN-921")
  void encodingATextAllocatesWhatItsBytesTake(final String part, final int times) {
    final String text = part.repeat(times);
    final long plain = allocated(value -> value.getBytes(StandardCharsets.UTF_8), text);
    assertTrue(plain >= (long) CALLS * text.length(), "the counter sees the encoded bytes: " + plain);
    assertEquals(plain, allocated(Utf8::encode, text));
    assertEquals(0, allocated(value -> Utf8.isExact(value)
        ? Boolean.TRUE
        : Boolean.FALSE, text));
  }
}
