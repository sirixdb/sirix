/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.diff;

import com.google.gson.JsonObject;
import com.sun.management.ThreadMXBean;
import io.sirix.access.ResourceConfiguration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.management.ManagementFactory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Allocation budget for the sidecar identity check of FMT-218. Every served diff of a revision pair
 * that still has its sidecar pays this check once, so it decodes the stored 16 digits in place
 * instead of formatting the expected id and comparing two strings.
 *
 * <p>
 * The obvious implementation — {@code encoded.equals(formatIncarnationId(expected))} — is the
 * positive control: formatting allocates, which keeps the zero bound below from being vacuous and
 * states what the shortcut buys.
 *
 * <p>
 * Measured on the fixed branch: 0 bytes over 16,384 accepted checks and 16,384 refused ones,
 * against a nonzero total for the same number of formatted expectations.
 */
@Isolated
final class JsonDiffSidecarIdentityAllocationBudgetTest {

  private static final int CHECKS = 16_384;

  /**
   * Distinct ids, so neither the decode nor the format can be folded into a constant and the zero
   * bound measures the real digit arithmetic.
   */
  private static final long[] ID_ROTATION = {0x0123456789abcdefL, 0xfedcba9876543210L, 0L, -1L};

  /** Keeps the checks from being optimized away without allocating itself. */
  private static volatile boolean sink;

  /** Forces the formatted expectation to escape, so it cannot be scalar-replaced. */
  private static volatile String formattedSink = "";

  @Test
  @DisplayName("FMT-218: the identity check allocates nothing, while formatting the expectation would")
  void theIdentityCheckAllocatesNothingWhileFormattingTheExpectationProvesTheMeasurementIsLive() {
    final var platformBean = ManagementFactory.getThreadMXBean();
    assumeTrue(platformBean instanceof ThreadMXBean);
    final ThreadMXBean bean = (ThreadMXBean) platformBean;
    assumeTrue(bean.isThreadAllocatedMemorySupported());
    if (!bean.isThreadAllocatedMemoryEnabled()) {
      bean.setThreadAllocatedMemoryEnabled(true);
    }
    final long thread = Thread.currentThread().threadId();

    final JsonObject[] documents = new JsonObject[ID_ROTATION.length];
    for (int index = 0; index < ID_ROTATION.length; index++) {
      documents[index] = new JsonObject();
      documents[index].addProperty(JsonDiffSidecar.INCARNATION_ID_FIELD,
          ResourceConfiguration.formatIncarnationId(ID_ROTATION[index]));
    }

    // Warmup and measurement share one callsite, as the other allocation budgets here do.
    long acceptedBytes = 0;
    long refusedBytes = 0;
    long formattedBytes = 0;
    for (int pass = 0; pass < 9; pass++) {
      acceptedBytes = 0;
      refusedBytes = 0;
      formattedBytes = 0;
      for (int check = 0; check < CHECKS; check++) {
        final int index = check & (ID_ROTATION.length - 1);
        acceptedBytes += checkedAllocatedBytes(bean, thread, documents[index], ID_ROTATION[index]);
        refusedBytes += checkedAllocatedBytes(bean, thread, documents[index], ID_ROTATION[index] + 1);
        formattedBytes += formattedAllocatedBytes(bean, thread, ID_ROTATION[index]);
      }
    }

    assertEquals(0, acceptedBytes, "accepting a sidecar's incarnation id must not allocate");
    assertEquals(0, refusedBytes, "refusing one must not allocate either");
    assertTrue(formattedBytes > 0,
        "formatting the expected id must allocate, otherwise the zero bounds above are vacuous");

    // The measured check must still be the correct one.
    assertTrue(JsonDiffSidecar.hasIncarnationId(documents[0], ID_ROTATION[0]));
    assertFalse(JsonDiffSidecar.hasIncarnationId(documents[0], ID_ROTATION[1]));
  }

  private static long checkedAllocatedBytes(final ThreadMXBean bean, final long thread, final JsonObject document,
      final long expected) {
    final long before = bean.getThreadAllocatedBytes(thread);
    sink ^= JsonDiffSidecar.hasIncarnationId(document, expected);
    return bean.getThreadAllocatedBytes(thread) - before;
  }

  private static long formattedAllocatedBytes(final ThreadMXBean bean, final long thread, final long expected) {
    final long before = bean.getThreadAllocatedBytes(thread);
    formattedSink = ResourceConfiguration.formatIncarnationId(expected);
    return bean.getThreadAllocatedBytes(thread) - before;
  }
}
