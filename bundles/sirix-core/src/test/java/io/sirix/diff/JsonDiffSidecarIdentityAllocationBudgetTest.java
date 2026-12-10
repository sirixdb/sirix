/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.diff;

import com.google.gson.JsonObject;
import com.sun.management.ThreadMXBean;
import io.sirix.access.ResourceConfiguration;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Allocation budget for the sidecar identity check of FMT-218. Every served diff of a revision pair
 * that still has its sidecar pays this check once, so it decodes the stored 16 digits in place
 * instead of formatting the expected id and comparing two strings. Measured as an exact-zero budget
 * on {@link ZeroAllocationBudget} (CONV-306).
 *
 * <p>
 * The obvious implementation — {@code encoded.equals(formatIncarnationId(expected))} — is the
 * domain positive control: formatting allocates, which keeps the zero bound below from being
 * vacuous and states what the shortcut buys.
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
  void theIdentityCheckAllocatesNothingWhileFormattingTheExpectationProvesTheMeasurementIsLive() throws Exception {
    final JsonObject[] documents = new JsonObject[ID_ROTATION.length];
    for (int index = 0; index < ID_ROTATION.length; index++) {
      documents[index] = new JsonObject();
      documents[index].addProperty(JsonDiffSidecar.INCARNATION_ID_FIELD,
          ResourceConfiguration.formatIncarnationId(ID_ROTATION[index]));
    }

    // One window accepts and refuses an id per operation: both verdicts share the measured path.
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
        "the sidecar incarnation-id check", CHECKS, 3, (operations, plantedObjects) -> {
          long checked = 0;
          for (int check = 0; check < operations; check++) {
            final int index = check & (ID_ROTATION.length - 1);
            sink ^= JsonDiffSidecar.hasIncarnationId(documents[index], ID_ROTATION[index]);
            sink ^= JsonDiffSidecar.hasIncarnationId(documents[index], ID_ROTATION[index] + 1);
            checked++;
            if (check < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return checked;
        });
    for (int window = 0; window < windows.results().length; window++) {
      assertEquals(CHECKS * (1L + (window & 1)), windows.results()[window],
          "every accepted and refused check of the window must run");
    }

    // The domain control, on the same counter: formatting the expectation allocates its string.
    final ThreadMXBean bean = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    for (int check = 0; check < CHECKS; check++) {
      formattedSink = ResourceConfiguration.formatIncarnationId(ID_ROTATION[check & (ID_ROTATION.length - 1)]);
    }
    final long before = bean.getThreadAllocatedBytes(thread);
    for (int check = 0; check < CHECKS; check++) {
      formattedSink = ResourceConfiguration.formatIncarnationId(ID_ROTATION[check & (ID_ROTATION.length - 1)]);
    }
    final long formattedBytes = bean.getThreadAllocatedBytes(thread) - before;
    assertTrue(formattedBytes > 0,
        "formatting the expected id must allocate, otherwise the zero bounds above are vacuous");

    // The measured check must still be the correct one.
    assertTrue(JsonDiffSidecar.hasIncarnationId(documents[0], ID_ROTATION[0]));
    assertFalse(JsonDiffSidecar.hasIncarnationId(documents[0], ID_ROTATION[1]));
  }
}
