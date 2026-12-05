/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sun.management.HotSpotDiagnosticMXBean;
import com.sun.management.ThreadMXBean;
import java.lang.management.ManagementFactory;

/**
 * The instrument every exact-zero allocation budget in this repository is measured on, and the only
 * place its measurement contract lives: CONV-306. A suite hands one measured path to
 * {@link #assertAllocatesNothing}, which refuses a JVM the lane does not describe, warms the path
 * up without reading the counter, then measures N and 2N windows and requires every one of them to
 * read zero, with a single-object and a per-operation control on the same instrument.
 *
 * <p>
 * The reason a lane exists at all: before HotSpot queues a C2 or JVMCI compilation, the thread that
 * requests it resolves every string constant of the class that declares the method, which allocates
 * a {@code String} and its byte array for each constant not yet interned. That allocation lands on
 * the measuring thread, and the request is made when a counter overflows, so without a lane its
 * position among the measured windows follows compiler load and timing. Both lanes remove it:
 * {@link Lane#NO_TOP_TIER} has no compiler that resolves constants, and
 * {@link Lane#DRAINED_TOP_TIER} makes every request of the measured path before the first window
 * opens, and blocks until it is done.
 */
public final class ZeroAllocationBudget {

  /** HotSpot's top compilation tier: C2, or the JVMCI compiler in its place. */
  static final int TOP_COMPILATION_TIER = 4;

  /** A minimal object uses at most 16 bytes with the 64-bit HotSpot header layouts in use. */
  public static final long LARGEST_MINIMAL_OBJECT_BYTES = 16;

  /** Warm-up rounds without a top tier: enough for the helper to resolve what it resolves once. */
  static final int NO_TOP_TIER_WARMUP_ROUNDS = 2;

  /**
   * Warm-up units a drained lane runs per unit of the live tier threshold. Tiered thresholds also
   * rise with the length of the compile queue, so warming up to the bare threshold would leave the
   * request at the edge of the first window.
   */
  static final int DRAIN_SAFETY_FACTOR = 3;

  /** Most warm-up operations a drained lane may ask for before the suite refuses the JVM instead. */
  static final long MAX_WARMUP_OPERATIONS = 16_000_000;

  /**
   * Keeps a planted object escaping, so the compiler cannot scalar-replace a control's allocation.
   */
  private static volatile Object sink;

  /** How many objects the controls have planted, so a window can be held to the plants it made. */
  private static volatile long planted;

  private ZeroAllocationBudget() {}

  /** How the measuring JVM keeps a compile request out of a measured window (CONV-306 clause 1). */
  public enum Lane {
    /**
     * No top compilation tier. The counter then reads allocation as the code writes it, without the
     * share escape analysis removes in one compilation and not in the next, and no compile request
     * resolves string constants. The default: every exact-zero budget belongs here unless its own
     * contract, or another budget measured in the same JVM, holds only in top-tier code.
     */
    NO_TOP_TIER,
    /**
     * A top tier whose compile requests for the measured path are all made, and completed, during the
     * warm-up. Only for a path whose zero holds only in top-tier code, such as one whose vectors or
     * scalar replacement the top tier provides. The lane must disable background compilation, and the
     * warm-up is sized from the JVM's live tier thresholds.
     */
    DRAINED_TOP_TIER
  }

  /** One measured path: what a window runs, and what it needs before and after one. */
  @FunctionalInterface
  public interface Workload {
    /**
     * Runs exactly {@code operations} units of the measured path. Each of the first
     * {@code plantedObjects} units, and nothing else, must also call {@link #plant()} once; a measured
     * window and a control must otherwise execute the same bytecodes.
     *
     * @return a figure the caller checks, such as how many units published a result
     */
    long run(int operations, int plantedObjects) throws Exception;

    /** Prepares the state one window of {@code operations} units needs; outside the window. */
    default void prepare(final int operations) throws Exception {}

    /** Checks what one window did, with its result; outside the window. */
    default void verify(final int operations, final long result) throws Exception {}
  }

  /** What the measured windows of one path returned, N first, then 2N, pair by pair. */
  public record Windows(long[] results, long[] bytes) {
  }

  /** Publishes one escaping object: a control's only difference from a measured run. */
  public static void plant() {
    planted++;
    sink = new Object();
  }

  /**
   * CONV-306 on one measured path.
   *
   * @param lane how this JVM keeps a compile request out of a window (clauses 1 and 2)
   * @param what the path, for the failure messages and the printed figures
   * @param operations N, the smaller of the two measured sizes (clause 4)
   * @param pairs how many N/2N window pairs to measure and assert (clause 3)
   * @param workload the measured path, which also plants the controls' allocation (clause 5)
   * @return every measured window's result and allocated bytes, N first, then 2N, pair by pair
   */
  public static Windows assertAllocatesNothing(final Lane lane, final String what, final int operations,
      final int pairs, final Workload workload) throws Exception {
    assertTrue(operations > 0, "a measured size must be positive");
    assertTrue(pairs > 0, "CONV-306 clause 3: a budget must measure at least one N/2N pair");
    final int rounds = warmupRounds(lane, operations);
    final ThreadMXBean bean = counter();
    final long thread = Thread.currentThread().threadId();
    final long invocations;
    if (lane == Lane.DRAINED_TOP_TIER) {
      // The counter wrapper's declaring class also resolves strings on its first top-tier request.
      // Drain its status query without reading (and discarding) an allocation measurement.
      final HotSpotDiagnosticMXBean vm = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
      invocations = Long.parseLong(option(vm, "Tier4InvocationThreshold")) * DRAIN_SAFETY_FACTOR;
      final long warmupOperations = 6L * rounds * operations + 2 * invocations;
      assertTrue(warmupOperations <= MAX_WARMUP_OPERATIONS,
          "CONV-306 clause 1: draining all helper entries and control modes would take " + warmupOperations
              + " warm-up operations, over the " + MAX_WARMUP_OPERATIONS + " this budget allows");
      boolean enabled = true;
      for (long invocation = 0; invocation < invocations; invocation++) {
        enabled &= bean.isThreadAllocatedMemoryEnabled();
      }
      assertTrue(enabled, "the allocation counter must remain enabled during initialization");
    } else {
      invocations = 0;
    }

    // CONV-306 clause 3: the declared warm-up runs the measured helper itself, and nothing reads the
    // counter. In a drained lane it is also what makes the top-tier compile requests.
    for (int round = 0; round < rounds; round++) {
      workload.prepare(2 * operations);
      workload.run(2 * operations, 0);
      if (lane == Lane.DRAINED_TOP_TIER) {
        workload.prepare(2 * operations);
        workload.run(2 * operations, 1);
        workload.prepare(2 * operations);
        workload.run(2 * operations, 2 * operations);
      }
    }
    // Back edges can compile an OSR entry without compiling the helper's normal entry. Exercise
    // both branches before measurement so the first control does not invalidate zero-only code.
    for (long invocation = 0; invocation < invocations; invocation++) {
      workload.prepare(1);
      workload.run(1, 1);
      workload.prepare(1);
      workload.run(1, 0);
    }

    final long[] results = new long[2 * pairs];
    final long[] bytes = new long[2 * pairs];
    for (int window = 0; window < bytes.length; window++) {
      final int units = operations * (1 + (window & 1));
      workload.prepare(units);
      final long before = bean.getThreadAllocatedBytes(thread);
      final long plantedBefore = planted;
      results[window] = workload.run(units, 0);
      bytes[window] = bean.getThreadAllocatedBytes(thread) - before;
      assertEquals(plantedBefore, planted, "a measured window of " + what + " must plant nothing");
      workload.verify(units, results[window]);
      System.out.println("ZERO_ALLOCATION " + what + " lane=" + lane + " window=" + window + " operations=" + units
          + " bytes=" + bytes[window]);
    }

    // CONV-306 clause 5, on the same instrument and through the same helper: one escaping object in a
    // whole 2N window, then one per operation at both sizes.
    final long singleObjectBytes = controlBytes(bean, thread, workload, 2 * operations, 1);
    final long perOperationBytesN = controlBytes(bean, thread, workload, operations, operations);
    final long perOperationBytes2N = controlBytes(bean, thread, workload, 2 * operations, 2 * operations);
    System.out.println("ZERO_ALLOCATION " + what + " lane=" + lane + " control single-object=" + singleObjectBytes
        + " per-operation N=" + perOperationBytesN + " 2N=" + perOperationBytes2N);

    for (int pair = 0; pair < pairs; pair++) {
      assertZeroInBothWindows(what, bytes[2 * pair], bytes[2 * pair + 1]);
    }
    assertNotNull(sink, "a control must publish its object, or it plants nothing");
    assertTrue(singleObjectBytes > 0,
        "CONV-306 clause 5: one escaping object in a whole 2N window of " + what + " must be counted");
    assertTrue(singleObjectBytes <= LARGEST_MINIMAL_OBJECT_BYTES,
        "CONV-306 clause 5: one escaping object must be all its 2N window of " + what + " allocates, but it read "
            + singleObjectBytes + " bytes");
    assertThrows(AssertionError.class, () -> assertZeroInBothWindows(what, 0, singleObjectBytes),
        "CONV-306 clause 5: the budget must reject one escaping object");
    assertTrue(perOperationBytes2N - perOperationBytesN >= operations,
        "CONV-306 clause 5: one escaping object per operation of " + what + " must add at least " + operations
            + " bytes from N to 2N, but it added " + (perOperationBytes2N - perOperationBytesN));
    assertThrows(AssertionError.class, () -> assertZeroInBothWindows(what, perOperationBytesN, perOperationBytes2N),
        "CONV-306 clause 5: the budget must reject an allocation per operation");
    return new Windows(results, bytes);
  }

  /**
   * The budget itself (CONV-306 clause 6): zero at N and zero at 2N, with no allowance and nothing
   * accepted because both sizes read the same.
   */
  public static void assertZeroInBothWindows(final String what, final long bytesN, final long bytes2N) {
    assertEquals(0, bytesN, what + " must allocate nothing at N operations");
    assertEquals(0, bytes2N, what + " must allocate nothing at 2N operations");
  }

  /** The thread allocation counter, enabled; a VM without one cannot measure these budgets. */
  public static ThreadMXBean counter() {
    final var platform = ManagementFactory.getThreadMXBean();
    assumeTrue(platform instanceof ThreadMXBean, "this VM has no thread allocation accounting");
    final ThreadMXBean bean = (ThreadMXBean) platform;
    assumeTrue(bean.isThreadAllocatedMemorySupported(), "this VM has no thread allocation accounting");
    if (!bean.isThreadAllocatedMemoryEnabled()) {
      bean.setThreadAllocatedMemoryEnabled(true);
    }
    return bean;
  }

  private static long controlBytes(final ThreadMXBean bean, final long thread, final Workload workload,
      final int operations, final int plantedObjects) throws Exception {
    workload.prepare(operations);
    final long plantedBefore = planted;
    final long before = bean.getThreadAllocatedBytes(thread);
    final long result = workload.run(operations, plantedObjects);
    final long bytes = bean.getThreadAllocatedBytes(thread) - before;
    assertEquals(plantedObjects, planted - plantedBefore,
        "a control must plant exactly the objects it is asked for, once per operation from the first");
    workload.verify(operations, result);
    return bytes;
  }

  /**
   * CONV-306 clauses 1 and 2: refuse a JVM this lane does not describe, and say how many warm-up
   * rounds of 2N operations the lane needs before the first window.
   */
  static int warmupRounds(final Lane lane, final int operations) {
    final HotSpotDiagnosticMXBean vm = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
    final String tiered = option(vm, "TieredCompilation");
    final String stopAtLevel = option(vm, "TieredStopAtLevel");
    final boolean topTier = hasTopTierCompiler(Boolean.parseBoolean(tiered), Integer.parseInt(stopAtLevel));
    if (lane == Lane.NO_TOP_TIER) {
      assertFalse(topTier,
          "CONV-306 clause 1: an exact-zero allocation budget must run without a top-tier compiler; this JVM has"
              + " TieredCompilation=" + tiered + " and TieredStopAtLevel=" + stopAtLevel
              + ". Run the suite's own verification task, or pass -XX:TieredStopAtLevel=1.");
      return NO_TOP_TIER_WARMUP_ROUNDS;
    }
    assertTrue(topTier,
        "CONV-306 clause 1: a drained top-tier lane is for a zero that holds only in top-tier code,"
            + " so it must have a top tier; this JVM has TieredCompilation=" + tiered + " and TieredStopAtLevel="
            + stopAtLevel);
    assertTrue(Boolean.parseBoolean(tiered),
        "CONV-306 clause 1: a drained top-tier lane keeps tiered compilation, whose thresholds size its warm-up");
    final String background = option(vm, "BackgroundCompilation");
    assertFalse(Boolean.parseBoolean(background),
        "CONV-306 clause 1: a drained top-tier lane must compile in the requesting call (-Xbatch), or a request made"
            + " in the warm-up is still running when the first window opens");
    // The live values already carry CompileThresholdScaling: HotSpot scales these flags at startup.
    final long threshold = Math.max(Long.parseLong(option(vm, "Tier4InvocationThreshold")),
        Long.parseLong(option(vm, "Tier4BackEdgeThreshold")));
    final long units = threshold * DRAIN_SAFETY_FACTOR;
    assertTrue(units <= MAX_WARMUP_OPERATIONS,
        "CONV-306 clause 1: draining this JVM's top tier would take " + units + " warm-up operations, over the "
            + MAX_WARMUP_OPERATIONS + " this budget allows; its top-tier threshold is " + threshold);
    return (int) Math.max(1, (units + 2L * operations - 1) / (2L * operations));
  }

  /**
   * True when this JVM compiles at the top tier, where a compile request resolves string constants.
   */
  static boolean hasTopTierCompiler(final boolean tieredCompilation, final int stopAtLevel) {
    return !tieredCompilation || stopAtLevel >= TOP_COMPILATION_TIER;
  }

  private static String option(final HotSpotDiagnosticMXBean vm, final String name) {
    return vm.getVMOption(name).getValue();
  }
}
