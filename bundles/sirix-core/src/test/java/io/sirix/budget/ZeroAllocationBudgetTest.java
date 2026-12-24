/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.spec.Verifies;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/**
 * The instrument itself (CONV-306): what it refuses, what it measures, and what it must reject. The
 * suites that use it inherit these guarantees, so each of them carries the clauses once, here.
 */
@Isolated
@Verifies("CONV-306")
final class ZeroAllocationBudgetTest {

  private static final int OPERATIONS = 4_096;
  private static volatile long sink;
  /** Where a planted one-byte array escapes to, so no compiler can remove it. */
  private static volatile Object plantedArray;

  /** A path that allocates nothing: the loop the measured suites stand in for. */
  private static long countDown(final int operations, final int plantedObjects) {
    long counted = 0;
    for (int operation = 0; operation < operations; operation++) {
      sink ^= operation;
      counted++;
      if (operation < plantedObjects) {
        ZeroAllocationBudget.plant();
      }
    }
    return counted;
  }

  @Test
  void topTierDetectionRejectsDefaultAndUntieredJvms() {
    assertTrue(ZeroAllocationBudget.hasTopTierCompiler(true, ZeroAllocationBudget.TOP_COMPILATION_TIER),
        "HotSpot's default stops at the top tier");
    assertFalse(ZeroAllocationBudget.hasTopTierCompiler(true, ZeroAllocationBudget.TOP_COMPILATION_TIER - 1),
        "the profiling tier is not the top tier");
    assertFalse(ZeroAllocationBudget.hasTopTierCompiler(true, 1), "a no-top-tier lane stops at the first tier");
    assertTrue(ZeroAllocationBudget.hasTopTierCompiler(false, 1),
        "without tiered compilation the stop level is ignored");
  }

  @Test
  void theNoTopTierLaneIsTheOneThisSuiteRunsIn() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    assertThrows(AssertionError.class, () -> ZeroAllocationBudget.checkLane(Lane.DRAINED_TOP_TIER),
        "a drained top-tier lane must refuse a JVM that has no top tier");
  }

  @Test
  void readinessRequiresSuccessfulNormalEntryCompilationAndAQuiescentRound() {
    // CONV-306 clause 1: the platform's completion events are the input, readiness is the output.
    final ZeroAllocationBudget.CompilationProgress progress = new ZeroAllocationBudget.CompilationProgress();
    final String entry = "the measured workload";
    assertFalse(progress.ready(entry), "a cold entry has no compilation evidence");
    progress.completed(entry, "run(II)J", 3, true, false, true);
    progress.completed(entry, "run(II)J", 4, false, false, true);
    progress.completed(entry, "run(II)J", 4, true, true, true);
    progress.completed(entry, "prepare(I)V", 4, true, false, true);
    progress.beginRound();
    assertFalse(progress.ready(entry),
        "C1, failed compilation, OSR and another method do not establish the workload entry");
    progress.completed(entry, "run(II)J", 4, true, false, true);
    assertFalse(progress.ready(entry), "the round that compiles the entry is not quiescent");
    progress.beginRound();
    assertTrue(progress.ready(entry), "a later round without further compilation establishes readiness");
    assertFalse(progress.ready("another workload"), "an unrelated entry cannot borrow compilation evidence");
    progress.completed("the allocation counter", "isEnabled()Z", 4, true, false, true);
    assertFalse(progress.ready(entry), "quiescence includes compilation outside the workload class");
    progress.beginRound();
    assertTrue(progress.ready(entry), "previously observed entries remain known in later warm-ups");
  }

  @Test
  void theBudgetRequiresZeroInBothWindowsAndAcceptsNoAllowance() {
    ZeroAllocationBudget.assertZeroInBothWindows("the control path", 0, 0);
    assertThrows(AssertionError.class, () -> ZeroAllocationBudget.assertZeroInBothWindows("the control path", 1, 0));
    assertThrows(AssertionError.class, () -> ZeroAllocationBudget.assertZeroInBothWindows("the control path", 0, 1));
    assertThrows(AssertionError.class, () -> ZeroAllocationBudget.assertZeroInBothWindows("the control path", 24, 24),
        "an equal non-zero figure in both sizes is still not zero");
  }

  @Test
  void anAllocationFreePathPassesAtBothSizesWithItsControls() throws Exception {
    final List<Integer> sizes = new ArrayList<>();
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "the counting path",
        OPERATIONS, 3, new ZeroAllocationBudget.Workload() {
          @Override
          public long run(final int operations, final int plantedObjects) {
            return countDown(operations, plantedObjects);
          }

          @Override
          public void verify(final int operations, final long result) {
            sizes.add(operations);
            assertEquals(operations, result, "every unit of the window must run");
          }
        });
    assertEquals(6, windows.bytes().length, "three pairs are six measured windows");
    for (int window = 0; window < windows.bytes().length; window++) {
      assertEquals(0, windows.bytes()[window]);
      assertEquals(OPERATIONS * (1 + (window & 1)), windows.results()[window]);
    }
    assertEquals(
        List.of(OPERATIONS, 2 * OPERATIONS, OPERATIONS, 2 * OPERATIONS, OPERATIONS, 2 * OPERATIONS, 2 * OPERATIONS,
            OPERATIONS, 2 * OPERATIONS),
        sizes, "CONV-306 clause 4: the windows alternate N and 2N, and so do the per-operation controls");
  }

  @Test
  void oneByteInAnySingleMeasuredWindowFailsTheBudget() {
    final int windows = 6;
    for (int target = 0; target < windows; target++) {
      final int failing = target;
      final int[] runs = {0};
      final AssertionError error =
          assertThrows(AssertionError.class, () -> ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
              "the planted path", OPERATIONS, 3, (operations, plantedObjects) -> {
                if (runs[0]++ == ZeroAllocationBudget.NO_TOP_TIER_WARMUP_ROUNDS + failing) {
                  plantedArray = new byte[1];
                }
                return countDown(operations, plantedObjects);
              }), "CONV-306 clause 3: window " + failing + " is measured, so it must be asserted");
      assertTrue(error.getMessage().contains("the planted path must allocate nothing"), error.getMessage());
    }
  }

  @Test
  void aControlThatAllocatesMoreThanItsOneObjectIsRejected() {
    // Clause 5 is an isolation claim, not only a non-zero one: the single-object control's figure is
    // what proves the counter sees one object, so a control that also allocates something else, or
    // plants something bigger than a minimal object, measures nothing about the counter.
    final AssertionError error =
        assertThrows(AssertionError.class, () -> ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
            "the wasteful path", OPERATIONS, 1, (operations, plantedObjects) -> {
              final long counted = countDown(operations, plantedObjects);
              if (plantedObjects > 0) {
                plantedArray = new byte[64];
              }
              return counted;
            }), "CONV-306 clause 5: a control that allocates beyond its one object proves nothing about the counter");
    assertTrue(error.getMessage().contains("must be all its 2N window of the wasteful path allocates"),
        error.getMessage());
  }

  @Test
  void aControlThatPlantsNothingOrTooMuchIsRejected() {
    assertThrows(AssertionError.class,
        () -> ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "the mute path", OPERATIONS, 1,
            (operations, plantedObjects) -> countDown(operations, 0)),
        "CONV-306 clause 5: a control that plants nothing measures nothing");
    assertThrows(AssertionError.class,
        () -> ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "the loud path", OPERATIONS, 1,
            (operations, plantedObjects) -> countDown(operations, 2 * plantedObjects)),
        "CONV-306 clause 5: two objects are more than one minimal object");
  }
}
