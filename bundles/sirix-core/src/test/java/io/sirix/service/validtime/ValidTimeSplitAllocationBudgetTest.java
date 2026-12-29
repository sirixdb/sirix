package io.sirix.service.validtime;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** Reading the bounds of a record and planning its split allocate nothing (VTP-502, CONV-306). */
@Verifies("VTP-502")
@Isolated
final class ValidTimeSplitAllocationBudgetTest {
  private static final int RECORDS = 40_000;

  /** Start and end of four records; the portion misses the first and cuts the others. */
  private static final String[] BOUNDS =
      {"2025-01-01T00:00:00Z", "2026-03-01T00:00:00Z", "2026-01-01T00:00:00.5Z", "2026-07-01T00:00:00.123456Z",
          "2026-04-01T02:00:00+02:00", "2026-07-01T00:00:00-05:45", "2026-01-01T00:00:00Z", null};

  @Test
  void classifyingARecordAllocatesNothing() throws Exception {
    final StoredValidity record = new StoredValidity();
    final ValidTimeSplitPlanner.Plan plan = new ValidTimeSplitPlanner.Plan();
    final ValidTimeRange portion = ValidTimeRange.parse("2026-03-01T00:00:00Z", "2026-06-01T00:00:00Z");

    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
        "reading and planning a valid-time split", RECORDS, 3, (operations, plantedObjects) -> {
          long pieces = 0;
          for (int i = 0; i < operations; i++) {
            final int bound = (i & 3) << 1;
            record.read(i, BOUNDS[bound], BOUNDS[bound + 1]);
            ValidTimeSplitPlanner.plan(record.hasStart(), record.start(), record.hasEnd(), record.end(), portion, plan);
            if (plan.isAffected()) {
              pieces += 1 + (plan.hasLeading()
                  ? 1
                  : 0)
                  + (plan.hasTrailing()
                      ? 1
                      : 0);
            }
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return pieces;
        });
    for (int window = 0; window < windows.results().length; window++) {
      // Of every four records: none, three, two and three pieces.
      assertEquals(RECORDS * (1L + (window & 1)) * 8 / 4, windows.results()[window]);
    }
  }
}
