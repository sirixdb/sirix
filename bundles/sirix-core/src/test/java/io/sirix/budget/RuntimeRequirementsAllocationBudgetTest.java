package io.sirix.budget;

import io.sirix.access.RuntimeRequirements;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** JAPI-115: the option check of a later call allocates nothing (CONV-306). */
@Isolated
@Verifies(value = "JAPI-115", kind = "budget")
final class RuntimeRequirementsAllocationBudgetTest {

  private static final int CALLS = 16_384;

  @Test
  void aRepeatedCheckAllocatesNothing() throws Exception {
    ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "JVM option check", CALLS, 3,
        (operations, plantedObjects) -> {
          for (int i = 0; i < operations; i++) {
            RuntimeRequirements.check();
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return operations;
        });
  }
}
