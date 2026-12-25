package io.sirix.budget;

import io.sirix.access.CommitsInProgress;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * TXN-617 clause 1: a commit that announces itself and withdraws allocates nothing for it. Measured
 * as an exact-zero budget on {@link ZeroAllocationBudget} (CONV-306).
 */
@Isolated
@Verifies("TXN-617")
final class CommitsInProgressAllocationBudgetTest {
  private static final int COMMITS = 16_384;

  @Test
  void announcingAndWithdrawingACommitAllocatesNothing() throws Exception {
    final CommitsInProgress commits = new CommitsInProgress();
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
        "announcement and withdrawal of a commit", COMMITS, 3, (operations, plantedObjects) -> {
          long withdrawn = 0;
          for (int operation = 0; operation < operations; operation++) {
            commits.release(commits.announce());
            withdrawn++;
            if (operation < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return withdrawn;
        });
    for (int window = 0; window < windows.results().length; window++) {
      assertEquals(COMMITS * (1L + (window & 1)), windows.results()[window], "every commit of the window must run");
    }
  }
}
