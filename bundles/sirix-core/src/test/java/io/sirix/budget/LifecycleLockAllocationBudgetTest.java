package io.sirix.budget;

import io.sirix.access.trx.node.TransactionExecutionLock;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CONV-301 / campaign round 097: the uncontended commit/close admission primitive allocates
 * nothing. Measured as an exact-zero budget on {@link ZeroAllocationBudget} (CONV-306).
 */
@Isolated
final class LifecycleLockAllocationBudgetTest {
  private static final int ADMISSIONS = 16_384;

  @Test
  void uncontendedExecutionAndCloseAdmissionAllocateNothing() throws Exception {
    final TransactionExecutionLock lock = new TransactionExecutionLock();
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
        "uncontended lifecycle admission", ADMISSIONS, 3, (operations, plantedObjects) -> {
          long admitted = 0;
          for (int operation = 0; operation < operations; operation++) {
            lock.assertCanClose();
            lock.lock();
            lock.unlock();
            admitted++;
            if (operation < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return admitted;
        });
    for (int window = 0; window < windows.results().length; window++) {
      assertEquals(ADMISSIONS * (1L + (window & 1)), windows.results()[window],
          "every admission of the window must be taken");
    }
    assertFalse(lock.isHeldByCurrentThread(), "the measured admissions must leave the lock free");
    lock.lock();
    try {
      assertTrue(lock.isHeldByCurrentThread());
      assertThrows(IllegalStateException.class, lock::assertCanClose, "TXN-804: reject execution reentry");
    } finally {
      lock.unlock();
    }
  }
}
