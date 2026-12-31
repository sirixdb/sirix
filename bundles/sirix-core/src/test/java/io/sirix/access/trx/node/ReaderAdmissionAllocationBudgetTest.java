package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.InternalResourceSession.RevisionRemoval;
import io.sirix.access.trx.node.TruncationFence.Admission;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What TXN-404 adds to the opening of a reader, admission before and confirmation after the
 * registration, allocates nothing: neither without a truncation nor below the target of a running
 * one.
 */
@Isolated
@Verifies("TXN-404")
final class ReaderAdmissionAllocationBudgetTest {
  private static final int OPENS = 16_384;

  @Test
  void admittingAReaderAllocatesNothing(@TempDir final Path directory) throws Exception {
    final Path path = directory.resolve("database");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder("resource").build()));
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        final TruncationFence fence = new TruncationFence((AbstractResourceSession<?, ?>) session);
        assertAdmissionAllocatesNothing(fence, "reader admission without a truncation");
        try (RevisionRemoval _ = fence.beginRemoval(3)) {
          assertAdmissionAllocatesNothing(fence, "admission of a retained revision during a removal");
        }
      }
    }
  }

  private static void assertAdmissionAllocatesNothing(final TruncationFence fence, final String name) throws Exception {
    final Windows windows =
        ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, name, OPENS, 3, (operations, plantedObjects) -> {
          long admitted = 0;
          for (int operation = 0; operation < operations; operation++) {
            final Admission admission = fence.admit(3);
            if (fence.isCurrent(admission)) {
              admitted++;
            }
            if (operation < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return admitted;
        });
    for (int window = 0; window < windows.results().length; window++) {
      assertEquals(OPENS * (1L + (window & 1)), windows.results()[window], "every reader must be admitted");
    }
  }
}
