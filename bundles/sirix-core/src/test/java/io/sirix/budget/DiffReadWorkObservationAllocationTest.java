package io.sirix.budget;

import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.service.json.serialize.DiffReadWork;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.reflect.Proxy;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** REST-309: observation distinguishes endpoints without imposing work on unobserved positions. */
@Isolated
final class DiffReadWorkObservationAllocationTest {
  @Test
  void revisionLookupAndAllocationAreAbsentWithoutAnObserver() throws Exception {
    final var revisionReads = new int[1];
    final NodeReadOnlyTrx oldReader = reader(3, revisionReads);
    final NodeReadOnlyTrx newReader = reader(9, revisionReads);
    final var purposes = DiffReadWork.Purpose.values();
    final var counts = new int[10][purposes.length];
    final var observed = new DiffReadWork(() -> false, new DiffReadWork.Observer() {
      @Override
      public void recordRead(final long key, final DiffReadWork.Purpose purpose, final int revision) {
        assertEquals(17, key);
        counts[revision][purpose.ordinal()]++;
      }
    });
    for (final var purpose : purposes) {
      observed.position(17, purpose, oldReader);
      observed.position(17, purpose, newReader);
      assertEquals(1, counts[3][purpose.ordinal()]);
      assertEquals(1, counts[9][purpose.ordinal()]);
    }
    assertEquals(2 * purposes.length, revisionReads[0]);

    final var unobserved = new DiffReadWork(() -> false, null);
    final var windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "unobserved diff positions",
        16_384, 3, (operations, plantedObjects) -> {
          long positioned = 0;
          for (int i = 0; i < operations; i++) {
            unobserved.position(i, purposes[i % purposes.length], (i & 1) == 0
                ? oldReader
                : newReader);
            positioned++;
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return positioned;
        });
    for (int i = 0; i < windows.results().length; i++) {
      assertEquals(16_384L * (1 + (i & 1)), windows.results()[i]);
    }
    assertEquals(2 * purposes.length, revisionReads[0], "unobserved positions do not look up revisions");
  }

  private static NodeReadOnlyTrx reader(final int revision, final int[] revisionReads) {
    return (NodeReadOnlyTrx) Proxy.newProxyInstance(NodeReadOnlyTrx.class.getClassLoader(),
        new Class<?>[] {NodeReadOnlyTrx.class}, (proxy, method, args) -> {
          assertEquals("getRevisionNumber", method.getName());
          revisionReads[0]++;
          return revision;
        });
  }
}
