package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.service.json.serialize.DiffReadWork;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.management.ManagementFactory;
import java.lang.reflect.Proxy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** REST-309: observation distinguishes endpoints without imposing work on unobserved positions. */
@Isolated
final class DiffReadWorkObservationAllocationTest {
  @Test
  void revisionLookupAndAllocationAreAbsentWithoutAnObserver() {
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

    final var platform = ManagementFactory.getThreadMXBean();
    assumeTrue(platform instanceof ThreadMXBean);
    final var bean = (ThreadMXBean) platform;
    assumeTrue(bean.isThreadAllocatedMemorySupported());
    if (!bean.isThreadAllocatedMemoryEnabled()) {
      bean.setThreadAllocatedMemoryEnabled(true);
    }
    final long thread = Thread.currentThread().threadId();
    final var unobserved = new DiffReadWork(() -> false, null);
    long allocated = 0;
    for (int pass = 0; pass < 9; pass++) {
      final long before = bean.getThreadAllocatedBytes(thread);
      for (int i = 0; i < 16_384; i++) {
        unobserved.position(i, purposes[i % purposes.length], (i & 1) == 0
            ? oldReader
            : newReader);
      }
      allocated = bean.getThreadAllocatedBytes(thread) - before;
    }
    assertEquals(2 * purposes.length, revisionReads[0], "unobserved positions do not look up revisions");
    assertEquals(0, allocated, "unobserved positions allocate no tracing scratch");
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
