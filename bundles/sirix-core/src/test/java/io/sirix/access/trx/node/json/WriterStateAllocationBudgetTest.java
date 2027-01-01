package io.sirix.access.trx.node.json;

import com.sun.management.ThreadMXBean;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.StorageEngineWriter;
import io.sirix.cache.BufferManager;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.node.BytesOut;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.management.ManagementFactory;
import java.lang.reflect.Proxy;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CONV-301: every commit makes a new writer with its transaction log and its hash maintenance. What
 * only the storing of a subtree (TXN-709) or an index leaf taken out of memory (TXN-710) needs is
 * not made with them, so a commit without either allocates what it did before both.
 *
 * <p>
 * The storage base {@code 0e82d80411} takes 7,104 and 1,904 bytes. The log has 16 for the
 * references to the state that is not there yet. Made at once, the state takes 64 and 424 bytes
 * more in every commit.
 *
 * <p>
 * Runs in the allocation task, in a process of its own: Mockito rewrites a class for the whole
 * process when another test mocks it, and the constructor of a mocked log takes 24 bytes more. For
 * the same reason nothing is mocked here.
 */
@Isolated
final class WriterStateAllocationBudgetTest {

  private static final long LOG_BYTES = 7_120;

  private static final long HASHING_BYTES = 1_904;

  @Test
  void aNewTransactionLogHasNoStateForParkedLeaves() {
    final BufferManager buffers = unused(BufferManager.class);
    requireAtMost("transaction log", LOG_BYTES, () -> new TransactionIntentLog(buffers, 64));
  }

  @Test
  void newHashMaintenanceHasNoStateForSubtrees() {
    final StorageEngineWriter writer = unused(StorageEngineWriter.class);
    final InternalJsonNodeReadOnlyTrx cursor = unused(InternalJsonNodeReadOnlyTrx.class);
    final BytesOut<?> bytes = unused(BytesOut.class);
    final JsonNodeHashing hashing = null;
    requireAtMost("hash maintenance", HASHING_BYTES,
        () -> new JsonHashingMutation(writer, cursor, HashType.ROLLING, bytes, hashing));
  }

  /** An instance that a constructor may keep and must not call. */
  private static <T> T unused(final Class<T> type) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (_, method, _) -> {
      throw new AssertionError("a constructor called " + method);
    }));
  }

  /** The least of several rounds: only the first ones load classes. */
  private static void requireAtMost(final String what, final long bound, final Supplier<Object> made) {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assertTrue(threads.isThreadAllocatedMemoryEnabled(), "the JVM counts the bytes of a thread");
    long least = Long.MAX_VALUE;
    int rounds = 0;
    for (; rounds < 50; rounds++) {
      final long before = threads.getCurrentThreadAllocatedBytes();
      final Object one = made.get();
      least = Math.min(least, threads.getCurrentThreadAllocatedBytes() - before);
      assertNotNull(one);
    }
    assertEquals(50, rounds);
    assertTrue(least > 0, "the counter saw the new " + what);
    assertTrue(least <= bound, "a new " + what + " allocates " + least + " bytes, the budget is " + bound);
  }
}
