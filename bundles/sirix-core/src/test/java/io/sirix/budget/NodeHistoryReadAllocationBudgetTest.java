package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.access.Databases;
import io.sirix.api.StorageEngineReader;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-207, the allocation half of the cost rule: in a resource that never published a revert, a
 * history read allocates what the read of the stored record allocates and no object per node.
 *
 * <p>
 * The regression this guards: the completion of histories across reverts leaking onto the path
 * without a revert, as a copy of the stored array or an object created per lookup. The measure is
 * the bytes the measuring thread allocates over warm lookups, against the same number of reads of
 * the stored record on the same reader; the record that every read decodes is on both sides. It
 * bounds a difference, never a total, and it runs without a top compilation tier
 * ({@code :sirix-core:zeroAllocationBudgetTest}) so that the counter reads allocation as the code
 * writes it. The same fixture with one revert is the control that the measure sees one array per
 * lookup when one is due. Fixture and page-read half: {@link NodeHistoryReadWorkBudgetTest}.
 */
@Verifies("VER-207")
@Isolated
final class NodeHistoryReadAllocationBudgetTest {

  private static final int ROUNDS = 200;

  private static final int WINDOWS = 3;

  private static final long LOOKUPS = (long) ROUNDS * NodeHistoryReadWorkBudgetTest.MEMBERS;

  private static volatile Object sink;

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void withoutARevertAHistoryReadAllocatesWhatTheStoredReadAllocates() throws Exception {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    final Path path = NodeHistoryReadWorkBudgetTest.write(directory.resolve("plain"), false);
    NodeHistoryReadWorkBudgetTest.cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        assertEquals(0, reader.getActualRevisionRootPage().getLastRevertRevision(), "fixture: no revert");
        for (int window = 0; window < WINDOWS; window++) {
          final long stored = allocated(() -> NodeHistoryReadWorkBudgetTest.storedEntries(reader));
          final long history = allocated(() -> NodeHistoryReadWorkBudgetTest.histories(reader));
          report("without a revert", window, stored, history);
          assertTrue(stored > 0, "the stored read decodes a record, so the counter is live");
          assertTrue(Math.abs(history - stored) < LOOKUPS * ZeroAllocationBudget.LARGEST_MINIMAL_OBJECT_BYTES,
              "a history read without a revert allocates no object per node: " + history + " bytes against " + stored
                  + " for the stored read, over " + LOOKUPS + " lookups");
        }
        return null;
      }
    });
  }

  @Test
  void afterARevertEveryHistoryReadAllocatesItsCompletedHistory() throws Exception {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    final Path path = NodeHistoryReadWorkBudgetTest.write(directory.resolve("reverted"), true);
    NodeHistoryReadWorkBudgetTest.cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        assertEquals(7, reader.getActualRevisionRootPage().getLastRevertRevision(),
            "fixture: revision 7 published a revert");
        for (int window = 0; window < WINDOWS; window++) {
          final long stored = allocated(() -> NodeHistoryReadWorkBudgetTest.storedEntries(reader));
          final long history = allocated(() -> NodeHistoryReadWorkBudgetTest.histories(reader));
          report("after a revert", window, stored, history);
          assertTrue(history - stored >= LOOKUPS * ZeroAllocationBudget.LARGEST_MINIMAL_OBJECT_BYTES,
              "the control: a completed history is a new array, so the measure sees an object per lookup");
        }
        return null;
      }
    });
  }

  /**
   * The bytes this thread allocates in {@code ROUNDS} rounds of {@code lookups}, after as many to
   * warm up.
   */
  private static long allocated(final Supplier<int[][]> lookups) {
    final ThreadMXBean bean = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    for (int round = 0; round < ROUNDS; round++) {
      sink = lookups.get();
    }
    final long before = bean.getThreadAllocatedBytes(thread);
    for (int round = 0; round < ROUNDS; round++) {
      sink = lookups.get();
    }
    return bean.getThreadAllocatedBytes(thread) - before;
  }

  private static void report(final String what, final int window, final long stored, final long history) {
    System.out.println("NODE_HISTORY_ALLOCATION " + what + " window=" + window + " lookups=" + LOOKUPS + " storedBytes="
        + stored + " historyBytes=" + history);
  }
}
