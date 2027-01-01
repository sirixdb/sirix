package io.sirix.budget;

import io.sirix.access.ResourceConfiguration;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.cache.BufferManagerImpl;
import io.sirix.cache.PageContainer;
import io.sirix.cache.PoolReliefRestored;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.index.IndexType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * TXN-314: what a flush decides about the record pages of its epoch, and what a writer notes when
 * it comes back to a page, allocates nothing.
 */
@Isolated
@Verifies("TXN-314")
@ExtendWith(PoolReliefRestored.class)
final class HeldRecordPagesAllocationBudgetTest {

  /** More pages than a flush may hold, so that both outcomes are measured. */
  private static final int PAGES = 48;

  private static final int DECISIONS = 4_096;

  private long written;

  @Test
  void choosingThePagesOfAFlushAllocatesNothing() throws Exception {
    final ResourceConfiguration config = ResourceConfiguration.newBuilder("held-pages-budget").build();
    final Predicate<KeyValueLeafPage> last = page -> page.getPageKey() == PAGES - 1;
    final Consumer<KeyValueLeafPage> count = page -> written++;
    try (final BufferManagerImpl buffers = new BufferManagerImpl(1L << 20, 1L << 20, 1L << 20, 8, 8, 8);
        final TransactionIntentLog log = new TransactionIntentLog(buffers, 64)) {
      final List<PageReference> references = new ArrayList<>(PAGES);
      for (int i = 0; i < PAGES; i++) {
        final KeyValueLeafPage page = new KeyValueLeafPage(i, IndexType.DOCUMENT, config, 1, null, null, false);
        final PageReference reference = new PageReference();
        log.put(reference, PageContainer.getInstance(page, page));
        log.noteRecordPageWrittenBefore(reference);
        references.add(reference);
      }
      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "the choice of the pages a flush holds", DECISIONS,
          3, new ZeroAllocationBudget.Workload() {
            @Override
            public void prepare(final int operations) {
              written = 0;
            }

            @Override
            public long run(final int operations, final int plantedObjects) {
              for (int i = 0; i < operations; i++) {
                final PageReference reference = references.get(i % PAGES);
                log.noteRecordPageChanged(reference);
                log.noteRecordPageWrittenBefore(reference);
                log.holdChangingRecordPages(last);
                log.forEachRecordPageToWrite(count);
                if (i < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return written;
            }

            @Override
            public void verify(final int operations, final long result) {
              assertEquals((long) operations * (PAGES - TransactionIntentLog.MAX_HELD_RECORD_PAGES), result,
                  "every decision holds the bound and leaves the others to the flush");
            }
          });
    }
  }
}
