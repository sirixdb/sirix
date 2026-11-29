/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.brackit.query.atomic.QNm;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.counts.CountCorpora;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountPlanned;
import io.sirix.counts.CountSeam;
import io.sirix.counts.CountSteps;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * TXN-907 clause 5 (count maintenance allocation budget), on FILE_CHANNEL, for JSON and XML, in the
 * clean allocation JVM of {@code :sirix-core:descendantCountAllocationTest} under CONV-302's
 * allocation-leg flags (escape analysis off, the Graal JIT off, blocking compilation).
 *
 * <ul>
 * <li>After warm-up, count maintenance in an ordinary transaction allocates zero bytes per
 * operation: the same insert/remove workload at depth 8 allocates no more with counts on than with
 * counts off, for N and for 4N operations.</li>
 * <li>The count and hash bookkeeping of a streaming import has no term in its record count: the
 * allocation that counts add to an import (counts on minus counts off, and ROLLING minus counts on)
 * for 4N records minus that for N records stays within the tolerance, at equal maximum depth.</li>
 * <li>Import pinned-region slots and forwarding entries stay O(maximum depth) under lazy pinning
 * and safe retirement, with equal flush counts.</li>
 * </ul>
 *
 * <p>
 * The tolerance is fixed by the first measurement and never widened afterwards (TXN-907, CONV-301);
 * until it is recorded, {@link #TOLERANCE_BYTES} is {@link #UNMEASURED} and the import case fails
 * with the measured figure. The planned marks sit on plain {@code @Test} methods because the
 * dedicated Gradle task runs this class alone.
 *
 * <p>
 * Written from {@code spec/TXN-transactions-durability.md} alone, before the implementation
 * (CONV-103).
 */
@Isolated
final class DescendantCountAllocationBudgetTest {

  static final long UNMEASURED = -1;

  /**
   * Clause 5's tolerance for A(4N) - A(N) of the import bookkeeping; recorded by the first
   * measurement.
   */
  static final long TOLERANCE_BYTES = UNMEASURED;

  private static final int OPERATIONS = 2_000;

  @TempDir
  Path temporary;

  private static ThreadMXBean bean() {
    final var platform = ManagementFactory.getThreadMXBean();
    assumeTrue(platform instanceof ThreadMXBean, "VM has no thread allocation accounting");
    final ThreadMXBean bean = (ThreadMXBean) platform;
    assumeTrue(bean.isThreadAllocatedMemorySupported(), "VM has no thread allocation accounting");
    if (!bean.isThreadAllocatedMemoryEnabled()) {
      bean.setThreadAllocatedMemoryEnabled(true);
    }
    return bean;
  }

  /**
   * Bytes the current thread allocated for {@code operations} insert/remove pairs at depth 8, warmed.
   */
  private long ordinaryWorkload(final CountModel model, final CountModel.Settings settings, final int operations,
      final String name) throws Exception {
    final ThreadMXBean bean = bean();
    final Path database = model.create(Files.createDirectories(temporary.resolve(name)), settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      model.importAsFirstChild(writer, DescendantCountWorkBudgetTest.fixture(model, 9));
      writer.commit();
      final long thread = Thread.currentThread().threadId();
      long allocated = 0;
      for (int pass = 0; pass < 5; pass++) {
        final long before = bean.getThreadAllocatedBytes(thread);
        for (int i = 0; i < operations; i++) {
          DescendantCountWorkBudgetTest.container(writer, 7);
          if (model == CountModel.JSON) {
            ((JsonNodeTrx) writer).insertNumberValueAsFirstChild(i);
          } else {
            ((XmlNodeTrx) writer).insertElementAsFirstChild(new QNm("n"));
          }
          writer.remove();
        }
        allocated = bean.getThreadAllocatedBytes(thread) - before;
      }
      writer.rollback();
      return allocated;
    }
  }

  @Test
  @CountPlanned(step = CountSteps.COUNTS, value = "TXN-907")
  @DisplayName("TXN-907 clause 5: warmed count maintenance in an ordinary transaction allocates zero bytes per operation")
  void ordinaryCountMaintenanceAllocatesNothing() throws Exception {
    for (final CountModel model : CountModel.values()) {
      for (final int operations : new int[] {OPERATIONS, 4 * OPERATIONS}) {
        final long off =
            ordinaryWorkload(model, CountModel.Settings.NO_COUNTS, operations, model + "-off-" + operations);
        final long on =
            ordinaryWorkload(model, CountModel.Settings.COUNTS_NONE, operations, model + "-on-" + operations);
        assertTrue(on <= off, model + ": counts added " + (on - off) + " bytes over " + operations
            + " operations; count maintenance must allocate zero bytes per operation");
      }
    }
  }

  /**
   * Bytes the current thread allocated importing {@code items} wide objects, plus the live
   * bookkeeping.
   */
  private long[] importWorkload(final CountModel model, final CountModel.Settings settings, final int items,
      final String name) throws Exception {
    final ThreadMXBean bean = bean();
    final Path database = model.create(Files.createDirectories(temporary.resolve(name)), settings);
    final String corpus = CountCorpora.arrayOfObjects(model, items);
    StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      ((NodeCursor) writer).moveToDocumentRoot();
      final long thread = Thread.currentThread().threadId();
      final long before = bean.getThreadAllocatedBytes(thread);
      model.importAsFirstChild(writer, corpus);
      final long allocated = bean.getThreadAllocatedBytes(thread) - before;
      final long slots = settings.counts
          ? CountSeam.importPinnedSlotsLive() + CountSeam.importForwardingEntriesLive()
          : 0;
      writer.rollback();
      return new long[] {allocated, slots};
    } finally {
      StorageEpochTestSupport.setPlainTransactionBound(0);
    }
  }

  @Test
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-907", "TXN-904"})
  @DisplayName("TXN-907 clause 5: import count and hash bookkeeping has no term in the record count")
  void importBookkeepingHasNoTermInTheRecordCount() throws Exception {
    final int n = 20_000;
    for (final CountModel model : CountModel.values()) {
      // Warm the import path once per setting before measuring.
      for (final CountModel.Settings settings : CountModel.Settings.values()) {
        importWorkload(model, settings, n, model + "-warm-" + settings);
      }
      final long[][] small = new long[3][];
      final long[][] large = new long[3][];
      final CountModel.Settings[] arms =
          {CountModel.Settings.NO_COUNTS, CountModel.Settings.COUNTS_NONE, CountModel.Settings.COUNTS_ROLLING};
      for (int arm = 0; arm < arms.length; arm++) {
        small[arm] = importWorkload(model, arms[arm], n, model + "-n-" + arms[arm]);
        large[arm] = importWorkload(model, arms[arm], 4 * n, model + "-4n-" + arms[arm]);
      }
      final long countGrowth = (large[1][0] - large[0][0]) - (small[1][0] - small[0][0]);
      final long hashGrowth = (large[2][0] - large[1][0]) - (small[2][0] - small[1][0]);
      if (TOLERANCE_BYTES == UNMEASURED) {
        fail("TXN-907 clause 5: record the tolerance from the first measurement (" + model + ": counts add "
            + countGrowth + " bytes and ROLLING adds " + hashGrowth
            + " bytes from N to 4N); never widen it afterwards");
      }
      assertTrue(countGrowth <= TOLERANCE_BYTES,
          model + ": count bookkeeping grows with the record count by " + countGrowth + " bytes");
      assertTrue(hashGrowth <= TOLERANCE_BYTES,
          model + ": hash bookkeeping grows with the record count by " + hashGrowth + " bytes");
      assertTrue(small[1][1] == large[1][1] && small[2][1] == large[2][1],
          model + ": pinned-region slots and forwarding entries are O(maximum depth), independent of the record count");
    }
  }
}
