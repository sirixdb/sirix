/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.brackit.query.atomic.QNm;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.counts.CountModel;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * TXN-907 clause 5 (count maintenance allocates zero bytes per operation after warm-up) for the
 * operations that change the number of bytes a stored count takes, in the clean allocation JVM of
 * {@code :sirix-core:descendantCountAllocationTest}.
 *
 * <p>
 * A count is stored as a variable-length integer (FMT): one byte up to 127, two bytes from 128. In
 * the measured fixture a container holds exactly 127 descendants, so every insert below it takes
 * its count from one byte to two and every remove takes it back. The control fixture is the same
 * with 130 descendants: the same operations, the same chain of ancestors, and no count on the chain
 * changes its width. Both run with counts on, so everything but the width change is equal.
 *
 * <p>
 * The expectation follows from the requirement: zero bytes per operation means a width change may
 * not cost an object, and the smallest object takes {@value #SMALLEST_OBJECT_BYTES} bytes. A pass
 * of the measured workload must therefore stay below the same pass of the control plus one smallest
 * object per width change. A wrong implementation that creates any object for a width change fails
 * this by construction.
 *
 * <p>
 * Each pass follows a commit, and what a pass allocates outside count maintenance depends on how
 * many commits came before it, so the two workloads are compared pass by pass. The middle of those
 * differences decides: an allocation that occurs once, in one pass of one workload, does not.
 *
 * <p>
 * A pass is short. Every width change moves the record within its page, and a page absorbs only so
 * many moves between two commits before the record stops living in page memory; a long pass would
 * measure a record that no longer takes the width-change path.
 */
@Isolated
final class DescendantCountWidthChangeAllocationBudgetTest {

  /** The largest count one byte stores. */
  private static final int ONE_BYTE_MAXIMUM = 127;

  /** A count whose neighbours all take two bytes. */
  private static final int TWO_BYTES_THROUGHOUT = 130;

  /** The size of the smallest object the JVM allocates. */
  private static final int SMALLEST_OBJECT_BYTES = 16;

  private static final int OPERATIONS = 200;

  private static final int WARM_UP_PASSES = 3;

  private static final int MEASURED_PASSES = 11;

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

  /** An outer container around one container with {@code leaves} leaves. */
  private static String fixture(final CountModel model, final int leaves) {
    return model == CountModel.JSON
        ? "[[" + "0,".repeat(leaves - 1) + "0]]"
        : "<e><i>" + "<s/>".repeat(leaves) + "</i></e>";
  }

  /** Moves to the container that holds the leaves. */
  private static void innerContainer(final NodeTrx writer) {
    final NodeCursor cursor = (NodeCursor) writer;
    cursor.moveToDocumentRoot();
    assertTrue(cursor.moveToFirstChild());
    assertTrue(cursor.moveToFirstChild());
  }

  /**
   * Bytes the current thread allocated in each measured pass of {@value #OPERATIONS} insert/remove
   * pairs below the container with {@code leaves} leaves, each pass after a commit and all after
   * {@value #WARM_UP_PASSES} passes of warm-up.
   */
  private long[] workload(final CountModel model, final int leaves, final String name) throws Exception {
    final ThreadMXBean bean = bean();
    final Path database =
        model.create(Files.createDirectories(temporary.resolve(name)), CountModel.Settings.COUNTS_NONE);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      model.importAsFirstChild(writer, fixture(model, leaves));
      writer.commit();
      innerContainer(writer);
      assertEquals(leaves, ((NodeReadOnlyTrx) writer).getDescendantCount(),
          "the fixture must put the container at the intended count");
      final long thread = Thread.currentThread().threadId();
      final long[] allocated = new long[MEASURED_PASSES];
      for (int pass = -WARM_UP_PASSES; pass < MEASURED_PASSES; pass++) {
        writer.commit();
        final long before = bean.getThreadAllocatedBytes(thread);
        for (int i = 0; i < OPERATIONS; i++) {
          innerContainer(writer);
          if (model == CountModel.JSON) {
            ((JsonNodeTrx) writer).insertNumberValueAsFirstChild(i);
          } else {
            ((XmlNodeTrx) writer).insertElementAsFirstChild(new QNm("n"));
          }
          writer.remove();
        }
        final long bytes = bean.getThreadAllocatedBytes(thread) - before;
        if (pass >= 0) {
          allocated[pass] = bytes;
        }
      }
      writer.rollback();
      return allocated;
    }
  }

  @Test
  @DisplayName("TXN-907 clause 5: warmed count maintenance allocates no object when a stored count changes its width")
  void countWidthChangesAllocateNothing() throws Exception {
    final long widthChanges = 2L * OPERATIONS;
    for (final CountModel model : CountModel.values()) {
      final long[] control = workload(model, TWO_BYTES_THROUGHOUT, model + "-control");
      final long[] measured = workload(model, ONE_BYTE_MAXIMUM, model + "-measured");
      final long[] added = new long[MEASURED_PASSES];
      for (int pass = 0; pass < MEASURED_PASSES; pass++) {
        added[pass] = measured[pass] - control[pass];
      }
      Arrays.sort(added);
      final long middle = added[MEASURED_PASSES / 2];
      assertTrue(middle < SMALLEST_OBJECT_BYTES * widthChanges,
          model + ": " + widthChanges + " width changes added " + middle + " bytes to a pass (the middle of "
              + Arrays.toString(added) + "); one object per width change would add at least "
              + SMALLEST_OBJECT_BYTES * widthChanges + ", and count maintenance must allocate zero bytes per"
              + " operation");
    }
  }
}
