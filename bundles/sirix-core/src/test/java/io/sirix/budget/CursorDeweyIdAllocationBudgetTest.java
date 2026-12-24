/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.access.trx.node.DeweyIdDocuments;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-114 clause 4: a DeweyID nobody asks for costs no allocation. The moves of a cursor within
 * one page and the preparation of its records for modification are exact-zero budgets on
 * {@link ZeroAllocationBudget} (CONV-306), over every node kind of both models. A scan over many
 * pages allocates per page it opens, so it is held to the bytes of the same scan over the same
 * document without stored DeweyIDs. Asking for the DeweyID is the control on the same counter: it
 * must allocate, which keeps the bounds from being vacuous.
 */
@Isolated
@Verifies("JAPI-114")
final class CursorDeweyIdAllocationBudgetTest {

  private static final int MOVES = 16_384;

  /** Enough subtrees for a document of several record pages. */
  private static final int SCANNED_GROUPS = 1_000;

  /** Few enough subtrees for a document within its first record page. */
  private static final int GROUPS_IN_ONE_PAGE = 40;

  @TempDir
  private Path directory;

  @ParameterizedTest
  @CsvSource({"XML,true", "XML,false", "JSON,true", "JSON,false"})
  void movingAReadCursorWithinAPageAllocatesNothing(final DeweyIdDocuments document, final boolean deweyIds)
      throws Exception {
    try (final var database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = DeweyIdDocuments.createResource(database, deweyIds)) {
      try (final NodeTrx writer = DeweyIdDocuments.beginWriter(session)) {
        document.insert(writer, GROUPS_IN_ONE_PAGE);
        writer.commit();
      }
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        assertMovesAllocateNothing(document + " read cursor, DeweyIDs stored: " + deweyIds, reader, deweyIds);
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"XML,true", "XML,false", "JSON,true", "JSON,false"})
  void movingAWriteCursorWithinItsOwnPageAllocatesNothing(final DeweyIdDocuments document, final boolean deweyIds)
      throws Exception {
    try (final var database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = DeweyIdDocuments.createResource(database, deweyIds);
        final NodeTrx writer = DeweyIdDocuments.beginWriter(session)) {
      document.insert(writer, GROUPS_IN_ONE_PAGE);
      assertMovesAllocateNothing(document + " write cursor, DeweyIDs stored: " + deweyIds, writer, deweyIds);
      writer.rollback();
    }
  }

  @ParameterizedTest
  @CsvSource({"XML,true", "XML,false", "JSON,true", "JSON,false"})
  void preparingARecordOfTheWritersOwnPageAllocatesNothing(final DeweyIdDocuments document, final boolean deweyIds)
      throws Exception {
    try (final var database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = DeweyIdDocuments.createResource(database, deweyIds);
        final NodeTrx writer = DeweyIdDocuments.beginWriter(session)) {
      document.insert(writer, GROUPS_IN_ONE_PAGE);
      final StorageEngineWriter engine = writer.getStorageEngineWriter();
      final int nodes = nodesOfTheFirstPage(writer);
      final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
          document + " prepared record, DeweyIDs stored: " + deweyIds, MOVES, 2, (operations, plantedObjects) -> {
            long bound = 0;
            for (int i = 0; i < operations; i++) {
              final DataRecord prepared = engine.prepareRecordForModification(i % nodes, IndexType.DOCUMENT, -1);
              if (((FlyweightNode) prepared).isBound()) {
                bound++;
              }
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return bound;
          });
      assertEveryOperationCounted(windows);
      writer.rollback();
    }
  }

  @ParameterizedTest
  @EnumSource(DeweyIdDocuments.class)
  void aScanAllocatesTheSameWithAndWithoutStoredDeweyIds(final DeweyIdDocuments document) {
    final long[] without = scan(document, false);
    final long[] with = scan(document, true);
    System.out.println("CURSOR_SCAN " + document + " records=" + with[0] + " bytes without DeweyIDs=" + without[1]
        + " with DeweyIDs=" + with[1] + " reading them=" + with[2]);
    assertEquals(without[0], with[0], "both scans must visit the same nodes");
    assertTrue(with[0] > 4L << Constants.NDP_NODE_COUNT_EXPONENT,
        "the scan must cross pages, but it visited " + with[0]);
    assertEquals(without[1], with[1], "a scan that reads no DeweyID must allocate the same with stored DeweyIDs");
    assertTrue(with[2] >= with[1] + with[0] * Long.BYTES, "reading every DeweyID must be counted, but it allocated "
        + (with[2] - with[1]) + " bytes for " + with[0] + " nodes");
  }

  /** Visited nodes, bytes of a warm scan, and bytes of a warm scan that reads every DeweyID. */
  private long[] scan(final DeweyIdDocuments document, final boolean deweyIds) {
    try (final var database = document.open(directory.resolve("scan-" + deweyIds));
        final ResourceSession<?, ?> session = DeweyIdDocuments.createResource(database, deweyIds)) {
      try (final NodeTrx writer = DeweyIdDocuments.beginWriter(session)) {
        document.insert(writer, SCANNED_GROUPS);
        writer.commit();
      }
      final ThreadMXBean bean = ZeroAllocationBudget.counter();
      final long thread = Thread.currentThread().threadId();
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        final long[] bytes = new long[2];
        long visited = 0;
        for (int arm = 0; arm < 2; arm++) {
          for (int round = 0; round < 3; round++) {
            final long before = bean.getThreadAllocatedBytes(thread);
            visited = scan(reader, arm == 1);
            bytes[arm] = bean.getThreadAllocatedBytes(thread) - before;
          }
        }
        return new long[] {visited, bytes[0], bytes[1]};
      }
    }
  }

  private static long scan(final NodeReadOnlyTrx reader, final boolean readDeweyIds) {
    final NodeCursor cursor = DeweyIdDocuments.cursor(reader);
    cursor.moveToDocumentRoot();
    long visited = 0;
    long read = 0;
    final DescendantAxis axis = new DescendantAxis(cursor, IncludeSelf.YES);
    while (axis.hasNext()) {
      axis.nextLong();
      visited++;
      if (readDeweyIds && reader.getDeweyID() != null) {
        read++;
      }
    }
    assertTrue(read == 0 || read == 1 || read == visited, "a resource stores the DeweyID of every node or of the root");
    return visited;
  }

  private static void assertMovesAllocateNothing(final String what, final NodeReadOnlyTrx transaction,
      final boolean deweyIds) throws Exception {
    final NodeCursor cursor = DeweyIdDocuments.cursor(transaction);
    final int nodes = nodesOfTheFirstPage(transaction);
    final Windows windows =
        ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, what, MOVES, 2, (operations, plantedObjects) -> {
          long moved = 0;
          for (int i = 0; i < operations; i++) {
            if (cursor.moveTo(i % nodes)) {
              moved++;
            }
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return moved;
        });
    assertEveryOperationCounted(windows);

    // The domain control, on the same counter: a DeweyID that is asked for is copied from the page.
    if (deweyIds) {
      final ThreadMXBean bean = ZeroAllocationBudget.counter();
      final long thread = Thread.currentThread().threadId();
      final long before = bean.getThreadAllocatedBytes(thread);
      for (int i = 0; i < nodes; i++) {
        assertTrue(cursor.moveTo(i) && transaction.getDeweyID() != null);
      }
      assertTrue(bean.getThreadAllocatedBytes(thread) - before >= (long) nodes * Long.BYTES,
          "reading DeweyIDs must allocate, otherwise the zero bound is vacuous");
    }
  }

  /** The highest node key plus one; every node of the document lies in its first record page. */
  private static int nodesOfTheFirstPage(final NodeReadOnlyTrx transaction) {
    final long nodes = transaction.getMaxNodeKey() + 1;
    assertTrue(nodes > 200 && nodes <= 1L << Constants.NDP_NODE_COUNT_EXPONENT,
        "the document must fill a good part of one page, but it holds " + nodes + " nodes");
    return (int) nodes;
  }

  private static void assertEveryOperationCounted(final Windows windows) {
    for (int window = 0; window < windows.results().length; window++) {
      assertEquals(MOVES * (1L + (window & 1)), windows.results()[window], "every operation must reach its node");
    }
  }
}
