/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node;

import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountSeam;
import io.sirix.exception.SirixUsageException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The bracket contract of {@link DescendantCountMaintenance}, which TXN-902 and TXN-906 rest on: a
 * delta reported outside a bracket is applied at once along the ancestor chain; deltas reported
 * inside a bracket are applied together when the outermost bracket closes, once per container with
 * its net delta and not at all where they cancel; and discarding the transaction's state forgets
 * what an open bracket collected, so a later operation in the same writer starts clean.
 *
 * <p>
 * The instance under test is created for a real write transaction and driven directly, the way the
 * transaction's operations drive their own. The document is
 * {@code {"p":{"q":[1,2],"k":true},"t":{"u":[],"v":"w"}}}: the top-level object holds 8 records,
 * {@code p} 4, {@code q} 2, {@code t} 2, and the document root 9. The deltas are arbitrary numbers,
 * not real insertions, so each expected count is the starting count plus the deltas reported on its
 * chain. The transaction is rolled back at the end.
 */
final class DescendantCountMaintenanceTest {

  @TempDir
  Path temporary;

  private Database<?> database;
  private ResourceSession<?, ?> session;
  private NodeTrx writer;
  private StorageEngineWriter storage;
  private DescendantCountMaintenance counts;

  private long top;
  private long p;
  private long q;
  private long t;

  @BeforeEach
  void setUp() {
    CountSeam.requireDiagnostics("TXN-902");
    final Path directory = CountModel.JSON.create(temporary, CountModel.Settings.COUNTS_NONE);
    database = CountModel.JSON.open(directory);
    session = CountModel.JSON.session(database);
    writer = session.beginNodeTrx();
    CountModel.JSON.importAsFirstChild(writer, "{\"p\":{\"q\":[1,2],\"k\":true},\"t\":{\"u\":[],\"v\":\"w\"}}");
    writer.commit();
    final NodeCursor cursor = (NodeCursor) writer;
    cursor.moveToDocumentRoot();
    assertTrue(cursor.moveToFirstChild());
    top = cursor.getNodeKey();
    assertTrue(cursor.moveToFirstChild());
    p = cursor.getNodeKey();
    assertTrue(cursor.moveToFirstChild());
    q = cursor.getNodeKey();
    assertTrue(cursor.moveTo(p));
    assertTrue(cursor.moveToRightSibling());
    t = cursor.getNodeKey();
    storage = writer.getStorageEngineWriter();
    counts = DescendantCountMaintenance.forDocument(writer, true, HashType.NONE);
    assertTrue(counts.isEnabled());
    assertCounts(9, 8, 4, 2, 2, "fixture");
    CountSeam.resetDiagnostics();
  }

  @AfterEach
  void tearDown() {
    if (writer != null) {
      writer.rollback();
      writer.close();
    }
    if (session != null) {
      session.close();
    }
    if (database != null) {
      database.close();
    }
  }

  @Test
  @DisplayName("TXN-902: outside a bracket a delta is applied at once to every container on the chain")
  void aDeltaOutsideABracketIsAppliedAtOnce() {
    counts.add(storage, q, 3);

    assertCounts(12, 11, 7, 5, 2, "after +3 at q");
    assertModified(q, p, top, 0L);
  }

  @Test
  @DisplayName("TXN-902: inside a bracket nothing is applied until the outermost bracket closes")
  void aBracketAppliesItsDeltasTogether() {
    counts.begin();
    counts.begin();
    counts.add(storage, q, 3);
    counts.add(storage, q, 2);
    counts.end(storage);
    assertCounts(9, 8, 4, 2, 2, "the inner bracket closed, the outer one is open");
    counts.add(storage, t, -1);
    assertCounts(9, 8, 4, 2, 2, "before the outer bracket closes");

    counts.end(storage);

    assertCounts(13, 12, 9, 7, 1, "after +5 at q and -1 at t");
    // Every container once: the two chains share the top-level object and the document root.
    assertModified(q, p, t, top, 0L);
  }

  @Test
  @DisplayName("TXN-902: a container whose deltas cancel is not modified")
  void cancellingDeltasLeaveTheCommonAncestorsAlone() {
    counts.begin();
    counts.add(storage, p, -3);
    counts.add(storage, t, 3);
    counts.end(storage);

    assertCounts(9, 8, 1, 2, 5, "after -3 at p and +3 at t");
    assertModified(p, t);
  }

  @Test
  @DisplayName("TXN-902: a zero delta modifies nothing, inside and outside a bracket")
  void aZeroDeltaModifiesNothing() {
    counts.add(storage, q, 0);
    counts.begin();
    counts.add(storage, q, 0);
    counts.end(storage);

    assertCounts(9, 8, 4, 2, 2, "after zero deltas");
    assertModified();
  }

  @Test
  @DisplayName("TXN-906: discarding forgets what an open bracket collected, and the next bracket starts clean")
  void discardForgetsAnOpenBracket() {
    counts.begin();
    counts.add(storage, q, 5);
    counts.discard();
    // The bracket's own close still runs, as it does in a finally block.
    counts.end(storage);
    assertCounts(9, 8, 4, 2, 2, "after the discarded bracket closed");
    assertModified();

    counts.begin();
    counts.add(storage, q, 1);
    assertCounts(9, 8, 4, 2, 2, "the new bracket is open");
    counts.end(storage);

    assertCounts(10, 9, 5, 3, 2, "after +1 at q");
    assertModified(q, p, top, 0L);
  }

  @Test
  @DisplayName("CONF-110: without counts, and with hashes that carry the counts, the document instance does nothing")
  void aDisabledInstanceDoesNothing() {
    for (final DescendantCountMaintenance disabled : new DescendantCountMaintenance[] {
        DescendantCountMaintenance.forDocument(writer, false, HashType.NONE),
        DescendantCountMaintenance.forDocument(writer, true, HashType.ROLLING)}) {
      assertFalse(disabled.isEnabled());
      disabled.add(storage, q, 3);
      disabled.begin();
      disabled.add(storage, q, 3);
      disabled.applyCollected(storage);
      disabled.end(storage);
    }

    assertCounts(9, 8, 4, 2, 2, "after disabled instances");
    assertModified();
  }

  @Test
  @DisplayName("TXN-901: a commit inside an open bracket applies what was collected and keeps the bracket open")
  void applyCollectedKeepsTheBracketOpen() {
    counts.begin();
    counts.add(storage, q, 2);
    counts.applyCollected(storage);
    assertCounts(11, 10, 6, 4, 2, "applied for the commit");

    counts.add(storage, q, 1);
    assertCounts(11, 10, 6, 4, 2, "the bracket is still open");
    counts.end(storage);

    assertCounts(12, 11, 7, 5, 2, "after the bracket closed");
  }

  @Test
  @DisplayName("TXN-902: a refused application stores no negative count and leaves nothing collected for the next bracket")
  void aRefusedApplicationStoresNoNegativeCountAndLeavesNothingCollected() {
    // Two chains. t holds 2 records, so taking 3 out of it is refused while q's delta still waits.
    // In this order of deltas the refusal comes before the other chain is stored; in the other order
    // that chain's count is already stored, which the rollback-only marker covers (TXN-902).
    counts.begin();
    counts.add(storage, q, 1);
    counts.add(storage, t, -3);
    final IllegalStateException refusal = assertThrows(IllegalStateException.class, () -> counts.end(storage));
    assertTrue(refusal.getMessage().contains("node " + t + " would become negative: 2 changed by -3"),
        refusal.getMessage());
    assertCounts(9, 8, 4, 2, 2, "after the refusal");
    assertModified();

    // The bracket is closed and empty: the next two chains are applied as if nothing had happened.
    counts.begin();
    counts.add(storage, q, 1);
    counts.add(storage, t, 1);
    counts.end(storage);

    assertCounts(11, 10, 5, 3, 3, "after +1 at q and +1 at t");
    assertModified(q, p, t, top, 0L);
  }

  @Test
  @DisplayName("TXN-902: a refused application marks the transaction rollback-only, so nothing it changed commits")
  void aRefusedApplicationMarksTheTransactionRollbackOnly() {
    // The same two chains in the other order, the one the test above names: q's chain is stored
    // before t's delta is refused, so the transaction is left holding counts that no longer match
    // its records. Nothing wraps this application, as nothing wraps the close of a compound
    // operation's bracket, so the refusal itself has to keep that state out of a revision.
    counts.begin();
    counts.add(storage, t, -3);
    counts.add(storage, q, 1);

    final IllegalStateException refusal = assertThrows(IllegalStateException.class, () -> counts.end(storage));

    assertTrue(refusal.getMessage().contains("node " + t + " would become negative: 2 changed by -3"),
        refusal.getMessage());
    assertCounts(9, 8, 5, 3, 2, "after the refusal: the negative value is not stored, q's chain is");
    final SirixUsageException refused =
        assertThrows(SirixUsageException.class, writer::commit, "the commit after a refused count application");
    assertTrue(refused.getMessage().contains("rollback-only"), refused.getMessage());
    assertEquals(1, session.getMostRecentRevisionNumber(), "the refused transaction published nothing");
  }

  private void assertCounts(final long root, final long topCount, final long pCount, final long qCount,
      final long tCount, final String context) {
    final NodeCursor cursor = (NodeCursor) writer;
    cursor.moveToDocumentRoot();
    assertEquals(root, writer.getDescendantCount(), context + ": document root");
    assertTrue(cursor.moveTo(top));
    assertEquals(topCount, writer.getDescendantCount(), context + ": top-level object");
    assertTrue(cursor.moveTo(p));
    assertEquals(pCount, writer.getDescendantCount(), context + ": p");
    assertTrue(cursor.moveTo(q));
    assertEquals(qCount, writer.getDescendantCount(), context + ": q");
    assertTrue(cursor.moveTo(t));
    assertEquals(tCount, writer.getDescendantCount(), context + ": t");
  }

  /** The containers modified for their count since the fixture, each exactly once. */
  private static void assertModified(final long... expected) {
    final long[] modified = CountSeam.containerCountModifiedKeys();
    Arrays.sort(modified);
    final long[] sorted = expected.clone();
    Arrays.sort(sorted);
    assertArrayEquals(sorted, modified, "containers modified for their count: " + Arrays.toString(modified));
  }
}
