package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.temporal.AllTimeAxis;
import io.sirix.axis.temporal.FutureAxis;
import io.sirix.axis.temporal.PastAxis;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.axis.temporal.RevertLineage;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.RevisionReferencesNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-207 and VER-208, the cost rules: reading a node's history, or walking a temporal axis, in a
 * resource that never published a revert costs what it cost before reverts were handled.
 *
 * <p>
 * The regression this guards: the revert handling leaking onto the path without a revert, as a
 * revision root loaded to look for a revert, a reader opened per key, or a history copied per node.
 * Each measurement is paired with the work of the lookup or the walk as it was before: the stored
 * record read directly, or the revisions opened one by one up to the first without the node. The
 * same fixture with one revert is the control that the counters see the extra work when it is due.
 *
 * <p>
 * Page reads are counted as read buffers borrowed by the file-channel reader, one per page read
 * from storage; every measurement starts cold. Allocation is the bytes the measuring thread
 * allocates over warm lookups, compared with the stored-record read; it bounds a difference, never
 * a total.
 */
@Isolated
final class NodeHistoryReadWorkBudgetTest {

  private static final String RESOURCE = "resource";

  private static final int MEMBERS = 64;

  /** Members are keys 2 to {@code MEMBERS + 1}; key 1 is the object. */
  private static final long FIRST_MEMBER = 2;

  /** The member removed in revision 5. */
  private static final long REMOVED = FIRST_MEMBER + 7;

  private static final int WARM_ROUNDS = 200;

  private static final WorkCounter PAGE_READS = EngineWorkCounters.SCRATCH_READ_BORROWS;

  private static final WorkCapture CAPTURE = WorkCapture.of(PAGE_READS);

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void withoutARevertAHistoryReadCostsTheStoredLookup() throws Exception {
    final Path path = write("plain", false);

    final WorkCapture.Captured<int[][]> stored = cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        return CAPTURE.call(() -> storedEntries(reader));
      }
    });
    final WorkCapture.Captured<int[][]> looked = cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        assertNull(RevertLineage.of(reader), "no revert: nothing is created to complete histories");
        return CAPTURE.call(() -> histories(reader));
      }
    });
    for (int member = 0; member < MEMBERS; member++) {
      assertArrayEquals(stored.result()[member], looked.result()[member], "member " + member);
    }
    assertArrayEquals(new int[] {1, 2, 3, 4, 6}, looked.result()[0], "fixture: a member written in every commit");
    stored.work().assertAtLeast(PAGE_READS, 1, "the control must read the index from storage");
    looked.work()
          .assertExactly(PAGE_READS, stored.work().of(PAGE_READS),
              "a history read without a revert reads the pages of one stored lookup and no other");

    // Warm: the lookup allocates what the stored read allocates (the record it decodes), no more.
    cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        final long storedBytes = allocated(() -> storedEntries(reader));
        final long lookedBytes = allocated(() -> histories(reader));
        final long calls = (long) WARM_ROUNDS * MEMBERS;
        assertTrue(lookedBytes - storedBytes < calls * ZeroAllocationBudget.LARGEST_MINIMAL_OBJECT_BYTES,
            "a history read without a revert allocates no object per node: " + lookedBytes + " bytes against "
                + storedBytes + " for the stored read, over " + calls + " lookups");
        report("history lookups without a revert: " + calls + " warm lookups allocate " + lookedBytes
            + " bytes, the stored read " + storedBytes);
        return null;
      }
    });
  }

  @Test
  void afterARevertAHistoryReadPaysForTheRevertAndOnlyThen() throws Exception {
    final Path path = write("reverted", true);

    final WorkCapture.Captured<int[][]> stored = cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        return CAPTURE.call(() -> storedEntries(reader));
      }
    });
    final WorkCapture.Captured<int[][]> looked = cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        assertNotNull(RevertLineage.of(reader), "fixture: revision 7 published a revert");
        return CAPTURE.call(() -> histories(reader));
      }
    });
    assertArrayEquals(new int[] {1, 2}, stored.result()[0], "fixture: the revert republished the entry of revision 2");
    assertArrayEquals(new int[] {1, 2, 3, 4, 6, 7}, looked.result()[0], "the completed history");
    looked.work()
          .assertAtLeast(PAGE_READS, stored.work().of(PAGE_READS) + 1,
              "the control: completing a history reads the revision before the revert as well");

    cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        final long storedBytes = allocated(() -> storedEntries(reader));
        final long lookedBytes = allocated(() -> histories(reader));
        final long calls = (long) WARM_ROUNDS * MEMBERS;
        assertTrue(lookedBytes - storedBytes >= calls * ZeroAllocationBudget.LARGEST_MINIMAL_OBJECT_BYTES,
            "the control: a completed history is a new array, so the allocation measure is live");
        report("history lookups after a revert: " + calls + " warm lookups allocate " + lookedBytes
            + " bytes, the stored read " + storedBytes);
        return null;
      }
    });
  }

  @Test
  void withoutARevertAnAxisReadsThePagesOfTheRevisionsUpToTheFirstWithoutTheNode() throws Exception {
    final Path path = write("plain-axes", false);
    // The removed member is in revisions 1 to 4 of 6.
    assertAxisCostsTheWalk(path, 2, at -> new FutureAxis<>(at.getResourceSession(), at, IncludeSelf.NO), false,
        new int[] {3, 4, 5}, List.of(3, 4));
    assertAxisCostsTheWalk(path, 3, at -> new PastAxis<>(at.getResourceSession(), at, IncludeSelf.NO), false,
        new int[] {2, 1}, List.of(2, 1));
    // The all-time axis has always read the stored history once, to start at the creating revision.
    assertAxisCostsTheWalk(path, 3, at -> new AllTimeAxis<>(at.getResourceSession(), at), true,
        new int[] {1, 2, 3, 4, 5}, List.of(1, 2, 3, 4));
  }

  @Test
  void afterARevertAForwardAxisReadsTheRootsOfTheReverts() throws Exception {
    final Path path = write("reverted-axes", true);
    // Revision 7 reverts to revision 2 and brings the removed member back.
    final WorkCapture.Captured<List<Integer>> walk = cold(path, session -> {
      try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx(2)) {
        assertTrue(at.moveTo(REMOVED));
        return CAPTURE.call(() -> open(session, REMOVED, new int[] {3, 4, 5}));
      }
    });
    final WorkCapture.Captured<List<Integer>> axis = cold(path, session -> {
      try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx(2)) {
        assertTrue(at.moveTo(REMOVED));
        return CAPTURE.call(() -> drain(new FutureAxis<>(session, at, IncludeSelf.NO)));
      }
    });
    assertEquals(List.of(3, 4), walk.result());
    assertEquals(List.of(3, 4, 7), axis.result(), "the axis follows the node across the gap");
    axis.work()
        .assertAtLeast(PAGE_READS, walk.work().of(PAGE_READS) + 1,
            "the control: the axis reads the root of the newest revision to find the revert, and opens it");
  }

  /**
   * The axis, cold, against the same revisions opened one by one, cold.
   *
   * @param readsStoredHistory whether the axis read the stored history of the node before it walked
   */
  private void assertAxisCostsTheWalk(final Path path, final int start,
      final Function<JsonNodeReadOnlyTrx, AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx>> axisOf,
      final boolean readsStoredHistory, final int[] revisionsOpened, final List<Integer> yielded) throws Exception {
    final WorkCapture.Captured<List<Integer>> walk = cold(path, session -> {
      try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx(start)) {
        assertTrue(at.moveTo(REMOVED));
        return CAPTURE.call(() -> {
          if (readsStoredHistory) {
            assertNotNull(at.getStorageEngineReader().getRecord(REMOVED, IndexType.RECORD_TO_REVISIONS, 0));
          }
          return open(session, REMOVED, revisionsOpened);
        });
      }
    });
    final WorkCapture.Captured<List<Integer>> axis = cold(path, session -> {
      try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx(start)) {
        assertTrue(at.moveTo(REMOVED));
        return CAPTURE.call(() -> drain(axisOf.apply(at)));
      }
    });
    assertEquals(yielded, walk.result(), "fixture: the walk finds the node where the axis must");
    assertEquals(yielded, axis.result());
    walk.work().assertAtLeast(PAGE_READS, 1, "the control must read pages from storage");
    axis.work()
        .assertExactly(PAGE_READS, walk.work().of(PAGE_READS),
            "an axis without a revert reads the pages of the revisions up to the first without the node");
  }

  /** What the axes did before reverts were handled: open the revisions in order, keep the hits. */
  private static List<Integer> open(final JsonResourceSession session, final long key, final int[] revisions) {
    final List<Integer> holding = new ArrayList<>();
    for (final int revision : revisions) {
      try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx(revision)) {
        if (at.moveTo(key)) {
          holding.add(revision);
        }
      }
    }
    return holding;
  }

  private static List<Integer> drain(final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis) {
    final List<Integer> revisions = new ArrayList<>();
    try (axis) {
      while (axis.hasNext()) {
        final JsonNodeReadOnlyTrx at = axis.next();
        revisions.add(at.getRevisionNumber());
        at.close();
      }
    }
    return revisions;
  }

  /** The lookup as it was before reverts were handled: the stored record, nothing else. */
  private static int[][] storedEntries(final StorageEngineReader reader) {
    final int[][] entries = new int[MEMBERS][];
    for (int member = 0; member < MEMBERS; member++) {
      entries[member] = ((RevisionReferencesNode) reader.getRecord(FIRST_MEMBER + member, IndexType.RECORD_TO_REVISIONS,
          0)).getRevisions();
    }
    return entries;
  }

  private static int[][] histories(final StorageEngineReader reader) {
    final int[][] histories = new int[MEMBERS][];
    for (int member = 0; member < MEMBERS; member++) {
      histories[member] = RecordRevisionsLookup.revisionsFor(reader, FIRST_MEMBER + member);
    }
    return histories;
  }

  private static volatile Object sink;

  /**
   * The bytes this thread allocates in {@code WARM_ROUNDS} rounds of {@code lookups}, after as many
   * to warm up.
   */
  private static long allocated(final Supplier<int[][]> lookups) {
    final ThreadMXBean bean = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    for (int round = 0; round < WARM_ROUNDS; round++) {
      sink = lookups.get();
    }
    final long before = bean.getThreadAllocatedBytes(thread);
    for (int round = 0; round < WARM_ROUNDS; round++) {
      sink = lookups.get();
    }
    return bean.getThreadAllocatedBytes(thread) - before;
  }

  private static void report(final String line) {
    if (Boolean.getBoolean(WorkCapture.PRINT_PROPERTY)) {
      System.out.println("[work budget] " + line);
    }
  }

  @FunctionalInterface
  private interface SessionAction<T> {
    T apply(JsonResourceSession session) throws Exception;
  }

  /** Run {@code action} on a session opened after every cache was dropped. */
  private static <T> T cold(final Path path, final SessionAction<T> action) throws Exception {
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      return action.apply(session);
    }
  }

  /**
   * Six revisions without a revert: 1 creates the members, 2 to 4 and 6 write each of them, 5 removes
   * one. With {@code revert}, revision 7 reverts to revision 2.
   */
  private Path write(final String name, final boolean revert) {
    final Path path = directory.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                              .storageType(StorageType.FILE_CHANNEL)
                                                              .storeNodeHistory(true)
                                                              .build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertObjectAsFirstChild();
        for (int member = 0; member < MEMBERS; member++) {
          assertTrue(writer.moveTo(1));
          writer.insertObjectRecordAsLastChild("m" + member, new StringValue("1"));
          assertEquals(FIRST_MEMBER + member, writer.getNodeKey());
        }
        writer.commit(); // 1
        for (int revision = 2; revision <= 6; revision++) {
          if (revision == 5) {
            assertTrue(writer.moveTo(REMOVED));
            writer.remove();
          } else {
            for (int member = 0; member < MEMBERS; member++) {
              if (writer.moveTo(FIRST_MEMBER + member)) {
                writer.setStringValue(Integer.toString(revision));
              }
            }
          }
          writer.commit(); // 2 to 6
        }
        if (revert) {
          writer.revertTo(2);
          writer.commit(); // 7
        }
      }
    }
    return path;
  }
}
