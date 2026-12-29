package io.sirix.budget;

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
import io.sirix.axis.temporal.PrefetchedAllTimeAxis;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.index.IndexType;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.io.StorageType;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
 * from storage; every measurement starts cold. The allocation half of the rule is
 * {@link NodeHistoryReadAllocationBudgetTest}, in the JVM without a top compilation tier.
 */
@Verifies("VER-207")
@Verifies("VER-208")
@Isolated
final class NodeHistoryReadWorkBudgetTest {

  static final String RESOURCE = "resource";

  static final int MEMBERS = 64;

  /** Members are keys 2 to {@code MEMBERS + 1}; key 1 is the object. */
  private static final long FIRST_MEMBER = 2;

  /** The member removed in revision 5. */
  private static final long REMOVED = FIRST_MEMBER + 7;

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
    final Path path = write(directory.resolve("plain"), false);

    final WorkCapture.Captured<int[][]> stored = cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        return CAPTURE.call(() -> storedEntries(reader));
      }
    });
    final WorkCapture.Captured<int[][]> looked = cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        assertEquals(0, reader.getActualRevisionRootPage().getLastRevertRevision(), "fixture: no revert");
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
  }

  @Test
  void afterARevertAHistoryReadPaysForTheRevertAndOnlyThen() throws Exception {
    final Path path = write(directory.resolve("reverted"), true);

    final WorkCapture.Captured<int[][]> stored = cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        return CAPTURE.call(() -> storedEntries(reader));
      }
    });
    final WorkCapture.Captured<int[][]> looked = cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        assertEquals(7, reader.getActualRevisionRootPage().getLastRevertRevision(),
            "fixture: revision 7 published a revert");
        return CAPTURE.call(() -> histories(reader));
      }
    });
    assertArrayEquals(new int[] {1, 2}, stored.result()[0], "fixture: the revert republished the entry of revision 2");
    assertArrayEquals(new int[] {1, 2, 3, 4, 6, 7}, looked.result()[0], "the completed history");
    looked.work()
          .assertAtLeast(PAGE_READS, stored.work().of(PAGE_READS) + 1,
              "the control: completing a history reads the revision before the revert as well");
  }

  /** VER-207: the reverts from before a node was created add nothing to the read of its history. */
  @Test
  void afterARevertTheHistoryOfANewNodeCostsTheStoredLookup() throws Exception {
    final Path path = write(directory.resolve("new-node"), true);
    final long created;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      assertTrue(writer.moveTo(1));
      writer.insertObjectRecordAsLastChild("new", new StringValue("1"));
      created = writer.getNodeKey();
      writer.commit(); // 8
    }

    final WorkCapture.Captured<DataRecord> stored = cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        return CAPTURE.call(() -> reader.getRecord(created, IndexType.RECORD_TO_REVISIONS, 0));
      }
    });
    final WorkCapture.Captured<int[]> looked = cold(path, session -> {
      try (final StorageEngineReader reader = session.beginStorageEngineReader()) {
        assertEquals(7, reader.getActualRevisionRootPage().getLastRevertRevision(),
            "fixture: revision 7 published a revert");
        return CAPTURE.call(() -> RecordRevisionsLookup.revisionsFor(reader, created));
      }
    });
    assertNotNull(stored.result());
    assertArrayEquals(new int[] {8}, looked.result());
    stored.work().assertAtLeast(PAGE_READS, 1, "the control must read the index from storage");
    looked.work()
          .assertExactly(PAGE_READS, stored.work().of(PAGE_READS),
              "no revision from before the node was created is read");
  }

  /** VER-207: a revert does not make the first revision of a node dearer than its stored entry. */
  @Test
  void afterARevertTheFirstRevisionCostsTheStoredLookup() throws Exception {
    final Path path = write(directory.resolve("first-revision"), true);

    final WorkCapture.Captured<DataRecord> stored = cold(path, session -> {
      try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx()) {
        assertTrue(at.moveTo(FIRST_MEMBER));
        return CAPTURE.call(
            () -> at.getStorageEngineReader().getRecord(FIRST_MEMBER, IndexType.RECORD_TO_REVISIONS, 0));
      }
    });
    // An all-time axis looks the first revision up when it is created and opens nothing yet.
    final WorkCapture.Captured<AllTimeAxis<JsonNodeReadOnlyTrx, JsonNodeTrx>> looked = cold(path, session -> {
      try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx()) {
        assertTrue(at.moveTo(FIRST_MEMBER));
        final WorkCapture.Captured<AllTimeAxis<JsonNodeReadOnlyTrx, JsonNodeTrx>> created =
            CAPTURE.call(() -> new AllTimeAxis<>(session, at));
        try (final AllTimeAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis = created.result();
            final JsonNodeReadOnlyTrx first = axis.next()) {
          assertEquals(1, first.getRevisionNumber());
        }
        return created;
      }
    });
    assertNotNull(stored.result());
    stored.work().assertAtLeast(PAGE_READS, 1, "the control must read the index from storage");
    looked.work()
          .assertExactly(PAGE_READS, stored.work().of(PAGE_READS),
              "the first revision is read from the stored entry, without the revisions before the reverts");
  }

  /**
   * VER-207: the all-time axis that fetches ahead, which is the one the query functions create,
   * starts at the revision that created the node as the plain one does. Opening revision 1 to the one
   * before the creation cost a transaction for each of them.
   */
  @Test
  void theAllTimeAxisThatFetchesAheadOpensNoRevisionFromBeforeTheNodeWasCreated() throws Exception {
    final Path path = write(directory.resolve("fetch-ahead"), true);
    final long created;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      assertTrue(writer.moveTo(1));
      writer.insertObjectRecordAsLastChild("new", new StringValue("1"));
      created = writer.getNodeKey();
      writer.commit(); // 8
      assertTrue(writer.moveTo(created));
      writer.setStringValue("2");
      writer.commit(); // 9
    }

    final List<Integer> opened = Collections.synchronizedList(new ArrayList<>());
    final List<Integer> yielded = cold(path, session -> {
      final JsonResourceSession observing =
          (JsonResourceSession) Proxy.newProxyInstance(NodeHistoryReadWorkBudgetTest.class.getClassLoader(),
              new Class<?>[] {JsonResourceSession.class}, (proxy, method, arguments) -> {
                if ("beginNodeReadOnlyTrx".equals(method.getName()) && arguments != null
                    && arguments[0] instanceof Integer revision) {
                  opened.add(revision);
                }
                try {
                  return method.invoke(session, arguments);
                } catch (final InvocationTargetException failure) {
                  throw failure.getCause();
                }
              });
      try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx()) {
        assertTrue(at.moveTo(created));
        return drain(new PrefetchedAllTimeAxis<>(observing, at));
      }
    });
    assertEquals(List.of(8, 9), yielded);
    final List<Integer> sorted = new ArrayList<>(opened);
    Collections.sort(sorted);
    assertEquals(List.of(8, 9), sorted, "the revisions the axis opened");
  }

  @Test
  void withoutARevertAnAxisReadsThePagesOfTheRevisionsUpToTheFirstWithoutTheNode() throws Exception {
    final Path path = write(directory.resolve("plain-axes"), false);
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
    final Path path = write(directory.resolve("reverted-axes"), true);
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
  static int[][] storedEntries(final StorageEngineReader reader) {
    final int[][] entries = new int[MEMBERS][];
    for (int member = 0; member < MEMBERS; member++) {
      entries[member] = ((RevisionReferencesNode) reader.getRecord(FIRST_MEMBER + member, IndexType.RECORD_TO_REVISIONS,
          0)).getRevisions();
    }
    return entries;
  }

  static int[][] histories(final StorageEngineReader reader) {
    final int[][] histories = new int[MEMBERS][];
    for (int member = 0; member < MEMBERS; member++) {
      histories[member] = RecordRevisionsLookup.revisionsFor(reader, FIRST_MEMBER + member);
    }
    return histories;
  }

  @FunctionalInterface
  interface SessionAction<T> {
    T apply(JsonResourceSession session) throws Exception;
  }

  /** Run {@code action} on a session opened after every cache was dropped. */
  static <T> T cold(final Path path, final SessionAction<T> action) throws Exception {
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
  static Path write(final Path path, final boolean revert) {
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
