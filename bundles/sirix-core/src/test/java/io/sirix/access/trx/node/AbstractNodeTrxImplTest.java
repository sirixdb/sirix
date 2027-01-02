/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node;

import io.brackit.query.atomic.QNm;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountSeam;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.node.interfaces.StructNode;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The descendant counts of one write transaction over its life (TXN-901, TXN-906, TXN-308): they
 * are exact when an operation returns, after a commit the same writer goes on counting, a commit
 * that falls inside an import publishes exact counts, and a rollback discards what a failed
 * operation had collected. A revert reconstructs the same state but is not the recovery TXN-308's
 * rollback-only marker waits for: after a failed operation only a rollback lets the writer work
 * again.
 *
 * <p>
 * These are the cases that depend on the transaction itself: it creates the count state for the
 * document and for the path summary, hands it to the hashing and to the path-summary writer, and
 * has to do so again whenever a commit, a rollback or a revert replaces those. The fixture and its
 * numbers are those of {@link CountsAfterRefusedOperationTest}: nine counted records, the top-level
 * record holds 8, {@code p} 4, {@code q} 2 and {@code t} 2. The conformance tests in
 * {@code io.sirix.counts} state the same requirements over every operation and setting.
 *
 * <p>
 * The last three cases are about the end of a writer: what it reports once the outcome of its
 * commit is unknown (TXN-705), and that work nobody committed is not lost by a close (TXN-305).
 */
final class AbstractNodeTrxImplTest {

  @TempDir
  Path temporary;

  private static String document(final CountModel model) {
    return model == CountModel.JSON
        ? "{\"p\":{\"q\":[1,2],\"k\":true},\"t\":{\"u\":[],\"v\":\"w\"}}"
        : "<r><p><q><a/><b/></q><k/></p><t><u/><v/></t></r>";
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(CountModel.class)
  @DisplayName("TXN-901: one writer keeps exact counts through an import, a commit and the operations after it")
  void oneWriterKeepsExactCountsAcrossCommits(final CountModel model) throws Exception {
    final String context = model.toString();
    final Path database =
        model.create(Files.createDirectories(temporary.resolve("db")), CountModel.Settings.COUNTS_NONE);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      final NodeCursor cursor = (NodeCursor) writer;
      model.importAsFirstChild(writer, document(model));
      cursor.moveToDocumentRoot();
      assertEquals(9, writer.getDescendantCount(), context + ": document root when the import returns");
      model.assertExact(writer, context + ": writer when the import returns");
      writer.commit();

      assertTrue(cursor.moveToFirstChild());
      final long top = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      final long p = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      final long q = cursor.getNodeKey();
      assertTrue(cursor.moveToRightSibling());
      final long k = cursor.getNodeKey();
      assertTrue(cursor.moveTo(p));
      assertTrue(cursor.moveToRightSibling());
      final long t = cursor.getNodeKey();

      // After the commit the same writer goes on: q moves below t and k is removed.
      CountsAfterRefusedOperationTest.moveAndRemove(model, writer, top, p, q, k, t, context);
      writer.commit();
    }
    model.assertEveryRevisionExactAfterColdReopen(database, context);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeReadOnlyTrx first = session.beginNodeReadOnlyTrx(1);
        final NodeReadOnlyTrx second = session.beginNodeReadOnlyTrx(2)) {
      assertEquals(9, first.getDescendantCount(), context + ": document root of revision 1");
      assertEquals(8, second.getDescendantCount(), context + ": document root of revision 2");
    }
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(CountModel.class)
  @DisplayName("TXN-901: an operation stores each count it changes once, and none whose records only changed places below it")
  void anOperationStoresEachChangedCountOnce(final CountModel model) throws Exception {
    CountSeam.requireDiagnostics("TXN-901");
    final String context = model.toString();
    final Path database =
        model.create(Files.createDirectories(temporary.resolve("db")), CountModel.Settings.COUNTS_NONE);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      final NodeCursor cursor = (NodeCursor) writer;

      // The import adds nine records and a path for each name on three levels, one operation.
      CountSeam.resetDiagnostics();
      model.importAsFirstChild(writer, document(model));
      assertOncePerNode(CountSeam.containerCountModifiedKeys(), context + ": containers the import modified");
      assertOncePerNode(CountSeam.pathCountModifiedKeys(), context + ": path-summary nodes the import modified");
      writer.commit();
      cursor.moveToDocumentRoot();
      assertTrue(cursor.moveToFirstChild());
      assertTrue(cursor.moveToFirstChild());
      final long p = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      final long q = cursor.getNodeKey();
      assertTrue(cursor.moveTo(p));
      assertTrue(cursor.moveToRightSibling());
      final long t = cursor.getNodeKey();

      // q and the two records below it leave p and arrive in t. The top-level record and the
      // document root hold what they held, so the move stores the counts of p and t and no other.
      CountSeam.resetDiagnostics();
      CountsAfterRefusedOperationTest.moveToFirstChild(model, writer, q);
      final long[] containers = CountSeam.containerCountModifiedKeys();
      Arrays.sort(containers);
      assertArrayEquals(new long[] {Math.min(p, t), Math.max(p, t)}, containers,
          context + ": containers modified for their count");
      assertOncePerNode(CountSeam.pathCountModifiedKeys(), context + ": path-summary nodes the move modified");
      model.assertExact(writer, context + ": writer after the move");
      writer.commit();
    }
    model.assertEveryRevisionExactAfterColdReopen(database, context);
  }

  private static void assertOncePerNode(final long[] modified, final String context) {
    assertTrue(modified.length > 0, context + ": the operation changed counts");
    assertEquals(modified.length, LongStream.of(modified).distinct().count(),
        context + ": " + Arrays.toString(modified));
  }

  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({"JSON,KEEP_OPEN", "JSON,KEEP_OPEN_ASYNC_COMMIT", "XML,KEEP_OPEN", "XML,KEEP_OPEN_ASYNC_COMMIT"})
  @DisplayName("TXN-901: a commit that falls inside an import publishes exact counts for the document and its path summary")
  void aCommitInsideAnImportPublishesExactCounts(final CountModel model, final AfterCommitState afterCommit)
      throws Exception {
    final String context = model + " " + afterCommit;
    final Path database =
        model.create(Files.createDirectories(temporary.resolve("db")), CountModel.Settings.COUNTS_NONE);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = model.writer(session, 2, afterCommit)) {
      model.importAsFirstChild(writer, document(model));
      ((NodeCursor) writer).moveToDocumentRoot();
      assertEquals(9, writer.getDescendantCount(), context + ": document root when the import returns");
      writer.commit();
    }
    model.assertEveryRevisionExactAfterColdReopen(database, context);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertTrue(session.getMostRecentRevisionNumber() > 2,
          context + ": the import committed on its way, revisions: " + session.getMostRecentRevisionNumber());
      assertEquals(9, reader.getDescendantCount(), context + ": document root of the last revision");
    }
  }

  @ParameterizedTest(name = "{0} {1} recovered by {2}")
  @CsvSource({"JSON,COUNTS_NONE,ROLLBACK", "JSON,COUNTS_NONE,ROLLBACK_THEN_REVERT", "JSON,COUNTS_ROLLING,ROLLBACK",
      "JSON,COUNTS_ROLLING,ROLLBACK_THEN_REVERT", "XML,COUNTS_NONE,ROLLBACK", "XML,COUNTS_NONE,ROLLBACK_THEN_REVERT",
      "XML,COUNTS_ROLLING,ROLLBACK", "XML,COUNTS_ROLLING,ROLLBACK_THEN_REVERT"})
  @DisplayName("TXN-906: a rollback discards a removal that failed half-way, and the same writer counts exactly after it")
  void aHalfDoneRemovalIsDiscarded(final CountModel model, final CountModel.Settings settings, final String recovery)
      throws Exception {
    final String context = model + " " + settings + " recovered by " + recovery;
    final Path database = model.create(Files.createDirectories(temporary.resolve("db")), settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      final NodeCursor cursor = (NodeCursor) writer;
      model.importAsFirstChild(writer, document(model));
      writer.commit();
      final int committed = session.getMostRecentRevisionNumber();
      cursor.moveToDocumentRoot();
      assertTrue(cursor.moveToFirstChild());
      final long top = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      final long p = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      final long q = cursor.getNodeKey();
      assertTrue(cursor.moveToRightSibling());
      final long k = cursor.getNodeKey();
      assertTrue(cursor.moveTo(p));
      assertTrue(cursor.moveToRightSibling());
      final long t = cursor.getNodeKey();

      // The fault, uncommitted: q's right sibling is a record that does not exist. The removal of q
      // starts, drops q's subtree and fails when it turns to that sibling.
      final StorageEngineWriter storage = writer.getStorageEngineWriter();
      final StructNode damaged = storage.prepareRecordForModification(q, IndexType.DOCUMENT, -1);
      damaged.setRightSiblingKey(k + 1_000);
      storage.persistRecord(damaged, IndexType.DOCUMENT, -1);
      assertTrue(cursor.moveTo(q));
      assertThrows(RuntimeException.class, () -> CountsAfterRefusedOperationTest.remove(model, writer),
          context + ": the removal fails half-way");

      // Only a successful rollback ends the rollback-only state the failed removal left behind
      // (TXN-308), so both rows roll back. The second then severs the lineage once more, down to the
      // revision the import published, which rebuilds the same count state a second time.
      writer.rollback();
      if (recovery.equals("ROLLBACK_THEN_REVERT")) {
        writer.revertTo(committed);
      }

      // The fault and the half-done removal are gone, and nothing of them reaches the next operations:
      // each stores its counts when it returns.
      assertEquals(4, CountsAfterRefusedOperationTest.count(writer, p),
          context + ": p after the failed removal was discarded");
      assertEquals(2, CountsAfterRefusedOperationTest.count(writer, t),
          context + ": t after the failed removal was discarded");
      assertEquals(8, CountsAfterRefusedOperationTest.count(writer, top),
          context + ": top-level record after the failed removal was discarded");
      model.assertExact(writer, context + ": writer after the failed removal was discarded");

      CountsAfterRefusedOperationTest.moveAndRemove(model, writer, top, p, q, k, t, context);
      writer.commit();
    }
    model.assertEveryRevisionExactAfterColdReopen(database, context);
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(CountModel.class)
  @DisplayName("TXN-308: a revert leaves a writer rollback-only after a failed removal; only the rollback lets it work again")
  void onlyARollbackLetsAWriterWorkAfterAFailedRemoval(final CountModel model) throws Exception {
    final String context = model.toString();
    final Path database =
        model.create(Files.createDirectories(temporary.resolve("db")), CountModel.Settings.COUNTS_NONE);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      final NodeCursor cursor = (NodeCursor) writer;
      model.importAsFirstChild(writer, document(model));
      writer.commit();
      final int committed = session.getMostRecentRevisionNumber();
      cursor.moveToDocumentRoot();
      assertTrue(cursor.moveToFirstChild());
      final long top = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      final long p = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      final long q = cursor.getNodeKey();
      assertTrue(cursor.moveToRightSibling());
      final long k = cursor.getNodeKey();
      assertTrue(cursor.moveTo(p));
      assertTrue(cursor.moveToRightSibling());
      final long t = cursor.getNodeKey();

      // The same fault as the test above, uncommitted: q's right sibling is a record that does not
      // exist, so the removal of q drops q's subtree and fails when it turns to that sibling.
      final StorageEngineWriter storage = writer.getStorageEngineWriter();
      final StructNode damaged = storage.prepareRecordForModification(q, IndexType.DOCUMENT, -1);
      damaged.setRightSiblingKey(k + 1_000);
      storage.persistRecord(damaged, IndexType.DOCUMENT, -1);
      assertTrue(cursor.moveTo(q));
      assertThrows(RuntimeException.class, () -> CountsAfterRefusedOperationTest.remove(model, writer),
          context + ": the removal fails half-way");

      // The revert returns normally and shows the records the import committed ...
      writer.revertTo(committed);
      assertEquals(4, CountsAfterRefusedOperationTest.count(writer, p), context + ": p after the revert");
      assertEquals(2, CountsAfterRefusedOperationTest.count(writer, t), context + ": t after the revert");
      assertEquals(8, CountsAfterRefusedOperationTest.count(writer, top),
          context + ": top-level record after the revert");

      // ... and the writer stays rollback-only: a mutation and a commit are both refused, because
      // only a successful rollback reconstructs a safe lineage (TXN-308).
      assertTrue(cursor.moveTo(k));
      assertThrows(SirixUsageException.class, () -> CountsAfterRefusedOperationTest.remove(model, writer),
          context + ": a mutation after the revert");
      assertThrows(SirixUsageException.class, writer::commit, context + ": a commit after the revert");

      // The rollback reconstructs it, and the same writer works again on the committed records.
      writer.rollback();
      assertEquals(4, CountsAfterRefusedOperationTest.count(writer, p), context + ": p after the rollback");
      assertEquals(2, CountsAfterRefusedOperationTest.count(writer, t), context + ": t after the rollback");
      assertEquals(8, CountsAfterRefusedOperationTest.count(writer, top),
          context + ": top-level record after the rollback");
      model.assertExact(writer, context + ": writer after the rollback");

      // k leaves p's ancestor chain: one record of the nine is gone.
      assertTrue(cursor.moveTo(k));
      CountsAfterRefusedOperationTest.remove(model, writer);
      assertEquals(3, CountsAfterRefusedOperationTest.count(writer, p), context + ": p after the removal");
      assertEquals(2, CountsAfterRefusedOperationTest.count(writer, t), context + ": t after the removal");
      assertEquals(7, CountsAfterRefusedOperationTest.count(writer, top),
          context + ": top-level record after the removal");
      cursor.moveToDocumentRoot();
      assertEquals(8, writer.getDescendantCount(), context + ": document root after the removal");
      model.assertExact(writer, context + ": writer after the removal");
      writer.commit();
    }
    model.assertEveryRevisionExactAfterColdReopen(database, context);
  }

  /**
   * Clauses 2 and 3: every use names the first failure, including mutations whose refusal preflight
   * would ordinarily inspect the cursor or its neighbours before accounting for a change.
   */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  @Verifies("TXN-705")
  void everyUseOfAWriterWhoseCommitIsUncertainRepeatsItsReport(final Flavor flavor) throws Exception {
    final Path root = temporary.toRealPath();
    final Path database = root.resolve("store");
    try (final ForceFaults faults = ForceFaults.install(root)) {
      FaultedStore.create(database, flavor, StorageType.FILE_CHANNEL);
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, flavor);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
          final NodeReadOnlyTrx source = session.beginNodeReadOnlyTrx()) {
        final NodeTrx writer = session.beginNodeTrx();
        FaultedStore.insert(writer, 1);
        assertTrue(((NodeCursor) source).moveToFirstChild());
        faults.arm(1, Loss.KEPT);
        final CommitOutcomeUnknownException first = assertThrows(CommitOutcomeUnknownException.class, writer::commit);

        try {
          final List<Executable> uses = new ArrayList<>();
          uses.add(writer::awaitPendingAsyncCommit);
          uses.add(writer::commit);
          if (writer instanceof final JsonNodeTrx json) {
            uses.add(() -> json.insertNumberValueAsRightSibling(2));
            uses.add(() -> json.insertNumberValueAsFirstChild(2));
            uses.add(() -> json.insertObjectRecordWithPrimitiveAsFirstChild("field", new StringValue("value")));
            uses.add(() -> json.insertObjectRecordAsLastChild("field", new StringValue("value")));
            uses.add(() -> json.insertObjectRecordAsLastChild("field", ObjectValue.INSTANCE));
            uses.add(() -> json.replaceObjectRecordValue(new StringValue("value")));
            uses.add(() -> json.setStringValue("value"));
            uses.add(() -> json.setNumberValue(2));
            uses.add(() -> json.insertObjectAsLeftSibling());
            uses.add(() -> json.copySubtreeAsRightSibling((JsonNodeReadOnlyTrx) source));
            uses.add(() -> json.moveSubtreeToFirstChild(1));
            uses.add(() -> json.setObjectKeyName("refused"));
          } else {
            final XmlNodeTrx xml = (XmlNodeTrx) writer;
            uses.add(() -> xml.insertNamespace(new QNm("urn:example", "ex", "")));
            uses.add(() -> xml.copySubtreeAsFirstChild((XmlNodeReadOnlyTrx) source));
            uses.add(() -> xml.replaceNode((XmlNodeReadOnlyTrx) source));
            uses.add(() -> xml.setName(new QNm("refused")));
            uses.add(() -> xml.setValue("refused"));
            uses.add(() -> xml.insertElementAsFirstChild(new QNm("refused")));
            uses.add(() -> xml.moveSubtreeToFirstChild(1));
          }
          uses.add(() -> FaultedStore.mutateInPlace(writer));
          assertAll(uses.stream().map(use -> (Executable) () -> {
            final CommitOutcomeUnknownException again = assertThrows(CommitOutcomeUnknownException.class, use);
            assertEquals(first.getRevision(), again.getRevision());
            assertEquals(first.getCommitTimestamp(), again.getCommitTimestamp());
            assertSame(first.getCause(), again.getCause());
            assertFalse(again.isRefusal(), "it is the transaction's own commit");
          }));
        } finally {
          assertDoesNotThrow(writer::close);
          assertTrue(writer.isClosed());
        }
      }
    }
  }

  /** The time limit is a bound on a commit that never comes, not a measurement. */
  @Test
  void aTimedCommitPublishesTheChangeOfAWriterThatDoesNotCommit() throws Exception {
    final Path database = createStore(temporary.toRealPath());
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int published = session.getMostRecentRevisionNumber();
      try (final NodeTrx writer = session.beginNodeTrx(20, TimeUnit.MILLISECONDS, AfterCommitState.KEEP_OPEN)) {
        FaultedStore.insert(writer, 1);
        final long started = System.nanoTime();
        while (session.getMostRecentRevisionNumber() == published) {
          assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(8), "no timed commit was published");
          Thread.sleep(2L);
        }
        writer.rollback();
      }
      assertTrue(FaultedStore.content(session, published + 1).contains("1"));
    }
  }

  @Test
  @Verifies("TXN-506")
  void aWriterHoldsItsLockOnlyDuringAChange() throws Exception {
    final Path database = createStore(temporary.toRealPath());
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx writer = session.beginNodeTrx()) {
      final InternalNodeTrx<?> internal = (InternalNodeTrx<?>) writer;
      internal.assertCanClose();
      assertFalse(internal.pauseChange(), "there is no change that could wait for its input");
      writer.runLocked(() -> assertThrows(IllegalStateException.class, internal::assertCanClose));
      internal.assertCanClose();
    }
  }

  @Test
  @Verifies("TXN-305")
  void aCloseRefusesToLoseUncommittedWork() throws Exception {
    final Path database = createStore(temporary.toRealPath());
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final int published = session.getMostRecentRevisionNumber();
      final NodeTrx writer = session.beginNodeTrx();
      FaultedStore.insert(writer, 1);

      assertThrows(SirixUsageException.class, writer::close);

      assertFalse(writer.isClosed());
      writer.commit();
      writer.close();
      assertEquals(published + 1, session.getMostRecentRevisionNumber(), "the work was still there to commit");
    }
  }

  private static Path createStore(final Path root) {
    final Path database = root.resolve("store");
    FaultedStore.create(database, Flavor.JSON, StorageType.FILE_CHANNEL);
    return database;
  }
}
