package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.ChangeBasis;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static io.sirix.api.ChangeBasis.CONTINUES;
import static io.sirix.api.ChangeBasis.MIXED;
import static io.sirix.api.ChangeBasis.OVERTAKEN;
import static io.sirix.api.ChangeBasis.REVERTS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-814: what a writer answers about a change that was evaluated on a revision, over a resource
 * with the revisions 1 to 3. A revision that was asked for is a place to start from; one that was
 * not must still have been the newest when the writer was taken.
 */
@Verifies("QRY-814")
final class ChangeBasisTest {

  private static final boolean REQUESTED = true;
  private static final boolean NOT_REQUESTED = false;

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  @BeforeEach
  void threeRevisions() {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    assertTrue(database.createResource(ResourceConfiguration.newBuilder("r").build()));
    session = database.beginResourceSession("r");
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"));
      change(writer);
      writer.commit();
      change(writer);
      writer.commit();
    }
    assertEquals(3, session.getMostRecentRevisionNumber());
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
  }

  private static void change(final JsonNodeTrx writer) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.insertNumberValueAsLastChild(7);
  }

  private static void assertBasis(final ChangeBasis expected, final JsonNodeTrx writer, final int revision,
      final boolean requested) {
    final long node = writer.getNodeKey();
    final int written = writer.getRevisionNumber();
    assertEquals(expected, writer.basisFor(revision, requested), "revision " + revision + " requested=" + requested);
    assertEquals(node, writer.getNodeKey());
    assertEquals(written, writer.getRevisionNumber());
  }

  @Test
  void theNewestRevisionIsContinuedAndAnOlderOneHasToBeAskedFor() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      assertBasis(CONTINUES, writer, 3, NOT_REQUESTED);
      assertBasis(CONTINUES, writer, 3, REQUESTED);
      assertBasis(CONTINUES, writer, writer.getRevisionNumber(), NOT_REQUESTED);
      assertBasis(OVERTAKEN, writer, 2, NOT_REQUESTED);
      assertBasis(OVERTAKEN, writer, 1, NOT_REQUESTED);
      assertBasis(REVERTS, writer, 2, REQUESTED);
      assertBasis(REVERTS, writer, 1, REQUESTED);
    }
  }

  @Test
  void uncommittedChangesAreNotGivenUpForAnotherStart() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      change(writer);
      assertBasis(CONTINUES, writer, 3, NOT_REQUESTED);
      assertBasis(CONTINUES, writer, writer.getRevisionNumber(), REQUESTED);
      assertBasis(MIXED, writer, 1, REQUESTED);
      assertBasis(OVERTAKEN, writer, 1, NOT_REQUESTED);
      writer.rollback();
      assertBasis(REVERTS, writer, 1, REQUESTED);
      assertBasis(CONTINUES, writer, 3, NOT_REQUESTED);
    }
  }

  @Test
  void anUncommittedIndexIsAChange() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      session.getWtxIndexController(writer.getRevisionNumber())
             .createIndexes(Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON)), writer);
      assertBasis(MIXED, writer, 1, REQUESTED);
      writer.commit();
      assertBasis(REVERTS, writer, 1, REQUESTED);
    }
  }

  @Test
  void aCommitOfTheSameWriterOvertakesNobody() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      change(writer);
      writer.commit();
      assertBasis(CONTINUES, writer, 3, NOT_REQUESTED);
      assertBasis(CONTINUES, writer, 4, NOT_REQUESTED);
      assertBasis(OVERTAKEN, writer, 2, NOT_REQUESTED);
      assertBasis(REVERTS, writer, 3, REQUESTED);
      change(writer);
      assertBasis(CONTINUES, writer, 3, NOT_REQUESTED);
      assertBasis(MIXED, writer, 3, REQUESTED);
      writer.rollback();
    }
  }

  @Test
  void afterARevertTheChangesStartFromTheOlderRevision() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.revertTo(1);
      assertBasis(CONTINUES, writer, 1, REQUESTED);
      assertBasis(MIXED, writer, 2, REQUESTED);
      assertBasis(MIXED, writer, 3, NOT_REQUESTED);
      change(writer);
      assertBasis(CONTINUES, writer, 1, REQUESTED);
      writer.commit();
      assertBasis(REVERTS, writer, 1, REQUESTED);
      assertBasis(CONTINUES, writer, 4, NOT_REQUESTED);
      writer.revertTo(1);
      writer.rollback();
      assertBasis(REVERTS, writer, 1, REQUESTED);
      assertBasis(CONTINUES, writer, 4, NOT_REQUESTED);
    }
  }

  @Test
  void aTruncatedHistoryIsTheNewestAgain() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.truncateTo(2);
      // The contract of the truncation: no commit through the writer before its rollback.
      writer.rollback();
      assertBasis(CONTINUES, writer, 2, NOT_REQUESTED);
      assertBasis(OVERTAKEN, writer, 1, NOT_REQUESTED);
      change(writer);
      writer.commit();
      assertBasis(CONTINUES, writer, 2, NOT_REQUESTED);
      assertBasis(CONTINUES, writer, 3, NOT_REQUESTED);
    }
  }

  /** A commit the caller did not ask for does not end the change the writer is making. */
  @Test
  void anAutomaticCommitKeepsTheStart() {
    try (final JsonNodeTrx writer = session.beginNodeTrx(2)) {
      writer.revertTo(1);
      for (int i = 0; i < 5; i++) {
        change(writer);
      }
      assertTrue(session.getMostRecentRevisionNumber() > 3, "nothing was committed automatically");
      assertBasis(CONTINUES, writer, 1, REQUESTED);
      writer.commit();
      assertBasis(REVERTS, writer, 1, REQUESTED);
    }
  }

  /** A revision the writer has committed on the way is its own, whoever reads it. */
  @Test
  void anAutomaticallyCommittedRevisionIsContinued() {
    try (final JsonNodeTrx writer = session.beginNodeTrx(2)) {
      for (int i = 0; i < 5; i++) {
        change(writer);
      }
      final int committed = session.getMostRecentRevisionNumber();
      assertTrue(committed > 3, "nothing was committed automatically");
      assertBasis(CONTINUES, writer, committed, NOT_REQUESTED);
      assertBasis(CONTINUES, writer, 3, NOT_REQUESTED);
      assertBasis(OVERTAKEN, writer, 2, NOT_REQUESTED);
      writer.commit();
    }
  }

  @Test
  void aTimedCommitKeepsTheStart() throws InterruptedException {
    try (final JsonNodeTrx writer = session.beginNodeTrx(20, TimeUnit.MILLISECONDS, AfterCommitState.KEEP_OPEN)) {
      writer.revertTo(1);
      change(writer);
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
      while (session.getMostRecentRevisionNumber() == 3 && System.nanoTime() < deadline) {
        Thread.sleep(5);
      }
      assertTrue(session.getMostRecentRevisionNumber() > 3, "nothing was committed by the timer");
      assertEquals(CONTINUES, writer.basisFor(1, REQUESTED));
      writer.rollback();
    }
  }
}
