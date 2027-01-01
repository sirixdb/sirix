/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What an insert may read to find out whether its name is repeated (TXN-914 clauses 4 and 5):
 * nothing where the answer is known, and the members of an object once where it is not.
 *
 * <p>
 * The control is an object of an earlier transaction that gets a member of a class with other
 * members: there the members are read, so a count of zero elsewhere is not the count of a path that
 * never runs.
 */
@Isolated
final class MemberInsertWorkBudgetTest {

  private static final String RESOURCE = "data";
  private static final int MEMBERS = 200;

  private static final WorkCounter READS = EngineWorkCounters.REPEATED_NAME_MEMBER_READS;
  private static final WorkCounter CHECKED_READS = EngineWorkCounters.REPEATED_NAME_CHECKED_READS;
  private static final WorkCapture CAPTURE = WorkCapture.of(READS, CHECKED_READS);

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private JsonNodeTrx trx;

  @BeforeEach
  void open() {
    final Path path = directory.resolve("member-insert-budget");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
    session = database.beginResourceSession(RESOURCE);
    trx = session.beginNodeTrx();
  }

  @AfterEach
  void close() {
    trx.rollback();
    trx.close();
    session.close();
    database.close();
    Databases.clearGlobalCaches();
  }

  /**
   * An array of an object without members, then one with m0 to m199, then one with the names n0 to
   * n9999.
   */
  private void store() {
    trx.insertSubtreeAsFirstChild(
        JsonShredder.createStringReader("[{}," + object("m", MEMBERS) + "," + object("n", 10_000) + "]"));
  }

  private static String object(final String prefix, final int members) {
    final StringBuilder json = new StringBuilder("{");
    for (int i = 0; i < members; i++) {
      json.append(i == 0
          ? "\""
          : ",\"").append(prefix).append(i).append("\":1");
    }
    return json.append('}').toString();
  }

  private void moveToElement(final int index) {
    trx.moveToDocumentRoot();
    assertTrue(trx.moveToFirstChild());
    assertTrue(trx.moveToFirstChild());
    for (int i = 0; i < index; i++) {
      assertTrue(trx.moveToRightSibling());
    }
  }

  private static void assertReads(final long expected, final WorkCapture.ThrowingAction work, final String reason)
      throws Exception {
    CAPTURE.run(work).assertExactly(READS, expected, reason);
  }

  @Test
  void anImportReadsNoMember() throws Exception {
    assertReads(0, this::store, "an import appends to objects it makes itself");
    assertReads(0, () -> {
      trx.moveToDocumentRoot();
      trx.moveToFirstChild();
      trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(object("m", MEMBERS)));
    }, "nor does an import into a document that has the names already");
  }

  @Test
  void aNewNameAndANewObjectReadNoMember() throws Exception {
    store();
    assertReads(0, () -> {
      moveToElement(1);
      trx.insertObjectRecordAsLastChild("unseen", new NumberValue(1));
    }, "no other member has the class");
    trx.commit();
    assertReads(0, () -> {
      moveToElement(0);
      trx.insertObjectAsRightSibling();
      final long object = trx.getNodeKey();
      for (int i = 0; i < MEMBERS; i++) {
        trx.moveTo(object);
        trx.insertObjectRecordAsFirstChild("m" + i, new NumberValue(i));
      }
    }, "the object is new, so every member of it came in this transaction");
  }

  @Test
  void aNameThatTheCallerLookedUpReadsNoMember() throws Exception {
    store();
    assertReads(0, () -> {
      moveToElement(1);
      ((InternalJsonNodeTrx) trx).insertAbsentMemberAsLastChild("n7", new NumberValue(1), trx.getRevisionNumber() - 1);
    }, "the caller found no member of that name in the revision the transaction continues");
  }

  @Test
  void aReplacementReadsNoMember() throws Exception {
    store();
    assertReads(0, () -> {
      for (int i = 0; i < 20; i++) {
        moveToElement(1);
        trx.moveToFirstChild();
        trx.replaceObjectRecordValue(new NumberValue(i));
      }
    }, "the object lost its only member of the class just before");
  }

  @Test
  void oneInsertIntoAnOldObjectReadsItsMembersOnce() throws Exception {
    store();
    assertReads(MEMBERS, () -> {
      moveToElement(1);
      trx.insertObjectRecordAsLastChild("n7", new NumberValue(1));
    }, "the control: the name is known elsewhere, so each member is looked at");
  }

  /**
   * Only a record that starts in the last 320 bytes of its page is read with a check of each access.
   */
  @Test
  void aStoredMemberIsReadWithOneCheck() throws Exception {
    store();
    trx.commit();
    CAPTURE.run(() -> {
      moveToElement(1);
      trx.insertObjectRecordAsLastChild("n7", new NumberValue(1));
    })
           .assertExactly(READS, MEMBERS, "the control")
           .assertAtMost(CHECKED_READS, 16, "320 bytes hold no more records than this");
  }

  @Test
  void tenThousandInsertsIntoOneOldObjectReadItsMembersTwice() throws Exception {
    store();
    assertReads(2L * MEMBERS + 1, () -> {
      moveToElement(1);
      final long object = trx.getNodeKey();
      for (int i = 0; i < 10_000; i++) {
        trx.moveTo(object);
        trx.insertObjectRecordAsLastChild("n" + i, new NumberValue(i));
      }
    }, "one walk looks for the first name, one keeps the names, and no insert after that walks");
    assertEquals(10_200L, childCount(), "fixture: the inserts reached the object");
  }

  /** TXN-914, clause 5: that a member lies on an unchanged page is found out once as well. */
  @Test
  void insertsIntoAnObjectOfManyPagesReadOnePageOfItOnce() throws Exception {
    store();
    trx.commit();
    CAPTURE.run(() -> {
      moveToElement(2);
      final long object = trx.getNodeKey();
      for (int i = 0; i < MEMBERS; i++) {
        trx.moveTo(object);
        trx.insertObjectRecordAsLastChild("m" + i, new NumberValue(i));
      }
    })
           .assertAtLeast(READS, 1, "the first insert looks")
           .assertAtMost(READS, Constants.NDP_NODE_COUNT, "one page, once");
  }

  private long childCount() {
    moveToElement(1);
    return trx.getChildCount();
  }
}
