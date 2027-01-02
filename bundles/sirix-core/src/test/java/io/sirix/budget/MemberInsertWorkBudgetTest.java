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
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What an insert may read to find out whether its name is repeated (TXN-915 clauses 4 and 5):
 * nothing where the answer is known, and the members of an object once where it is not.
 *
 * <p>
 * The control is an object of an earlier transaction that gets a member of a class with other
 * members: there the members are read, so a count of zero elsewhere is not the count of a path that
 * never runs.
 */
@Isolated
@ParameterizedClass(name = "stored as rows: {0}")
@ValueSource(booleans = {false, true})
final class MemberInsertWorkBudgetTest {

  private static final String RESOURCE = "data";
  private static final int MEMBERS = 200;

  private static final WorkCounter READS = EngineWorkCounters.REPEATED_NAME_MEMBER_READS;
  private static final WorkCounter LONG_STEPS = EngineWorkCounters.REPEATED_NAME_LONG_STEPS;
  private static final WorkCapture CAPTURE = WorkCapture.of(READS, LONG_STEPS);

  @Parameter
  boolean asRows;

  @TempDir
  Path directory;

  private ForcedForms forms;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private JsonNodeTrx trx;

  @BeforeEach
  void open() {
    forms = asRows
        ? ForcedForms.rows()
        : ForcedForms.slotted();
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
    forms.close();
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
      moveToElement(2);
      trx.insertObjectRecordAsLastChild("unseen", new NumberValue(1));
    }, "no member of an older revision has the class");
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

  /** The first member, and those that start in the last 320 bytes of a page. */
  @Test
  void onlyAFewStoredMembersAreReadInTheLongWay() throws Exception {
    store();
    trx.commit();
    CAPTURE.run(() -> {
      moveToElement(1);
      trx.insertObjectRecordAsLastChild("n7", new NumberValue(1));
    })
           .assertExactly(READS, MEMBERS, "the control")
           .assertAtMost(LONG_STEPS, 16, "four changes to other 64 records, and the records in 320 bytes");
  }

  /** The transaction gave m6 another left neighbour, which its page did not have before. */
  @Test
  void aMemberThatCameInTheSameTransactionIsReadAsWell() throws Exception {
    store();
    trx.commit();
    moveToElement(1);
    final long object = trx.getNodeKey();
    trx.moveToFirstChild();
    for (int i = 0; i < 5; i++) {
      trx.moveToRightSibling();
    }
    trx.insertObjectRecordAsRightSibling("fresh", new NumberValue(1));
    assertReads(MEMBERS + 1, () -> {
      trx.moveTo(object);
      trx.insertObjectRecordAsLastChild("n7", new NumberValue(1));
    }, "every member of the transaction's own state");
  }

  @Test
  void aNameThatLeftANewObjectComesBackWithoutARead() throws Exception {
    store();
    trx.commit();
    assertReads(0, () -> {
      moveToElement(0);
      trx.insertSubtreeAsRightSibling(JsonShredder.createStringReader("{\"m1\":1,\"m2\":1,\"m3\":1}"),
          JsonNodeTrx.Commit.NO);
      final long object = trx.getNodeKey();
      for (int i = 0; i < 2; i++) {
        trx.moveTo(object);
        trx.moveToFirstChild();
        trx.remove();
      }
      trx.moveTo(object);
      trx.insertObjectRecordAsLastChild("m1", new NumberValue(1));
    }, "a new object has had m1 once, and it is gone");
  }

  @Test
  void theOnlyMemberOfAClassIsMovedWithoutARead() throws Exception {
    store();
    trx.commit();
    moveToElement(2);
    trx.moveToFirstChild();
    final long moved = trx.getNodeKey();
    assertReads(0, () -> {
      moveToElement(1);
      trx.moveSubtreeToFirstChild(moved);
    }, "no other member has the name, as the count of the class says");
  }

  @Test
  void aRenameToANewNameReadsNoMember() throws Exception {
    store();
    trx.commit();
    assertReads(0, () -> {
      moveToElement(1);
      trx.moveToFirstChild();
      trx.setObjectKeyName("fresh");
    }, "the only member with the old name is the only one with the new name");
  }

  @Test
  void theReadEndsAtTheNameThatIsThere() throws Exception {
    store();
    assertReads(MEMBERS - 7, () -> {
      moveToElement(1);
      trx.insertObjectRecordAsLastChild("m7", new NumberValue(1));
    }, "from the last member back to m7");
  }

  /** Each side of the new member is read by itself. */
  @Test
  void theMembersOfASmallObjectTakeTwoLongStepsForEachSide() throws Exception {
    trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[" + object("m", 10) + ",{\"n\":1}]"));
    trx.commit();
    CAPTURE.run(() -> {
      moveToElement(0);
      trx.insertObjectRecordAsFirstChild("n", new NumberValue(1));
    })
           .assertExactly(READS, 10, "the control")
           .assertAtMost(LONG_STEPS, 3,
               "the 64 records, the neighbour that got a new link, and the first member behind it");
  }

  /** The second insert keeps the classes, which takes one step for each member and no more. */
  @Test
  void theSecondInsertReadsEachMemberInOneStep() throws Exception {
    store();
    trx.commit();
    moveToElement(1);
    final long object = trx.getNodeKey();
    trx.insertObjectRecordAsLastChild("n7", new NumberValue(1));
    CAPTURE.run(() -> {
      trx.moveTo(object);
      trx.insertObjectRecordAsLastChild("n8", new NumberValue(1));
    })
           .assertExactly(READS, MEMBERS + 1, "the control: every member, n7 included")
           .assertAtMost(LONG_STEPS, MEMBERS + 1 + 8, "one for each, and the changes to other 64 records");
  }

  /** A value of many bytes lies on a page of its own, which nobody has to read for the name. */
  @Test
  void aMemberWithALongValueTakesOneStep() throws Exception {
    final String text = "\"" + "long value ".repeat(20_000) + "\"";
    trx.insertSubtreeAsFirstChild(
        JsonShredder.createStringReader("[{\"s\":" + text + ",\"t\":" + text + "},{\"b\":1,\"c\":1}]"));
    trx.commit();
    moveToElement(0);
    final long object = trx.getNodeKey();
    for (final String name : new String[] {"b", "c"}) {
      CAPTURE.run(() -> {
        trx.moveTo(object);
        trx.insertObjectRecordAsFirstChild(name, new NumberValue(1));
      })
             .assertExactly(READS, "b".equals(name)
                 ? 2
                 : 3, "the control: " + name)
             .assertAtMost(LONG_STEPS, "b".equals(name)
                 ? 3
                 : 4, name + ": one for the 64 records, and one for each member");
    }
  }

  /**
   * A full page keeps the members that do not fit beside it. Each of them takes two steps, not more.
   */
  @Test
  void aMemberBesideAFullPageTakesTwoSteps() throws Exception {
    final StringBuilder json = new StringBuilder("[{");
    for (int i = 0; i < 900; i++) {
      json.append("\"m").append(i).append("\":\"").append("0123456789".repeat(40)).append("\",");
    }
    trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json + "\"last\":1},{\"x\":1}]"));
    trx.commit();
    final WorkReport work = CAPTURE.run(() -> {
      moveToElement(0);
      trx.insertObjectRecordAsLastChild("x", new NumberValue(1));
    });
    work.assertExactly(READS, 901, "the control");
    final KeyValueLeafPage page =
        (KeyValueLeafPage) requireNonNull(trx.getStorageEngineWriter().getChangedDocumentPage(0)).getComplete();
    final int beside = page.getSideSlotCount();
    assertTrue(beside > 100, "the control: " + beside);
    work.assertAtLeast(LONG_STEPS, 2L * beside, "a full page")
        .assertAtMost(LONG_STEPS, 2L * beside + 15 + 3, "15 times 64 records, and the members at the end of the page");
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

  /** TXN-915, clause 5: that a member lies on an unchanged page is found out once as well. */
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
