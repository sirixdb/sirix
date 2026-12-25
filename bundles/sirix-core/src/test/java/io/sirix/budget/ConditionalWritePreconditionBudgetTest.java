/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.WritePrecondition;
import io.sirix.api.WritePrecondition.InsertionSide;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static io.sirix.budget.EngineWorkCounters.REPLAY;
import static io.sirix.budget.EngineWorkCounters.REPLAY_RECORD_VISITS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-311 work budget (CONV-301): the conditional check reads at most the records of the target
 * subtree in the head revision plus a constant, and a constant number of records for a record-sized
 * target and for an insertion point. Nothing is proportional to the size of the resource, the
 * number of revisions or the distance between the token revision and the head. Bounds are in
 * counted record visits of the cursor, never in time.
 *
 * <p>
 * The fixture, on FILE_CHANNEL with hashing off, is an array of {@value #SIBLINGS} numbers with one
 * object in the middle whose member {@code deep} holds an array of {@value #DEEP_ITEMS} numbers, so
 * the object's subtree has {@value #DEEP_RECORDS} records. A check that scanned its target's
 * siblings or the whole resource would visit a thousand records where the bound allows a dozen.
 * </p>
 *
 * <p>
 * The positive control is the deep subtree itself: with a token older than the head the check must
 * visit every one of its records, so the counter is live and the walk is real. The same subtree
 * with a token at the head, on a writer that has not mutated, is decided without the walk.
 * </p>
 */
final class ConditionalWritePreconditionBudgetTest {

  private static final String RESOURCE = "resource";

  private static final int SIBLINGS = 1_000;

  private static final int DEEP_ITEMS = 298;

  /** The object, its member {@code deep} and the member's items. */
  private static final int DEEP_RECORDS = DEEP_ITEMS + 2;

  /**
   * The cursor moves a constant-work check may make: at most the parent, the anchor, the neighbour
   * (found through the last child for a last-child point, which costs a move there and back) and the
   * move back to where the cursor was, each counted once per delegation level.
   */
  private static final int CONSTANT_VISITS = 16;

  @TempDir
  Path temporary;

  @Test
  @DisplayName("TXN-311: record-sized targets and insertion points cost a constant, a subtree its own records")
  void checkWorkIsBoundedByTheTarget() throws Exception {
    final Path path = temporary.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final long array;
    final long firstItem;
    final long scalar;
    final long deepObject;
    final long lastItem;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                              .storageType(StorageType.FILE_CHANNEL)
                                                              .hashType(HashType.NONE)
                                                              .build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document()), JsonNodeTrx.Commit.NO);
          wtx.commit();
        }
        try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
          rtx.moveToDocumentRoot();
          rtx.moveToFirstChild();
          array = rtx.getNodeKey();
          rtx.moveToFirstChild();
          firstItem = rtx.getNodeKey();
          for (int i = 0; i < 10; i++) {
            rtx.moveToRightSibling();
          }
          scalar = rtx.getNodeKey();
          while (!rtx.hasFirstChild()) {
            rtx.moveToRightSibling();
          }
          deepObject = rtx.getNodeKey();
          assertEquals(DEEP_RECORDS - 1, rtx.getDescendantCount(), "the deep subtree has the size the bounds assume");
          rtx.moveTo(array);
          rtx.moveToLastChild();
          lastItem = rtx.getNodeKey();
        }
        // Thirty more revisions that change one far record: the token of revision 1 is thirty-one
        // revisions behind the head, and nothing in any target below changed.
        for (int revision = 2; revision <= 32; revision++) {
          try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
            wtx.moveTo(lastItem);
            wtx.setNumberValue(revision);
            wtx.commit();
          }
        }
        assertEquals(32, session.getMostRecentRevisionNumber());
      }
    }

    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx wtx = session.beginNodeTrx()) {
      final long id = session.getResourceConfig().getIncarnationId();

      WorkCapture.of(REPLAY)
                 .run(() -> wtx.checkPrecondition(WritePrecondition.subtreeUnchanged(id, 1, scalar)))
                 .assertBetween(REPLAY_RECORD_VISITS, 1, CONSTANT_VISITS,
                     "a record-sized target must not read its siblings, its parent's subtree or older revisions");

      WorkCapture.of(REPLAY)
                 .run(() -> wtx.checkPrecondition(
                     WritePrecondition.insertionPointUnchanged(id, 1, array, scalar, InsertionSide.RIGHT_SIBLING)))
                 .assertBetween(REPLAY_RECORD_VISITS, 1, CONSTANT_VISITS,
                     "a sibling insertion point reads its parent, anchor and neighbour, not the child list");

      WorkCapture.of(REPLAY)
                 .run(() -> wtx.checkPrecondition(
                     WritePrecondition.insertionPointUnchanged(id, 1, array, firstItem, InsertionSide.LEFT_SIBLING)))
                 .assertBetween(REPLAY_RECORD_VISITS, 1, CONSTANT_VISITS,
                     "a point before the first child has no neighbour to read");

      WorkCapture.of(REPLAY)
                 .run(() -> wtx.checkPrecondition(
                     WritePrecondition.insertionPointUnchanged(id, 1, array, array, InsertionSide.FIRST_CHILD)))
                 .assertBetween(REPLAY_RECORD_VISITS, 1, CONSTANT_VISITS,
                     "a first-child point of a thousand-item array reads the array and its first child");

      WorkCapture.of(REPLAY)
                 .run(() -> wtx.checkPrecondition(WritePrecondition.resourceUnchanged(id, 32)))
                 .assertZero(REPLAY_RECORD_VISITS, "the resource-level form compares two revision numbers");

      // Positive control: a token behind the head walks the subtree, every record of it and no more
      // than its records and the climbs back to their parents.
      WorkCapture.of(REPLAY)
                 .run(() -> wtx.checkPrecondition(WritePrecondition.subtreeUnchanged(id, 1, deepObject)))
                 .assertBetween(REPLAY_RECORD_VISITS, DEEP_RECORDS, 4L * DEEP_RECORDS + CONSTANT_VISITS,
                     "a subtree check reads the subtree's records, not the thousand siblings around it");

      // Cheaper equivalent evidence: a token at the head on a writer that has not mutated.
      WorkCapture.of(REPLAY)
                 .run(() -> wtx.checkPrecondition(WritePrecondition.subtreeUnchanged(id, 32, deepObject)))
                 .assertBetween(REPLAY_RECORD_VISITS, 1, CONSTANT_VISITS,
                     "a token at the head needs no walk while the writer holds no pending change");
    }
  }

  private static String document() {
    final StringBuilder json = new StringBuilder(8 * SIBLINGS).append('[');
    for (int i = 0; i < SIBLINGS / 2; i++) {
      json.append(i).append(',');
    }
    json.append("{\"deep\":[");
    for (int i = 0; i < DEEP_ITEMS; i++) {
      json.append(i == 0
          ? ""
          : ",").append(i);
    }
    json.append("]}");
    for (int i = 0; i < SIBLINGS / 2; i++) {
      json.append(',').append(i);
    }
    return json.append(']').toString();
  }
}
