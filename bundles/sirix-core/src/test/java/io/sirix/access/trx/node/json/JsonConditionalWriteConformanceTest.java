package io.sirix.access.trx.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.WritePrecondition;
import io.sirix.api.WritePrecondition.InsertionSide;
import io.sirix.api.WritePrecondition.TargetKind;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixUsageException;
import io.sirix.exception.SirixPreconditionFailedException.Failure;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.function.Consumer;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-311 and JAPI-111 on a JSON resource: the one conditional check of the write transaction,
 * evaluated for each target kind against commits made by other writers in between. Every case runs
 * with node hashing on and off and expects the same verdict, because the predicate is the
 * modification stamp of VER-206 and never a hash.
 *
 * <p>
 * The fixture is committed as revision 1:
 * </p>
 *
 * <pre>
 * {"a":{"x":1,"y":[10,20,30]},"b":"text","c":[],"d":{"deep":{"leaf":"v"}}}
 * </pre>
 *
 * <p>
 * Not covered here: a token revision that retention has pruned (the check never opens the token
 * revision, and no public interface prunes one), and resource replacement, database recreation and
 * backup restore, whose incarnation-id draws IncarnationIdConformanceTest covers; a token of
 * another incarnation is refused here for every target kind.
 * </p>
 */
final class JsonConditionalWriteConformanceTest {

  private static final String RESOURCE = "resource";

  private static final String DOCUMENT =
      "{\"a\":{\"x\":1,\"y\":[10,20,30]},\"b\":\"text\",\"c\":[],\"d\":{\"deep\":{\"leaf\":\"v\"}}}";

  @TempDir
  Path temporary;

  private Database<JsonResourceSession> database;

  private JsonResourceSession session;

  private long incarnationId;

  // Node keys of the fixture, resolved by navigation after the first commit. An object member is one
  // record carrying its name and its value.
  private long rootObject;
  private long memberA;
  private long memberX;
  private long arrayY;
  private long item10;
  private long item20;
  private long item30;
  private long memberB;
  private long arrayC;
  private long memberD;
  private long memberLeaf;

  private void open(final HashType hashType) {
    final Path path = temporary.resolve("db-" + hashType);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).hashType(hashType).build()));
    session = database.beginResourceSession(RESOURCE);
    incarnationId = session.getResourceConfig().getIncarnationId();
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DOCUMENT), JsonNodeTrx.Commit.NO);
      wtx.commit();
    }
    assertEquals(1, session.getMostRecentRevisionNumber());
    try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      rtx.moveToDocumentRoot();
      rootObject = child(rtx, null);
      memberA = child(rtx, "a");
      memberX = child(rtx, "x");
      arrayY = sibling(rtx, "y");
      item10 = child(rtx, null);
      item20 = sibling(rtx, null);
      item30 = sibling(rtx, null);
      assertFalse(rtx.hasRightSibling());
      rtx.moveTo(memberA);
      memberB = sibling(rtx, "b");
      arrayC = sibling(rtx, "c");
      assertFalse(rtx.hasFirstChild());
      memberD = sibling(rtx, "d");
      child(rtx, "deep");
      memberLeaf = child(rtx, "leaf");
      assertEquals("v", rtx.getValue());
    }
  }

  private static long child(final JsonNodeReadOnlyTrx rtx, final String name) {
    assertTrue(rtx.moveToFirstChild());
    return named(rtx, name);
  }

  private static long sibling(final JsonNodeReadOnlyTrx rtx, final String name) {
    assertTrue(rtx.moveToRightSibling());
    return named(rtx, name);
  }

  private static long named(final JsonNodeReadOnlyTrx rtx, final String name) {
    if (name != null) {
      assertEquals(name, rtx.getName().getLocalName());
    }
    return rtx.getNodeKey();
  }

  @AfterEach
  void close() {
    if (session != null) {
      session.close();
    }
    if (database != null) {
      database.close();
    }
  }

  /** A commit by another writer: its own transaction, opened and closed around the mutation. */
  private void foreignCommit(final Consumer<JsonNodeTrx> mutation) {
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      mutation.accept(wtx);
      wtx.commit();
    }
  }

  /** The verdict of a fresh writer: {@code null} when accepted, the failure otherwise. */
  private Failure verdict(final WritePrecondition precondition) {
    final int head = session.getMostRecentRevisionNumber();
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      final long cursor = wtx.getNodeKey();
      try {
        wtx.checkPrecondition(precondition);
        assertEquals(cursor, wtx.getNodeKey(), "an accepted check leaves the cursor where it was");
        return null;
      } catch (final SirixPreconditionFailedException failure) {
        assertEquals(cursor, wtx.getNodeKey(), "a refused check leaves the cursor where it was");
        assertEquals(head, failure.getHeadRevision());
        assertEquals(incarnationId(), failure.getCurrentIncarnationId());
        assertEquals(precondition, failure.getPrecondition());
        assertEquals(precondition.targetKind(), failure.getTargetKind());
        assertEquals(precondition.incarnationId(), failure.getTokenIncarnationId());
        assertEquals(precondition.revision(), failure.getTokenRevision());
        return failure.getFailure();
      }
    } finally {
      assertEquals(head, session.getMostRecentRevisionNumber(), "a check consumes no revision");
    }
  }

  private long incarnationId() {
    return session.getResourceConfig().getIncarnationId();
  }

  private WritePrecondition subtree(final int revision, final long nodeKey) {
    return WritePrecondition.subtreeUnchanged(incarnationId, revision, nodeKey);
  }

  private WritePrecondition insertion(final int revision, final long parent, final long anchor,
      final InsertionSide side) {
    return WritePrecondition.insertionPointUnchanged(incarnationId, revision, parent, anchor, side);
  }

  private WritePrecondition resource(final int revision) {
    return WritePrecondition.resourceUnchanged(incarnationId, revision);
  }

  // ---------------------------------------------------------------------------------------------
  // Subtree target: update, delete or replace of a node.
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a subtree is accepted while nothing below it changed, whatever changed outside it")
  void subtreeAcceptsChangesOutsideIt(final HashType hashType) {
    open(hashType);
    assertNull(verdict(subtree(1, memberA)), "token at the head");

    // Outside the subtree of "a": the sibling value "b" and a record deep below "d". With hashing
    // on, both rewrite the hashes of the common ancestors; hashes are derived and stamp nothing.
    foreignCommit(wtx -> {
      wtx.moveTo(memberB);
      wtx.setStringValue("changed");
    });
    foreignCommit(wtx -> {
      wtx.moveTo(memberLeaf);
      wtx.setStringValue("changed");
    });
    assertEquals(3, session.getMostRecentRevisionNumber());
    assertNull(verdict(subtree(1, memberA)));
    assertNull(verdict(subtree(1, memberX)));
    assertNull(verdict(subtree(1, arrayY)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a subtree is refused when a record in it was updated, and names the head to retry at")
  void subtreeRefusesAChangeBelowItAndTheRetrySucceeds(final HashType hashType) {
    open(hashType);
    foreignCommit(wtx -> {
      wtx.moveTo(item20);
      wtx.setNumberValue(21);
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, memberA)), "an ancestor of the updated record");
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, arrayY)));
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, item20)), "the updated record itself");
    assertNull(verdict(subtree(1, memberX)), "a sibling subtree is untouched");
    assertNull(verdict(subtree(1, item30)), "a sibling of the updated record is untouched");

    // The refusing transaction stays usable: re-read, retry with the head's token, mutate, commit.
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      final SirixPreconditionFailedException failure =
          assertThrows(SirixPreconditionFailedException.class, () -> wtx.checkPrecondition(subtree(1, arrayY)));
      assertEquals(2, failure.getHeadRevision());
      assertEquals(incarnationId, failure.getCurrentIncarnationId());
      wtx.checkPrecondition(subtree(failure.getHeadRevision(), arrayY));
      wtx.moveTo(item20);
      wtx.setNumberValue(22);
      wtx.commit();
    }
    assertEquals(3, session.getMostRecentRevisionNumber(), "the refused check consumed no revision");
    try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      rtx.moveTo(item20);
      assertEquals(22, rtx.getNumberValue().intValue());
    }
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a deleted target is refused as absent")
  void subtreeRefusesADeletedTarget(final HashType hashType) {
    open(hashType);
    foreignCommit(wtx -> {
      wtx.moveTo(memberB);
      wtx.remove();
    });
    assertEquals(Failure.TARGET_ABSENT, verdict(subtree(1, memberB)));
    assertEquals(Failure.TARGET_ABSENT, verdict(subtree(2, memberB)), "absent even for a token at the head");
    assertNull(verdict(subtree(1, memberLeaf)), "a record with no link to the removed one is unchanged");
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a reorder and a move inside the subtree are refused, although no value changed")
  void subtreeRefusesAReorderAndAMove(final HashType hashType) {
    open(hashType);
    // Reorder: [10,20,30] becomes [20,30,10]. A node hash sums its children, so with hashing on the
    // array's hash is the same before and after; the links are rewritten and stamp the records.
    foreignCommit(wtx -> {
      wtx.moveTo(item30);
      wtx.moveSubtreeToRightSibling(item10);
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, arrayY)));
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, memberA)));
    assertNull(verdict(subtree(1, memberX)));

    // A same-depth move out of the array into the empty array "c".
    final int beforeMove = session.getMostRecentRevisionNumber();
    foreignCommit(wtx -> {
      wtx.moveTo(arrayC);
      wtx.moveSubtreeToFirstChild(item20);
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(beforeMove, arrayY)), "the source lost a child");
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(beforeMove, arrayC)), "the destination gained one");
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(beforeMove, item20)), "the moved record was relinked");
    assertNull(verdict(subtree(beforeMove, memberLeaf)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: an empty commit by another writer changes no subtree")
  void subtreeAcceptsAnEmptyForeignCommit(final HashType hashType) {
    open(hashType);
    foreignCommit(wtx -> {
    });
    assertEquals(2, session.getMostRecentRevisionNumber());
    assertNull(verdict(subtree(1, memberA)));
    assertNull(verdict(subtree(1, rootObject)));
    assertEquals(Failure.TARGET_CHANGED, verdict(resource(1)), "but the resource-level form is head > R");
  }

  // ---------------------------------------------------------------------------------------------
  // Insertion point.
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a first-child and a last-child point survive an edit at the other end of the array")
  void childInsertionPointsIgnoreTheOtherEnd(final HashType hashType) {
    open(hashType);
    assertNull(verdict(insertion(1, arrayY, arrayY, InsertionSide.FIRST_CHILD)));
    assertNull(verdict(insertion(1, arrayY, arrayY, InsertionSide.LAST_CHILD)));

    // Append at the end: the last child and the array's child count change, the first child not.
    foreignCommit(wtx -> {
      wtx.moveTo(item30);
      wtx.insertNumberValueAsRightSibling(40);
    });
    assertNull(verdict(insertion(1, arrayY, arrayY, InsertionSide.FIRST_CHILD)), "the first position is unchanged");
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(1, arrayY, arrayY, InsertionSide.LAST_CHILD)),
        "another record now sits at the last position");

    // Prepend at the front: the mirror image, judged from revision 2.
    foreignCommit(wtx -> {
      wtx.moveTo(arrayY);
      wtx.insertNumberValueAsFirstChild(5);
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(2, arrayY, arrayY, InsertionSide.FIRST_CHILD)));
    assertNull(verdict(insertion(2, arrayY, arrayY, InsertionSide.LAST_CHILD)), "the last position is unchanged");
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a child point ignores an update below another child of the same parent")
  void childInsertionPointIgnoresADescendantUpdate(final HashType hashType) {
    open(hashType);
    // "leaf" lies below the only child of "d"; with hashing on its update rewrites the hash of every
    // ancestor, the anchor container included. Derived hash changes stamp nothing.
    foreignCommit(wtx -> {
      wtx.moveTo(memberLeaf);
      wtx.setStringValue("changed");
    });
    assertNull(verdict(insertion(1, memberD, memberD, InsertionSide.FIRST_CHILD)));
    assertNull(verdict(insertion(1, memberD, memberD, InsertionSide.LAST_CHILD)));
    assertNull(verdict(insertion(1, rootObject, rootObject, InsertionSide.FIRST_CHILD)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: an empty container is decided by its own stamp")
  void emptyContainerInsertionPoint(final HashType hashType) {
    open(hashType);
    assertNull(verdict(insertion(1, arrayC, arrayC, InsertionSide.FIRST_CHILD)));
    assertNull(verdict(insertion(1, arrayC, arrayC, InsertionSide.LAST_CHILD)));

    // Edits elsewhere leave the empty array alone.
    foreignCommit(wtx -> {
      wtx.moveTo(memberX);
      wtx.setNumberValue(2);
    });
    assertNull(verdict(insertion(1, arrayC, arrayC, InsertionSide.FIRST_CHILD)));

    // Non-empty, then empty again: the same emptiness as at the token, but the container changed.
    foreignCommit(wtx -> {
      wtx.moveTo(arrayC);
      wtx.insertStringValueAsFirstChild("temporary");
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(1, arrayC, arrayC, InsertionSide.FIRST_CHILD)));
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(1, arrayC, arrayC, InsertionSide.LAST_CHILD)));
    foreignCommit(wtx -> {
      wtx.moveTo(arrayC);
      wtx.moveToFirstChild();
      wtx.remove();
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(1, arrayC, arrayC, InsertionSide.FIRST_CHILD)));
    assertNull(verdict(insertion(session.getMostRecentRevisionNumber(), arrayC, arrayC, InsertionSide.FIRST_CHILD)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a sibling point depends on its anchor and on the neighbour on the insertion side only")
  void siblingInsertionPoints(final HashType hashType) {
    open(hashType);
    assertNull(verdict(insertion(1, arrayY, item10, InsertionSide.RIGHT_SIBLING)));
    assertNull(verdict(insertion(1, arrayY, item20, InsertionSide.LEFT_SIBLING)));

    // The value of the far item 30 changes: neither anchor nor neighbour of the point after 10.
    foreignCommit(wtx -> {
      wtx.moveTo(item30);
      wtx.setNumberValue(31);
    });
    assertNull(verdict(insertion(1, arrayY, item10, InsertionSide.RIGHT_SIBLING)));
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(1, arrayY, item20, InsertionSide.RIGHT_SIBLING)),
        "30 is the neighbour on the insertion side of the point after 20");
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(1, arrayY, item30, InsertionSide.RIGHT_SIBLING)),
        "30 is the anchor of the point after itself");

    // The value of 10 changes: it is the neighbour on the insertion side of the point before 20.
    final int beforeEdit = session.getMostRecentRevisionNumber();
    foreignCommit(wtx -> {
      wtx.moveTo(item10);
      wtx.setNumberValue(11);
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(beforeEdit, arrayY, item20, InsertionSide.LEFT_SIBLING)),
        "10 is the neighbour on the insertion side of the point before 20");
    assertNull(verdict(insertion(beforeEdit, arrayY, item20, InsertionSide.RIGHT_SIBLING)),
        "the point after 20 does not depend on what stands before 20");

    // Another writer inserts exactly there, between 10 and 20.
    final int beforeInsert = session.getMostRecentRevisionNumber();
    foreignCommit(wtx -> {
      wtx.moveTo(item10);
      wtx.insertNumberValueAsRightSibling(15);
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(beforeInsert, arrayY, item10, InsertionSide.RIGHT_SIBLING)));
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(beforeInsert, arrayY, item20, InsertionSide.LEFT_SIBLING)));
    assertNull(verdict(insertion(beforeInsert, arrayY, item30, InsertionSide.RIGHT_SIBLING)),
        "the point after the last item is far from the insert");
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: before the first and after the last child survive an edit at the opposite end")
  void boundarySiblingPointsIgnoreTheOppositeEnd(final HashType hashType) {
    open(hashType);
    // Append after 30: 30 gains a right sibling, 10 is untouched.
    foreignCommit(wtx -> {
      wtx.moveTo(item30);
      wtx.insertNumberValueAsRightSibling(40);
    });
    assertNull(verdict(insertion(1, arrayY, item10, InsertionSide.LEFT_SIBLING)), "before the first child");
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(1, arrayY, item30, InsertionSide.RIGHT_SIBLING)));

    // Prepend before 10: 10 gains a left sibling; judged from revision 2, the end is untouched.
    final long item40;
    try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      rtx.moveTo(item30);
      rtx.moveToRightSibling();
      item40 = rtx.getNodeKey();
    }
    foreignCommit(wtx -> {
      wtx.moveTo(item10);
      wtx.insertNumberValueAsLeftSibling(5);
    });
    assertNull(verdict(insertion(2, arrayY, item40, InsertionSide.RIGHT_SIBLING)), "after the last child");
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(2, arrayY, item10, InsertionSide.LEFT_SIBLING)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a change of the anchor is a conflict even when the insertion side is the same")
  void anchorChangesAreConservativeConflicts(final HashType hashType) {
    open(hashType);
    // The anchor's value changes.
    foreignCommit(wtx -> {
      wtx.moveTo(item20);
      wtx.setNumberValue(21);
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(1, arrayY, item20, InsertionSide.RIGHT_SIBLING)));

    // The anchor's link on the opposite side changes: a record is inserted before 20, the point
    // after 20 still lies between 20 and 30.
    final int beforeInsert = session.getMostRecentRevisionNumber();
    foreignCommit(wtx -> {
      wtx.moveTo(item20);
      wtx.insertNumberValueAsLeftSibling(15);
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(beforeInsert, arrayY, item20, InsertionSide.RIGHT_SIBLING)));

    // The anchor of an object-record point is renamed.
    final int beforeRename = session.getMostRecentRevisionNumber();
    foreignCommit(wtx -> {
      wtx.moveTo(memberB);
      wtx.setObjectKeyName("renamed");
    });
    assertEquals(Failure.TARGET_CHANGED,
        verdict(insertion(beforeRename, rootObject, memberB, InsertionSide.RIGHT_SIBLING)));
    assertEquals(Failure.TARGET_CHANGED,
        verdict(insertion(beforeRename, rootObject, memberA, InsertionSide.RIGHT_SIBLING)),
        "the renamed record is the neighbour on the insertion side");
    assertNull(verdict(insertion(beforeRename, rootObject, arrayC, InsertionSide.RIGHT_SIBLING)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: an anchor that left its parent, or a point whose records are gone, is refused")
  void movedAndAbsentInsertionContext(final HashType hashType) {
    open(hashType);
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(1, arrayC, item10, InsertionSide.RIGHT_SIBLING)),
        "the anchor is not a child of the named parent");
    assertEquals(Failure.TARGET_ABSENT, verdict(insertion(1, 1_000_000L, 1_000_000L, InsertionSide.FIRST_CHILD)));
    assertEquals(Failure.TARGET_ABSENT, verdict(insertion(1, arrayY, 1_000_000L, InsertionSide.LEFT_SIBLING)));

    foreignCommit(wtx -> {
      wtx.moveTo(arrayC);
      wtx.moveSubtreeToFirstChild(item20);
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(1, arrayY, item20, InsertionSide.RIGHT_SIBLING)),
        "the anchor moved to another parent");
    foreignCommit(wtx -> {
      wtx.moveTo(memberA);
      wtx.remove();
    });
    assertEquals(Failure.TARGET_ABSENT, verdict(insertion(1, arrayY, arrayY, InsertionSide.FIRST_CHILD)));
    assertEquals(Failure.TARGET_ABSENT, verdict(insertion(1, arrayY, item10, InsertionSide.RIGHT_SIBLING)));
  }

  // ---------------------------------------------------------------------------------------------
  // Resource target and the gates every target kind passes first.
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: the resource and the document root are unchanged exactly while the head is the token revision")
  void resourceAndDocumentRootTargets(final HashType hashType) {
    open(hashType);
    assertNull(verdict(resource(1)));
    assertNull(verdict(subtree(1, 0L)), "the document root is the resource-level case");
    foreignCommit(wtx -> {
      wtx.moveTo(memberLeaf);
      wtx.setStringValue("changed");
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(resource(1)));
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, 0L)));
    assertNull(verdict(resource(2)));
    assertNull(verdict(subtree(2, 0L)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: an empty document root is decided as the resource, because it keeps no stamp")
  void emptyDocumentRootInsertionPoint(final HashType hashType) {
    open(hashType);
    // Remove the whole document: the document root is empty at the head, and its own stamp could
    // not say since when.
    foreignCommit(wtx -> {
      wtx.moveTo(rootObject);
      wtx.remove();
    });
    assertNull(verdict(insertion(2, 0L, 0L, InsertionSide.FIRST_CHILD)), "empty at the token and at the head");
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(1, 0L, 0L, InsertionSide.FIRST_CHILD)),
        "the document was removed after the token");
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a token of another incarnation is refused for every target kind")
  void incarnationMismatch(final HashType hashType) {
    open(hashType);
    for (final long other : new long[] {incarnationId + 1, ~incarnationId, incarnationId ^ Long.MIN_VALUE}) {
      assertEquals(Failure.INCARNATION_MISMATCH, verdict(WritePrecondition.resourceUnchanged(other, 1)));
      assertEquals(Failure.INCARNATION_MISMATCH, verdict(WritePrecondition.subtreeUnchanged(other, 1, memberX)));
      assertEquals(Failure.INCARNATION_MISMATCH,
          verdict(WritePrecondition.insertionPointUnchanged(other, 1, arrayY, arrayY, InsertionSide.FIRST_CHILD)));
    }
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a truncate ends the history its tokens belong to, even at a coincident revision number")
  void truncateInvalidatesTokens(final HashType hashType) {
    open(hashType);
    foreignCommit(wtx -> {
      wtx.moveTo(memberX);
      wtx.setNumberValue(2);
    });
    final long before = incarnationId;
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.truncateTo(1);
      wtx.rollback();
    }
    assertEquals(1, session.getMostRecentRevisionNumber());
    assertNotEquals(before, incarnationId(), "FMT-209: truncate draws a new incarnation id");
    // Revision 1 exists in both histories; the old token names the history that ended.
    assertEquals(Failure.INCARNATION_MISMATCH, verdict(WritePrecondition.resourceUnchanged(before, 1)));
    assertEquals(Failure.INCARNATION_MISMATCH, verdict(WritePrecondition.subtreeUnchanged(before, 1, memberX)));
    assertNull(verdict(WritePrecondition.subtreeUnchanged(incarnationId(), 1, memberX)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a token above the head is refused, not treated as current")
  void revisionAfterHead(final HashType hashType) {
    open(hashType);
    assertEquals(Failure.REVISION_AFTER_HEAD, verdict(resource(2)));
    assertEquals(Failure.REVISION_AFTER_HEAD, verdict(subtree(2, memberX)));
    assertEquals(Failure.REVISION_AFTER_HEAD,
        verdict(insertion(Integer.MAX_VALUE, arrayY, arrayY, InsertionSide.LAST_CHILD)));
    assertNull(verdict(subtree(1, memberX)));
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(0, 0L)),
        "revision 0 is a token revision in range: the resource changed since, the token is not above the head");
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a token from before the last revert is refused for every target kind")
  void revisionBeforeLastRevert(final HashType hashType) {
    open(hashType);
    foreignCommit(wtx -> {
      wtx.moveTo(memberX);
      wtx.setNumberValue(2);
    });
    // Revision 3 republishes revision 1: every record carries its stamp of revision 1 again, so a
    // token of revision 2 would otherwise find nothing newer than itself.
    foreignCommit(wtx -> wtx.revertTo(1));
    assertEquals(3, session.getMostRecentRevisionNumber());
    assertEquals(Failure.REVISION_BEFORE_LAST_REVERT, verdict(subtree(2, memberX)));
    assertEquals(Failure.REVISION_BEFORE_LAST_REVERT, verdict(subtree(1, memberB)));
    assertEquals(Failure.REVISION_BEFORE_LAST_REVERT, verdict(resource(2)));
    assertEquals(Failure.REVISION_BEFORE_LAST_REVERT, verdict(insertion(2, arrayY, arrayY, InsertionSide.FIRST_CHILD)));
    assertNull(verdict(subtree(3, memberX)), "a token of the revert's own revision is current");

    // Every later revision root carries the last-revert revision forward.
    foreignCommit(wtx -> {
      wtx.moveTo(memberB);
      wtx.setStringValue("after the revert");
    });
    assertEquals(Failure.REVISION_BEFORE_LAST_REVERT, verdict(subtree(2, memberX)));
    assertNull(verdict(subtree(3, memberX)));
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(3, memberB)));
  }

  // ---------------------------------------------------------------------------------------------
  // JAPI-111: argument errors, lifecycle errors and the transaction after a check.
  // ---------------------------------------------------------------------------------------------

  @Test
  @DisplayName("JAPI-111: a malformed precondition is an argument error, raised before any transaction sees it")
  void argumentErrors() {
    assertThrows(IllegalArgumentException.class, () -> WritePrecondition.resourceUnchanged(1L, -1));
    assertThrows(IllegalArgumentException.class, () -> WritePrecondition.subtreeUnchanged(1L, -1, 5L));
    assertThrows(IllegalArgumentException.class, () -> WritePrecondition.subtreeUnchanged(1L, 1, -1L));
    assertThrows(IllegalArgumentException.class,
        () -> WritePrecondition.insertionPointUnchanged(1L, 1, -1L, -1L, InsertionSide.FIRST_CHILD));
    assertThrows(IllegalArgumentException.class,
        () -> WritePrecondition.insertionPointUnchanged(1L, 1, 4L, -1L, InsertionSide.LEFT_SIBLING));
    assertThrows(IllegalArgumentException.class,
        () -> WritePrecondition.insertionPointUnchanged(1L, 1, -1L, 4L, InsertionSide.RIGHT_SIBLING));
    assertThrows(NullPointerException.class, () -> WritePrecondition.insertionPointUnchanged(1L, 1, 4L, 4L, null));
    // A child side is anchored at the parent, a sibling side at one of its children.
    assertThrows(IllegalArgumentException.class,
        () -> WritePrecondition.insertionPointUnchanged(1L, 1, 4L, 5L, InsertionSide.FIRST_CHILD));
    assertThrows(IllegalArgumentException.class,
        () -> WritePrecondition.insertionPointUnchanged(1L, 1, 4L, 5L, InsertionSide.LAST_CHILD));
    assertThrows(IllegalArgumentException.class,
        () -> WritePrecondition.insertionPointUnchanged(1L, 1, 4L, 4L, InsertionSide.LEFT_SIBLING));
    assertThrows(IllegalArgumentException.class,
        () -> WritePrecondition.insertionPointUnchanged(1L, 1, 4L, 4L, InsertionSide.RIGHT_SIBLING));
    // The refusal names the keys it rejects: the parent and the wrong anchor of a child side, the
    // parent wrongly given as the anchor of a sibling side.
    final String childSide = assertThrows(IllegalArgumentException.class,
        () -> WritePrecondition.insertionPointUnchanged(1L, 1, 41L, 57L, InsertionSide.FIRST_CHILD)).getMessage();
    assertTrue(childSide.contains("41") && childSide.contains("57"), childSide);
    final String siblingSide = assertThrows(IllegalArgumentException.class,
        () -> WritePrecondition.insertionPointUnchanged(1L, 1, 41L, 41L, InsertionSide.LEFT_SIBLING)).getMessage();
    assertTrue(siblingSide.contains("41") && siblingSide.contains("child"), siblingSide);
  }

  @Test
  @DisplayName("JAPI-111: every unsigned 64-bit incarnation id is a valid token, zero and a set high bit included")
  void everyIncarnationIdIsAccepted() {
    for (final long id : new long[] {0L, 1L, Long.MAX_VALUE, Long.MIN_VALUE, -1L}) {
      final WritePrecondition precondition = WritePrecondition.resourceUnchanged(id, 0);
      assertEquals(id, precondition.incarnationId());
      assertEquals(0, precondition.revision());
      assertEquals(TargetKind.RESOURCE, precondition.targetKind());
    }
    assertTrue(WritePrecondition.resourceUnchanged(-1L, 7).toString().contains("ffffffffffffffff"),
        "the id is unsigned: all bits set prints as sixteen f, not as a negative number");
  }

  @Test
  @DisplayName("JAPI-111: the precondition value reports its token and its target")
  void preconditionValue() {
    final WritePrecondition subtree = WritePrecondition.subtreeUnchanged(9L, 3, 17L);
    assertEquals(TargetKind.SUBTREE, subtree.targetKind());
    assertEquals(17L, subtree.nodeKey());
    assertEquals(-1L, subtree.parentKey());
    assertNull(subtree.side());

    final WritePrecondition point =
        WritePrecondition.insertionPointUnchanged(9L, 3, 4L, 17L, InsertionSide.LEFT_SIBLING);
    assertEquals(TargetKind.INSERTION_POINT, point.targetKind());
    assertEquals(17L, point.nodeKey());
    assertEquals(4L, point.parentKey());
    assertEquals(InsertionSide.LEFT_SIBLING, point.side());
    assertEquals(9L, point.incarnationId());
    assertEquals(3, point.revision());

    final WritePrecondition resource = WritePrecondition.resourceUnchanged(9L, 3);
    assertEquals(-1L, resource.nodeKey());
    assertEquals(-1L, resource.parentKey());
    assertNull(resource.side());

  }

  @Test
  @DisplayName("JAPI-111: the failure names the target kind, the token, and the resource's incarnation and head")
  void failureMessage() {
    open(HashType.NONE);
    foreignCommit(wtx -> {
      wtx.moveTo(memberX);
      wtx.setNumberValue(2);
    });
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      final String hex = ResourceConfiguration.formatIncarnationId(incarnationId);
      final String changed = assertThrows(SirixPreconditionFailedException.class,
          () -> wtx.checkPrecondition(subtree(1, memberX))).getMessage();
      assertTrue(changed.contains("subtree of node " + memberX), changed);
      assertTrue(changed.contains("since revision 1 of incarnation " + hex), changed);
      assertTrue(changed.contains("is at revision 2 of incarnation " + hex), changed);

      final String point = assertThrows(SirixPreconditionFailedException.class,
          () -> wtx.checkPrecondition(insertion(9, arrayY, item10, InsertionSide.RIGHT_SIBLING))).getMessage();
      assertTrue(point.contains("RIGHT_SIBLING insertion point at node " + item10 + " under parent " + arrayY), point);
      assertTrue(point.contains(Failure.REVISION_AFTER_HEAD.description()), point);
      for (final Failure failure : Failure.values()) {
        assertFalse(failure.description().isBlank(), failure + " says what failed");
      }

      final long other = ~incarnationId;
      final String mismatch = assertThrows(SirixPreconditionFailedException.class,
          () -> wtx.checkPrecondition(WritePrecondition.resourceUnchanged(other, 1))).getMessage();
      assertTrue(
          mismatch.contains(
              "resource unchanged since revision 1 of incarnation " + ResourceConfiguration.formatIncarnationId(other)),
          mismatch);
      assertTrue(mismatch.contains(Failure.INCARNATION_MISMATCH.description()), mismatch);
      assertTrue(mismatch.contains(hex), mismatch);
    }
  }

  @Test
  @DisplayName("JAPI-111: a closed writer rejects the check as a lifecycle error, not as a failed precondition")
  void closedWriter() {
    open(HashType.NONE);
    final JsonNodeTrx wtx = session.beginNodeTrx();
    wtx.close();
    assertThrows(IllegalStateException.class, () -> wtx.checkPrecondition(resource(1)));
    try (final JsonNodeTrx open = session.beginNodeTrx()) {
      assertThrows(NullPointerException.class, () -> open.checkPrecondition(null));
    }
  }

  @Test
  @DisplayName("JAPI-111: a rollback-only writer refuses the check as a usage error until it is rolled back")
  void rollbackOnlyWriter() {
    open(HashType.NONE);
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.markRollbackOnly(new IllegalStateException("a failed atomic operation"));
      // TXN-308: no guarded mutation could follow, and the check must not be answered from a
      // half-applied state. The refusal is a lifecycle error, not a failed precondition.
      assertThrows(SirixUsageException.class, () -> wtx.checkPrecondition(resource(1)));
      wtx.rollback();
      wtx.checkPrecondition(resource(1));
    }
  }

  @Test
  @DisplayName("JAPI-111: a check on an auto-committing writer leaves its timed commit running")
  void autoCommittingWriter() throws InterruptedException {
    open(HashType.NONE);
    // A timed auto-commit shares the transaction's lock with every operation of the writer.
    try (final JsonNodeTrx wtx = session.beginNodeTrx(100, TimeUnit.MILLISECONDS)) {
      wtx.checkPrecondition(subtree(1, memberA));
      assertEquals(Failure.REVISION_AFTER_HEAD,
          assertThrows(SirixPreconditionFailedException.class, () -> wtx.checkPrecondition(resource(9))).getFailure());
      wtx.moveTo(memberX);
      wtx.setNumberValue(5);
      // A liveness bound, not a timing claim: the timed commit must still get the lock.
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
      while (session.getMostRecentRevisionNumber() == 1 && System.nanoTime() < deadline) {
        Thread.sleep(20);
      }
      // The timer keeps firing every 100ms while the writer is open, so the revision only has a
      // lower bound here: asserting an exact number would be the timing claim ruled out above.
      assertTrue(session.getMostRecentRevisionNumber() >= 2, "the timed commit ran after the checks");
    }
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("JAPI-111: after a mutation and a rollback, a current token is accepted and the guarded write commits")
  void checkAfterRollbackOnTheSameWriter(final HashType hashType) {
    open(hashType);
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.moveTo(memberX);
      wtx.setNumberValue(99);
      // The writer's own uncommitted change counts as a change of the target.
      assertEquals(Failure.TARGET_CHANGED, assertThrows(SirixPreconditionFailedException.class,
          () -> wtx.checkPrecondition(subtree(1, memberA))).getFailure());
      wtx.checkPrecondition(subtree(1, memberB));
      wtx.checkPrecondition(resource(1));
      wtx.rollback();

      wtx.checkPrecondition(subtree(1, memberA));
      wtx.moveTo(memberX);
      wtx.setNumberValue(3);
      wtx.commit();
    }
    assertEquals(2, session.getMostRecentRevisionNumber());
    try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      rtx.moveTo(memberX);
      assertEquals(3, rtx.getNumberValue().intValue());
    }
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("JAPI-111: one writer checks again after its own commit, against the head it then is based on")
  void checkAfterOwnCommit(final HashType hashType) {
    open(hashType);
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.checkPrecondition(subtree(1, memberA));
      wtx.moveTo(memberX);
      wtx.setNumberValue(2);
      wtx.commit();
      // The writer is now based on revision 2.
      assertEquals(Failure.TARGET_CHANGED, assertThrows(SirixPreconditionFailedException.class,
          () -> wtx.checkPrecondition(subtree(1, memberA))).getFailure());
      final SirixPreconditionFailedException resource =
          assertThrows(SirixPreconditionFailedException.class, () -> wtx.checkPrecondition(resource(1)));
      assertEquals(2, resource.getHeadRevision());
      wtx.checkPrecondition(subtree(2, memberA));
      wtx.checkPrecondition(subtree(1, memberB));
      assertEquals(Failure.REVISION_AFTER_HEAD,
          assertThrows(SirixPreconditionFailedException.class, () -> wtx.checkPrecondition(resource(3))).getFailure());
    }
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("JAPI-111: an uncommitted revert refuses every token until it is rolled back")
  void uncommittedRevert(final HashType hashType) {
    open(hashType);
    foreignCommit(wtx -> {
      wtx.moveTo(memberX);
      wtx.setNumberValue(2);
    });
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.revertTo(1);
      assertEquals(Failure.REVISION_BEFORE_LAST_REVERT, assertThrows(SirixPreconditionFailedException.class,
          () -> wtx.checkPrecondition(subtree(2, memberB))).getFailure());
      wtx.rollback();
      wtx.checkPrecondition(subtree(2, memberB));
      wtx.checkPrecondition(subtree(1, memberB));
    }
    assertEquals(2, session.getMostRecentRevisionNumber());
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("JAPI-111: the guarded insert, update and delete commit after an accepted check")
  void guardedMutationsCommit(final HashType hashType) {
    open(hashType);
    try (final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.checkPrecondition(insertion(1, rootObject, memberB, InsertionSide.RIGHT_SIBLING));
      wtx.moveTo(memberB);
      wtx.insertObjectRecordAsRightSibling("inserted", new StringValue("value"));
      wtx.commit();

      wtx.checkPrecondition(subtree(1, memberX));
      wtx.moveTo(memberX);
      wtx.setNumberValue(7);
      wtx.commit();

      wtx.checkPrecondition(subtree(1, memberD));
      wtx.moveTo(memberD);
      wtx.remove();
      wtx.commit();
    }
    assertEquals(4, session.getMostRecentRevisionNumber());
    try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      assertFalse(rtx.moveTo(memberD));
      rtx.moveTo(memberX);
      assertEquals(7, rtx.getNumberValue().intValue());
      rtx.moveTo(memberB);
      rtx.moveToRightSibling();
      assertEquals("inserted", rtx.getName().getLocalName());
    }
  }
}
