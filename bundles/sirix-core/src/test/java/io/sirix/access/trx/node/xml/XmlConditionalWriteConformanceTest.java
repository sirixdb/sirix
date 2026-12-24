package io.sirix.access.trx.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.WritePrecondition;
import io.sirix.api.WritePrecondition.InsertionSide;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixPreconditionFailedException.Failure;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-311 and JAPI-111 on an XML resource: what XML adds to the JSON cases of
 * {@code JsonConditionalWriteConformanceTest}. A subtree includes the attribute and namespace
 * records of every element in it; inserting or removing one stamps its owner (VER-206), editing a
 * retained one stamps that record. Every case runs with node hashing on and off and expects the
 * same verdict.
 *
 * <p>
 * The fixture is committed as revision 1:
 * </p>
 *
 * <pre>
 * &lt;r&gt;&lt;a k="v" xmlns:p="urn:p"&gt;&lt;x/&gt;&lt;y/&gt;&lt;/a&gt;&lt;b&gt;text&lt;/b&gt;&lt;c/&gt;&lt;/r&gt;
 * </pre>
 */
final class XmlConditionalWriteConformanceTest {

  private static final String RESOURCE = "resource";

  private static final String DOCUMENT = "<r><a k=\"v\" xmlns:p=\"urn:p\"><x/><y/></a><b>text</b><c/></r>";

  @TempDir
  Path temporary;

  private Database<XmlResourceSession> database;

  private XmlResourceSession session;

  private long incarnationId;

  private long elementR;
  private long elementA;
  private long attributeK;
  private long namespaceP;
  private long elementX;
  private long elementY;
  private long elementB;
  private long textOfB;
  private long elementC;

  private void open(final HashType hashType) {
    final Path path = temporary.resolve("db-" + hashType);
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    database = Databases.openXmlDatabase(path);
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).hashType(hashType).build()));
    session = database.beginResourceSession(RESOURCE);
    incarnationId = session.getResourceConfig().getIncarnationId();
    try (final XmlNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(DOCUMENT));
    }
    assertEquals(1, session.getMostRecentRevisionNumber());
    try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      rtx.moveToDocumentRoot();
      elementR = child(rtx, "r");
      elementA = child(rtx, "a");
      assertEquals(1, rtx.getAttributeCount());
      assertEquals(1, rtx.getNamespaceCount());
      assertTrue(rtx.moveToAttribute(0));
      attributeK = rtx.getNodeKey();
      assertTrue(rtx.moveToParent());
      assertTrue(rtx.moveToNamespace(0));
      namespaceP = rtx.getNodeKey();
      assertTrue(rtx.moveToParent());
      elementX = child(rtx, "x");
      elementY = sibling(rtx, "y");
      rtx.moveTo(elementA);
      elementB = sibling(rtx, "b");
      assertTrue(rtx.moveToFirstChild());
      textOfB = rtx.getNodeKey();
      rtx.moveTo(elementB);
      elementC = sibling(rtx, "c");
      assertFalse(rtx.hasFirstChild());
    }
  }

  private static long child(final XmlNodeReadOnlyTrx rtx, final String name) {
    assertTrue(rtx.moveToFirstChild());
    assertEquals(name, rtx.getName().getLocalName());
    return rtx.getNodeKey();
  }

  private static long sibling(final XmlNodeReadOnlyTrx rtx, final String name) {
    assertTrue(rtx.moveToRightSibling());
    assertEquals(name, rtx.getName().getLocalName());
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
  private void foreignCommit(final Consumer<XmlNodeTrx> mutation) {
    try (final XmlNodeTrx wtx = session.beginNodeTrx()) {
      mutation.accept(wtx);
      wtx.commit();
    }
  }

  /** The verdict of a fresh writer: {@code null} when accepted, the failure otherwise. */
  private Failure verdict(final WritePrecondition precondition) {
    final int head = session.getMostRecentRevisionNumber();
    try (final XmlNodeTrx wtx = session.beginNodeTrx()) {
      final long cursor = wtx.getNodeKey();
      try {
        wtx.checkPrecondition(precondition);
        assertEquals(cursor, wtx.getNodeKey(), "an accepted check leaves the cursor where it was");
        return null;
      } catch (final SirixPreconditionFailedException failure) {
        assertEquals(cursor, wtx.getNodeKey(), "a refused check leaves the cursor where it was");
        assertEquals(head, failure.getHeadRevision());
        return failure.getFailure();
      }
    } finally {
      assertEquals(head, session.getMostRecentRevisionNumber(), "a check consumes no revision");
    }
  }

  private WritePrecondition subtree(final int revision, final long nodeKey) {
    return WritePrecondition.subtreeUnchanged(incarnationId, revision, nodeKey);
  }

  private WritePrecondition insertion(final int revision, final long parent, final long anchor,
      final InsertionSide side) {
    return WritePrecondition.insertionPointUnchanged(incarnationId, revision, parent, anchor, side);
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a change outside the subtree is not a conflict")
  void subtreeAcceptsChangesOutsideIt(final HashType hashType) {
    open(hashType);
    assertNull(verdict(subtree(1, elementA)));
    foreignCommit(wtx -> {
      wtx.moveTo(textOfB);
      wtx.setValue("changed");
    });
    assertNull(verdict(subtree(1, elementA)));
    assertNull(verdict(subtree(1, elementX)));
    assertNull(verdict(subtree(1, attributeK)), "an attribute is a record-sized subtree");
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, elementB)));
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, elementR)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: editing a retained attribute is found by scanning the element's attribute records")
  void retainedAttributeEditIsInsideTheSubtree(final HashType hashType) {
    open(hashType);
    foreignCommit(wtx -> {
      wtx.moveTo(attributeK);
      wtx.setValue("w");
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, elementA)), "the owner's subtree includes the attribute");
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, elementR)), "and so does every ancestor's");
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, attributeK)));
    assertNull(verdict(subtree(1, elementX)), "a child element does not include its parent's attributes");
    assertNull(verdict(subtree(1, namespaceP)));

    // A rename of the retained attribute is found the same way.
    foreignCommit(wtx -> {
      wtx.moveTo(attributeK);
      wtx.setName(new QNm("renamed"));
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(2, elementA)));
    assertNull(verdict(subtree(3, elementA)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: an edit to a retained namespace is a change inside its owner's subtree")
  void retainedNamespaceEditIsInsideTheSubtree(final HashType hashType) {
    open(hashType);
    foreignCommit(wtx -> {
      wtx.moveTo(namespaceP);
      wtx.setName(new QNm("urn:q", "q", ""));
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, elementA)), "the owner's subtree includes the namespace");
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, elementR)), "and so does every ancestor's");
    assertNull(verdict(subtree(1, elementX)), "a child element does not include its parent's namespaces");
    assertNull(verdict(subtree(1, elementB)));
    assertNull(verdict(subtree(2, elementA)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: inserting and removing an attribute or a namespace is a change of its owner")
  void attributeAndNamespaceMembership(final HashType hashType) {
    open(hashType);
    // Insertion on a non-root element inside the target.
    foreignCommit(wtx -> {
      wtx.moveTo(elementX);
      wtx.insertAttribute(new QNm("added"), "1");
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, elementA)));
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, elementX)));
    assertNull(verdict(subtree(1, elementY)));

    // Removal: the removed record is gone at the head, the owner's stamp reports it.
    foreignCommit(wtx -> {
      wtx.moveTo(attributeK);
      wtx.remove();
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(2, elementA)));
    assertEquals(Failure.TARGET_ABSENT, verdict(subtree(2, attributeK)));
    assertNull(verdict(subtree(2, elementX)));

    foreignCommit(wtx -> {
      wtx.moveTo(elementY);
      wtx.insertNamespace(new QNm("urn:q", "q", "xmlns"));
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(3, elementY)));
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(3, elementA)));
    assertNull(verdict(subtree(3, elementX)));

    foreignCommit(wtx -> {
      wtx.moveTo(namespaceP);
      wtx.remove();
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(4, elementA)));
    assertEquals(Failure.TARGET_ABSENT, verdict(subtree(4, namespaceP)));
    assertNull(verdict(subtree(5, elementA)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a same-depth move inside the subtree is a conflict although no content changed")
  void sameDepthMove(final HashType hashType) {
    open(hashType);
    // <x/><y/> becomes <y/><x/>.
    foreignCommit(wtx -> {
      wtx.moveTo(elementY);
      wtx.moveSubtreeToRightSibling(elementX);
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, elementA)));
    assertEquals(Failure.TARGET_CHANGED, verdict(subtree(1, elementX)));
    assertNull(verdict(subtree(1, elementB)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: a membership change of an insertion-context element is a conflict, an edit elsewhere is not")
  void insertionContextMembership(final HashType hashType) {
    open(hashType);
    assertNull(verdict(insertion(1, elementR, elementA, InsertionSide.RIGHT_SIBLING)));

    // Far from the point between <a> and <b>: an attribute on <c>, and the value of a retained
    // attribute of the anchor, which is a record of its own and no membership change.
    foreignCommit(wtx -> {
      wtx.moveTo(elementC);
      wtx.insertAttribute(new QNm("far"), "1");
    });
    foreignCommit(wtx -> {
      wtx.moveTo(attributeK);
      wtx.setValue("w");
    });
    assertNull(verdict(insertion(1, elementR, elementA, InsertionSide.RIGHT_SIBLING)));
    assertNull(verdict(insertion(1, elementR, elementB, InsertionSide.LEFT_SIBLING)));

    // The neighbour on the insertion side gains an attribute.
    foreignCommit(wtx -> {
      wtx.moveTo(elementB);
      wtx.insertAttribute(new QNm("near"), "1");
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(3, elementR, elementA, InsertionSide.RIGHT_SIBLING)));
    assertNull(verdict(insertion(4, elementR, elementA, InsertionSide.RIGHT_SIBLING)));

    // The anchor loses its namespace.
    foreignCommit(wtx -> {
      wtx.moveTo(namespaceP);
      wtx.remove();
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(4, elementR, elementA, InsertionSide.RIGHT_SIBLING)));
    assertNull(verdict(insertion(4, elementR, elementC, InsertionSide.LEFT_SIBLING)),
        "the point before <c> has neither the anchor nor a neighbour that changed after revision 4");
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: first-child points of an element, occupied and empty")
  void firstChildInsertionPoints(final HashType hashType) {
    open(hashType);
    assertNull(verdict(insertion(1, elementA, elementA, InsertionSide.FIRST_CHILD)));
    assertNull(verdict(insertion(1, elementC, elementC, InsertionSide.FIRST_CHILD)));

    // A sibling of the first child changes: the first position of <a> does not.
    foreignCommit(wtx -> {
      wtx.moveTo(elementY);
      wtx.insertElementAsRightSibling(new QNm("z"));
    });
    assertNull(verdict(insertion(1, elementA, elementA, InsertionSide.FIRST_CHILD)));

    // Another writer inserts at the first position of <a>, and into the empty <c>.
    foreignCommit(wtx -> {
      wtx.moveTo(elementA);
      wtx.insertElementAsFirstChild(new QNm("first"));
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(2, elementA, elementA, InsertionSide.FIRST_CHILD)));
    foreignCommit(wtx -> {
      wtx.moveTo(elementC);
      wtx.insertElementAsFirstChild(new QNm("only"));
    });
    assertEquals(Failure.TARGET_CHANGED, verdict(insertion(3, elementC, elementC, InsertionSide.FIRST_CHILD)));
    assertNull(verdict(insertion(4, elementC, elementC, InsertionSide.FIRST_CHILD)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("TXN-311: XML has no last-child insert, so a last-child point is refused as unsupported")
  void lastChildIsUnsupported(final HashType hashType) {
    open(hashType);
    try (final XmlNodeTrx wtx = session.beginNodeTrx()) {
      assertThrows(UnsupportedOperationException.class,
          () -> wtx.checkPrecondition(insertion(1, elementA, elementA, InsertionSide.LAST_CHILD)));
      // Unsupported whatever the token says: the refusal does not depend on the resource's state.
      assertThrows(UnsupportedOperationException.class, () -> wtx.checkPrecondition(
          WritePrecondition.insertionPointUnchanged(~incarnationId, 9, elementA, elementA, InsertionSide.LAST_CHILD)));
      wtx.checkPrecondition(insertion(1, elementA, elementA, InsertionSide.FIRST_CHILD));
    }
    // A closed writer is a lifecycle error first, whatever precondition it is handed.
    final XmlNodeTrx closed = session.beginNodeTrx();
    closed.close();
    assertThrows(IllegalStateException.class,
        () -> closed.checkPrecondition(insertion(1, elementA, elementA, InsertionSide.LAST_CHILD)));
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  @DisplayName("JAPI-111: the guarded replace commits after an accepted check, and a stale one is refused")
  void guardedReplace(final HashType hashType) {
    open(hashType);
    foreignCommit(wtx -> {
      wtx.moveTo(attributeK);
      wtx.setValue("w");
    });
    try (final XmlNodeTrx wtx = session.beginNodeTrx()) {
      final SirixPreconditionFailedException stale =
          assertThrows(SirixPreconditionFailedException.class, () -> wtx.checkPrecondition(subtree(1, elementA)));
      assertEquals(2, stale.getHeadRevision());
      wtx.checkPrecondition(subtree(stale.getHeadRevision(), elementA));
      wtx.moveTo(elementA);
      wtx.replaceNode(XmlShredder.createStringReader("<replaced/>"));
      wtx.commit();
    }
    assertEquals(3, session.getMostRecentRevisionNumber());
    try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      assertFalse(rtx.moveTo(elementA));
      rtx.moveTo(elementR);
      rtx.moveToFirstChild();
      assertEquals("replaced", rtx.getName().getLocalName());
    }
  }
}
