package io.sirix.query.node;

import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.node.xml.XmlSubtreeDescription;
import io.sirix.access.trx.node.xml.XmlStoredDeweyIds;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.node.SirixDeweyID;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Moving a labelled subtree and selecting the resulting revision share one resource.
 */
final class XmlMoveSelectionHistoryTest {
  private static final Instant FUTURE = Instant.parse("2100-01-01T00:00:00Z");
  private static final String SUBTREE = "<x xmlns:p='urn:p' p:a='one'><p:c xmlns:q='urn:q' q:b='two'/></x>";
  private static final String ORIGINAL = "<s>" + SUBTREE + "<y/></s>";
  private static final String MOVED = "<s><y>" + SUBTREE + "</y></s>";

  @TempDir
  Path directory;

  @Test
  @Verifies("JAPI-305")
  @Verifies("QRY-805")
  void movesFollowHistoryAcrossUndoAndReopen() {
    final int oldRevision;
    final int moveRevision;
    final int undoRevision;
    final List<String> oldOracle;
    final List<String> movedOracle;
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).storeDeweyIds(true).build()) {
      final XmlDBCollection collection = createDocument(store, "source", ORIGINAL);
      oldOracle = fresh(store, "old", ORIGINAL);
      movedOracle = fresh(store, "moved", MOVED);
      final var session = collection.getDatabase().beginResourceSession("r");
      oldRevision = session.getMostRecentRevisionNumber();
      final XmlDBNode held = collection.getDocument("r", FUTURE);
      assertDocument(oldOracle, held.getTrx(), "original");
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        final Map<Long, SirixDeweyID> oldIds = assertDocument(oldOracle, writer, "before move");
        assertTrue(writer.moveToDocumentRoot());
        assertTrue(writer.moveToFirstChild());
        final long comment = writer.getNodeKey();
        assertTrue(writer.moveToRightSibling());
        assertTrue(writer.moveToRightSibling());
        final long instruction = writer.getNodeKey();
        assertTrue(writer.moveTo(comment));
        assertTrue(writer.moveToRightSibling());
        assertTrue(writer.moveToFirstChild());
        final long movedKey = writer.getNodeKey();
        assertTrue(writer.moveToRightSibling());
        final long otherKey = writer.getNodeKey();
        writer.moveSubtreeToFirstChild(movedKey);
        final Map<Long, SirixDeweyID> movedIds = assertDocument(movedOracle, writer, "move after commit");
        for (final long key : new long[] {comment, instruction, otherKey}) {
          assertEquals(oldIds.get(key), movedIds.get(key));
        }
        writer.commit();
        moveRevision = session.getMostRecentRevisionNumber();
        assertDocument(movedOracle, collection.getDocument("r", FUTURE).getTrx(), "instant after move");
        assertDocument(oldOracle, held.getTrx(), "held original");

        assertTrue(writer.moveTo(otherKey));
        writer.moveSubtreeToLeftSibling(movedKey);
        assertDocument(oldOracle, writer, "uncommitted second move");
        writer.rollback();
        assertDocument(movedOracle, writer, "rollback");
        assertEquals(moveRevision, session.getMostRecentRevisionNumber());
        writer.revertTo(oldRevision);
        assertDocument(oldOracle, writer, "revert");
        writer.commit();
        undoRevision = session.getMostRecentRevisionNumber();
      }
      assertDocument(oldOracle, collection.getDocument("r", FUTURE).getTrx(), "instant after undo");
    }
    try (
        final BasicXmlDBStore reopened = BasicXmlDBStore.newBuilder().location(directory).storeDeweyIds(true).build()) {
      final XmlDBCollection collection = reopened.lookup("source");
      final XmlDBNode retained = collection.getDocument("r", oldRevision);
      final XmlDBNode moved = collection.getDocument("r", moveRevision);
      final XmlDBNode undone = collection.getDocument("r", undoRevision);
      assertDocument(oldOracle, retained.getTrx(), "reopened original");
      assertDocument(movedOracle, moved.getTrx(), "reopened move");
      assertDocument(oldOracle, undone.getTrx(), "reopened undo");
      assertDocument(oldOracle, collection.getDocument("r", FUTURE).getTrx(), "reopened instant");

      XmlKeptDocumentTest.truncate(retained.getTrx().getResourceSession(), oldRevision, moved, undone);
      final XmlDBNode selected = collection.getDocument("r", FUTURE);
      assertNotSame(retained, selected);
      assertDocument(oldOracle, selected.getTrx(), "selection after truncation");
      assertDocument(oldOracle, retained.getTrx(), "retained original after truncation");
    }
  }

  // Create the document siblings independently of the parser's handling of trailing nodes.
  private static XmlDBCollection createDocument(final BasicXmlDBStore store, final String name, final String xml) {
    final XmlDBCollection collection = store.create(name, "r", new DocumentParser(xml));
    final var session = collection.getDatabase().beginResourceSession("r");
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      assertTrue(writer.moveToDocumentRoot());
      assertTrue(writer.moveToFirstChild());
      writer.insertCommentAsLeftSibling("before");
      assertTrue(writer.moveToRightSibling());
      writer.insertPIAsRightSibling("after", "x");
      writer.commit();
    }
    return collection;
  }

  private static List<String> fresh(final BasicXmlDBStore store, final String name, final String xml) {
    final XmlDBCollection collection = createDocument(store, name, xml);
    final XmlNodeReadOnlyTrx reader = collection.getDocument("r").getTrx();
    XmlStoredDeweyIds.assertFollowDocument(reader, name);
    return XmlSubtreeDescription.describe(reader, 0);
  }

  private static Map<Long, SirixDeweyID> assertDocument(final List<String> expected, final XmlNodeReadOnlyTrx trx,
      final String when) {
    assertEquals(expected, XmlSubtreeDescription.describe(trx, 0), when);
    return XmlStoredDeweyIds.assertFollowDocument(trx, when);
  }
}
