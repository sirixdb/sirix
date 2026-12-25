/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import com.sun.management.ThreadMXBean;
import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.WritePrecondition;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.interfaces.immutable.ImmutableNameNode;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.interfaces.immutable.ImmutableValueNode;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.node.json.StringNode;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.StringCompressionType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static io.sirix.access.trx.node.DeweyIdDocuments.assertEveryCursorPositionHasItsStoredDeweyId;
import static io.sirix.access.trx.node.DeweyIdDocuments.beginWriter;
import static io.sirix.access.trx.node.DeweyIdDocuments.createResource;
import static io.sirix.access.trx.node.DeweyIdDocuments.cursor;
import static io.sirix.access.trx.node.DeweyIdDocuments.storedDeweyId;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-114: the DeweyID of a cursor position is the stored one, in read and write transactions of
 * both models, for every node kind, after moves, edits and commits; a node taken from the cursor
 * keeps its DeweyID; and a scan that asks for none copies none.
 */
@Verifies("JAPI-114")
final class CursorDeweyIdTest {

  /** A document of several record pages. */
  private static final int MANY_GROUPS = 300;

  private static final int FEW_GROUPS = 12;

  /** Longer than a record's slot, so writing it relocates the record within its page. */
  private static final String LONG_VALUE = "a longer value ".repeat(40);

  @TempDir
  private Path directory;

  @ParameterizedTest
  @EnumSource(DeweyIdDocuments.class)
  void everyPositionOfAReaderAndAWriterHasItsStoredDeweyId(final DeweyIdDocuments document) {
    try (final Database<?> database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true)) {
      final int nodes;
      try (final NodeTrx writer = beginWriter(session)) {
        document.insert(writer, MANY_GROUPS);
        nodes = assertEveryCursorPositionHasItsStoredDeweyId(writer);
        assertTrue(nodes > 1 << Constants.NDP_NODE_COUNT_EXPONENT, "the document must cross a page");
        writer.commit();
        assertEquals(nodes, assertEveryCursorPositionHasItsStoredDeweyId(writer));
      }
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        assertEquals(nodes, assertEveryCursorPositionHasItsStoredDeweyId(reader));
        assertEquals(kindsOf(document), kindsOnCursor(reader), "the document must hold every node kind");
      }
    }
  }

  @ParameterizedTest
  @EnumSource(DeweyIdDocuments.class)
  void aMoveThatFailsKeepsTheDeweyId(final DeweyIdDocuments document) {
    try (final Database<?> database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true);
        final NodeTrx writer = beginWriter(session)) {
      document.insert(writer, FEW_GROUPS);
      writer.commit();
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        for (final NodeReadOnlyTrx transaction : List.of(reader, writer)) {
          final NodeCursor cursor = cursor(transaction);
          for (long key = 0; key <= transaction.getMaxNodeKey(); key++) {
            final SirixDeweyID stored = storedDeweyId(transaction, key);
            assertTrue(cursor.moveTo(key));
            assertFalse(cursor.moveTo(transaction.getMaxNodeKey() + 1), "no such node in the page");
            assertEquals(stored, transaction.getDeweyID());
            assertTrue(cursor.moveTo(key));
            assertFalse(cursor.moveTo(1L << 40), "no such page");
            assertEquals(stored, transaction.getDeweyID());
            assertEquals(stored, transaction.getDeweyID(), "a second read returns the same");
          }
        }
      }
    }
  }

  /** The check of JAPI-111 walks its target with the cursor of the transaction and moves it back. */
  @ParameterizedTest
  @EnumSource(DeweyIdDocuments.class)
  void aConditionalWriteCheckKeepsTheDeweyIdOfThePosition(final DeweyIdDocuments document) {
    try (final Database<?> database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true);
        final NodeTrx writer = beginWriter(session)) {
      document.insert(writer, FEW_GROUPS);
      writer.commit();
      final int head = session.getMostRecentRevisionNumber();
      final long incarnation = session.getResourceConfig().getIncarnationId();
      // A pending edit makes the check read the records of its target instead of the revision alone.
      editOf(editsOf(document).findFirst().orElseThrow()).accept(writer);
      final NodeCursor cursor = cursor(writer);
      assertTrue(cursor.moveToDocumentRoot() && cursor.moveToFirstChild());
      final long root = cursor.getNodeKey();
      int accepted = 0;
      for (long key = 0; key <= writer.getMaxNodeKey(); key++) {
        final SirixDeweyID stored = storedDeweyId(writer, key);
        assertTrue(cursor.moveTo(key));
        if (key != 0 && isUnchanged(writer, WritePrecondition.subtreeUnchanged(incarnation, head, key))) {
          accepted++;
        }
        assertEquals(key, cursor.getNodeKey());
        assertEquals(stored, writer.getDeweyID(), "node " + key + " after a check of its own subtree");
        assertTrue(cursor.moveTo(key));
        assertFalse(isUnchanged(writer, WritePrecondition.subtreeUnchanged(incarnation, head, root)));
        assertEquals(key, cursor.getNodeKey());
        assertEquals(stored, writer.getDeweyID(), "node " + key + " after a check of the whole tree");
      }
      assertTrue(accepted > 0, "some subtrees must be unchanged");
      writer.rollback();
    }
  }

  private static boolean isUnchanged(final NodeTrx writer, final WritePrecondition precondition) {
    try {
      writer.checkPrecondition(precondition);
      return true;
    } catch (final SirixPreconditionFailedException refused) {
      return false;
    }
  }

  @ParameterizedTest
  @EnumSource(DeweyIdDocuments.class)
  void aNodeKeepsItsDeweyIdAfterMovesEditsAndTheEndOfItsTransaction(final DeweyIdDocuments document) {
    final List<ImmutableNode> nodes = new ArrayList<>();
    final List<SirixDeweyID> expected = new ArrayList<>();
    try (final Database<?> database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true)) {
      try (final NodeTrx writer = beginWriter(session)) {
        document.insert(writer, FEW_GROUPS);
        takeEveryNode(writer, nodes, expected);
        assertDeweyIds(expected, nodes);
        for (final Arguments edit : editsOf(document).toList()) {
          assertTrue(cursor(writer).moveToDocumentRoot());
          editOf(edit).accept(writer);
        }
        assertDeweyIds(expected, nodes);
        writer.commit();
        assertDeweyIds(expected, nodes);
      }
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        takeEveryNode(reader, nodes, expected);
      }
      assertDeweyIds(expected, nodes);
    }
    assertDeweyIds(expected, nodes);
  }

  @ParameterizedTest
  @EnumSource(DeweyIdDocuments.class)
  void withoutStoredDeweyIdsOnlyTheDocumentNodeHasOne(final DeweyIdDocuments document) {
    try (final Database<?> database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, false);
        final NodeTrx writer = beginWriter(session)) {
      document.insert(writer, FEW_GROUPS);
      writer.commit();
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        for (final NodeReadOnlyTrx transaction : List.of(reader, writer)) {
          final NodeCursor cursor = cursor(transaction);
          assertTrue(cursor.moveToDocumentRoot());
          assertEquals(SirixDeweyID.newRootID(), transaction.getDeweyID());
          assertEquals(SirixDeweyID.newRootID(), cursor.getNode().getDeweyID());
          for (long key = 1; key <= transaction.getMaxNodeKey(); key++) {
            assertTrue(cursor.moveTo(key));
            assertNull(transaction.getDeweyID(), "node " + key);
            assertNull(cursor.getNode().getDeweyID(), "node " + key);
          }
        }
      }
    }
  }

  @ParameterizedTest(name = "{0}: {1}")
  @MethodSource("edits")
  void anEditLeavesEveryPositionWithItsCurrentDeweyId(final DeweyIdDocuments document, final Consumer<NodeTrx> edit) {
    try (final Database<?> database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true)) {
      final int nodes;
      try (final NodeTrx writer = beginWriter(session)) {
        document.insert(writer, FEW_GROUPS);
        editAndCompare(writer, edit);
        // The same edit on a page the transaction has to copy first.
        writer.commit();
        assertCursorHasItsStoredDeweyId(writer);
        editAndCompare(writer, edit);
        writer.commit();
        assertCursorHasItsStoredDeweyId(writer);
        nodes = assertEveryCursorPositionHasItsStoredDeweyId(writer);
      }
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        assertEquals(nodes, assertEveryCursorPositionHasItsStoredDeweyId(reader));
      }
    }
  }

  @ParameterizedTest
  @EnumSource(DeweyIdDocuments.class)
  void aSubtreeThatMovesGetsNewDeweyIdsAtEveryPosition(final DeweyIdDocuments document) {
    try (final Database<?> database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true)) {
      try (final NodeTrx writer = beginWriter(session)) {
        document.insert(writer, FEW_GROUPS);
        moveLastGroupToFrontAndCompare(writer);
        writer.commit();
        assertCursorHasItsStoredDeweyId(writer);
        assertEveryCursorPositionHasItsStoredDeweyId(writer);
        // The transaction goes on after its commit, with another storage engine.
        moveLastGroupToFrontAndCompare(writer);
        writer.commit();
      }
      // The same edit on pages the transaction has to copy first.
      try (final NodeTrx writer = beginWriter(session)) {
        moveLastGroupToFrontAndCompare(writer);
        writer.commit();
      }
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        assertEveryCursorPositionHasItsStoredDeweyId(reader);
      }
    }
  }

  private static void moveLastGroupToFrontAndCompare(final NodeTrx writer) {
    final NodeCursor cursor = cursor(writer);
    final long moved = lastGroup(writer);
    assertTrue(cursor.moveTo(moved) && cursor.moveToFirstChild());
    final long child = cursor.getNodeKey();
    final SirixDeweyID childBefore = writer.getDeweyID();
    final ImmutableNode nodeBefore = cursor.getNode();
    moveToFront(writer, moved);
    assertEquals(moved, cursor.getNodeKey());
    assertCursorHasItsStoredDeweyId(writer);
    assertTrue(cursor.moveTo(child));
    assertNotEquals(childBefore, writer.getDeweyID(), "the subtree must have been renumbered");
    assertEquals(childBefore, nodeBefore.getDeweyID());
    assertEveryCursorPositionHasItsStoredDeweyId(writer);
  }

  /**
   * Attributes and namespaces are numbered below their element, those of the moved element itself
   * too.
   */
  @Test
  void anElementThatMovesRenumbersEveryAttributeAndNamespaceOfItsSubtree() {
    try (final Database<?> database = DeweyIdDocuments.XML.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true);
        final XmlNodeTrx writer = (XmlNodeTrx) beginWriter(session)) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("""
          <r><a/><b xmlns:n1="urn:1" xmlns:n2="urn:2" xmlns:n3="urn:3" x="1" y="2" z="3">\
          <c xmlns:m1="urn:1" xmlns:m2="urn:2" xmlns:m3="urn:3" x="1" y="2" z="3"/></b></r>"""), XmlNodeTrx.Commit.No);
      final int nodes = assertEveryCursorPositionHasItsStoredDeweyId(writer);
      moveToFront(writer, lastGroup(writer));
      assertEquals(nodes, assertEveryCursorPositionHasItsStoredDeweyId(writer));
      writer.commit();
      assertEquals(nodes, assertEveryCursorPositionHasItsStoredDeweyId(writer));
    }
  }

  /** A value too large for its page is a record of its own, which a move has to renumber as well. */
  @Test
  void aSubtreeWithLargeValuesThatMovesGetsNewDeweyIds() {
    final String large = "large ".repeat(Constants.MAX_RECORD_SIZE);
    try (final Database<?> database = DeweyIdDocuments.XML.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true)) {
      final int nodes;
      try (final XmlNodeTrx writer = (XmlNodeTrx) beginWriter(session)) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><a/><b x='" + large + "' y='" + large
            + "'><c z='" + large + "'>" + large + "</c><!--" + large + "--></b></r>"), XmlNodeTrx.Commit.No);
        nodes = assertEveryCursorPositionHasItsStoredDeweyId(writer);
        for (final NodeKind moved : List.of(NodeKind.ELEMENT, NodeKind.TEXT, NodeKind.COMMENT)) {
          for (int round = 0; round < 2; round++) {
            // Once on a page of this transaction and once on a page it has to copy first.
            moveToLast(writer, moved);
            final SirixDeweyID before = writer.getDeweyID();
            moveToFront(writer, writer.getNodeKey());
            assertNotEquals(before, writer.getDeweyID());
            assertCursorHasItsStoredDeweyId(writer);
            assertEquals(nodes, assertEveryCursorPositionHasItsStoredDeweyId(writer));
            writer.moveToFirstChild();
            writer.commit();
            assertEquals(nodes, assertEveryCursorPositionHasItsStoredDeweyId(writer));
          }
        }
      }
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          assertEquals(nodes, assertEveryCursorPositionHasItsStoredDeweyId(reader), "revision " + revision);
        }
      }
    }
  }

  /** The name and the value of the cursor's position can be taken as nodes of their own type. */
  @Test
  void aTakenNameNodeOrValueNodeStaysAsItWas() {
    try (final Database<?> database = DeweyIdDocuments.XML.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true);
        final XmlNodeTrx writer = (XmlNodeTrx) beginWriter(session)) {
      DeweyIdDocuments.XML.insert(writer, FEW_GROUPS);
      moveToLast(writer, NodeKind.TEXT);
      writer.setValue("first");
      final ImmutableValueNode value = writer.getValueNode();
      writer.setValue("second");
      assertEquals("first", value.getValue());
      assertEquals("second", writer.getValueNode().getValue());
      assertThrows(IllegalStateException.class, writer::getNameNode);

      moveToLast(writer, NodeKind.ELEMENT);
      writer.setName(new QNm("first"));
      final ImmutableNameNode name = writer.getNameNode();
      final int first = name.getLocalNameKey();
      writer.setName(new QNm("second"));
      assertEquals(first, name.getLocalNameKey());
      assertNotEquals(first, writer.getNameNode().getLocalNameKey());
      assertThrows(IllegalStateException.class, writer::getValueNode);
      writer.rollback();
    }
  }

  /** A commit rewrites the strings it compresses: the record gets shorter and its DeweyID stays. */
  @Test
  void aCommitThatCompressesStringsKeepsTheirDeweyIds() {
    try (final Database<?> database = DeweyIdDocuments.JSON.open(directory.resolve("database"))) {
      database.createResource(ResourceConfiguration.newBuilder(DeweyIdDocuments.RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .stringCompressionType(StringCompressionType.FSST)
                                                   .useDeweyIDs(true)
                                                   .build());
      try (final ResourceSession<?, ?> session = database.beginResourceSession(DeweyIdDocuments.RESOURCE)) {
        final int nodes;
        try (final JsonNodeTrx writer = (JsonNodeTrx) beginWriter(session)) {
          final StringBuilder document = new StringBuilder("[0");
          for (int i = 0; i < MANY_GROUPS; i++) {
            document.append(",\"the first of many similar strings, number ")
                    .append(i)
                    .append("\",{\"member\":\"the member of many similar objects, number ")
                    .append(i)
                    .append("\"}");
          }
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.append(']').toString()),
              JsonNodeTrx.Commit.NO);
          nodes = assertEveryCursorPositionHasItsStoredDeweyId(writer);
          writer.commit();
          assertEquals(EnumSet.of(NodeKind.STRING_VALUE, NodeKind.OBJECT_NAMED_STRING), compressedKinds(writer),
              "the commit must compress strings of both kinds");
          assertEquals(nodes, assertEveryCursorPositionHasItsStoredDeweyId(writer));
          // From here on the pages have a symbol table when an edit reaches them.
          for (final NodeKind kind : List.of(NodeKind.STRING_VALUE, NodeKind.OBJECT_NAMED_STRING)) {
            moveToLast(writer, kind);
            writer.setStringValue("the changed one of many similar strings");
            assertCursorHasItsStoredDeweyId(writer);
            writer.commit();
            assertEquals(nodes, assertEveryCursorPositionHasItsStoredDeweyId(writer));
          }
        }
        for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
          try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
            assertEquals(nodes, assertEveryCursorPositionHasItsStoredDeweyId(reader), "revision " + revision);
          }
        }
      }
    }
  }

  private static Set<NodeKind> compressedKinds(final NodeReadOnlyTrx transaction) {
    final Set<NodeKind> kinds = EnumSet.noneOf(NodeKind.class);
    for (long key = 1; key <= transaction.getMaxNodeKey(); key++) {
      final DataRecord stored = transaction.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
      if (stored instanceof StringNode string && string.isCompressed()
          || stored instanceof ObjectNamedStringNode member && member.isCompressed()) {
        kinds.add((NodeKind) stored.getKind());
      }
    }
    return kinds;
  }

  /** A node taken right after an edit is not the object the next edit of its kind works on. */
  @ParameterizedTest(name = "{0}: {1}")
  @MethodSource("edits")
  void aNodeTakenAfterAnEditStaysAsItWas(final DeweyIdDocuments document, final Consumer<NodeTrx> edit) {
    FrameSlotAllocator.setPoisonOnReleaseForTesting(true);
    try (final Database<?> database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true)) {
      final List<ImmutableNode> nodes = new ArrayList<>();
      final List<SirixDeweyID> expected = new ArrayList<>();
      final List<Long> keys = new ArrayList<>();
      try (final NodeTrx writer = beginWriter(session)) {
        document.insert(writer, FEW_GROUPS);
        for (int round = 0; round < 3; round++) {
          edit.accept(writer);
          keys.add(cursor(writer).getNodeKey());
          expected.add(storedDeweyId(writer, keys.getLast()));
          nodes.add(cursor(writer).getNode());
          assertEquals(cursor(writer).getKind(), nodes.getLast().getKind());
          for (final Arguments other : editsOf(document).toList()) {
            editOf(other).accept(writer);
          }
          moveToFront(writer, lastGroup(writer));
          assertDeweyIds(expected, nodes);
          writer.commit();
          assertDeweyIds(expected, nodes);
        }
      }
      assertDeweyIds(expected, nodes);
      assertEquals(keys, nodes.stream().map(ImmutableNode::getNodeKey).toList());
    } finally {
      FrameSlotAllocator.setPoisonOnReleaseForTesting(false);
    }
  }

  @ParameterizedTest
  @EnumSource(DeweyIdDocuments.class)
  void aTakenNodeHasTheKindOfItsPosition(final DeweyIdDocuments document) {
    try (final Database<?> database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true);
        final NodeTrx writer = beginWriter(session)) {
      document.insert(writer, 1);
      writer.commit();
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        for (final NodeReadOnlyTrx transaction : List.of(reader, writer)) {
          for (long key = 0; key <= transaction.getMaxNodeKey(); key++) {
            assertTrue(cursor(transaction).moveTo(key));
            assertEquals(cursor(transaction).getKind(), cursor(transaction).getNode().getKind(), "node " + key);
          }
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(DeweyIdDocuments.class)
  void aRollbackLeavesTheCursorOnANodeOfTheRevisionItContinuesFrom(final DeweyIdDocuments document) {
    FrameSlotAllocator.setPoisonOnReleaseForTesting(true);
    try (final Database<?> database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true);
        final NodeTrx writer = beginWriter(session)) {
      document.insert(writer, FEW_GROUPS);
      writer.commit();
      final NodeCursor cursor = cursor(writer);
      final long kept = lastGroup(writer);
      final SirixDeweyID stored = storedDeweyId(writer, kept);
      moveToFront(writer, kept);
      assertNotEquals(stored, writer.getDeweyID());
      writer.rollback();
      assertEquals(kept, cursor.getNodeKey());
      assertEquals(stored, writer.getDeweyID());

      if (writer instanceof XmlNodeTrx xml) {
        xml.insertElementAsFirstChild(new QNm("dropped"));
      } else {
        assertTrue(cursor.moveToParent());
        ((JsonNodeTrx) writer).insertStringValueAsFirstChild("dropped");
      }
      final long dropped = cursor.getNodeKey();
      writer.rollback();
      assertFalse(cursor.moveTo(dropped));
      assertEquals(0, cursor.getNodeKey());
      assertEquals(SirixDeweyID.newRootID(), writer.getDeweyID());
      assertEquals(SirixDeweyID.newRootID(), cursor.getNode().getDeweyID());
    } finally {
      FrameSlotAllocator.setPoisonOnReleaseForTesting(false);
    }
  }

  @ParameterizedTest
  @EnumSource(DeweyIdDocuments.class)
  void aRecordPreparedForModificationHasItsDeweyIdBeforeAndAfterItGrows(final DeweyIdDocuments document) {
    try (final Database<?> database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true);
        final NodeTrx writer = beginWriter(session)) {
      document.insert(writer, FEW_GROUPS);
      final StorageEngineWriter engine = writer.getStorageEngineWriter();
      for (long key = 0; key <= writer.getMaxNodeKey(); key++) {
        final SirixDeweyID stored = storedDeweyId(writer, key);
        final DataRecord prepared = engine.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
        assertEquals(stored, prepared.getDeweyID(), "node " + key);
        assertEquals(stored, new SirixDeweyID(prepared.getDeweyIDAsBytes()), "node " + key);

        final DataRecord bytesFirst = engine.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
        assertArrayEquals(stored.toBytes(), bytesFirst.getDeweyIDAsBytes(), "node " + key);

        // A field that needs more bytes rewrites the record behind the DeweyID that was not read.
        final DataRecord grown = engine.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
        if (grown instanceof StructNode node && grown.getKind() != NodeKind.XML_DOCUMENT
            && grown.getKind() != NodeKind.JSON_DOCUMENT) {
          final long sibling = node.getRightSiblingKey();
          node.setRightSiblingKey(1L << 50);
          assertEquals(stored, grown.getDeweyID(), "node " + key + " after its record grew");
          node.setRightSiblingKey(sibling);
          assertEquals(stored, grown.getDeweyID(), "node " + key + " after its record shrank");
        }
        assertEquals(stored, storedDeweyId(writer, key), "node " + key);
      }
      writer.rollback();
    }
  }

  @ParameterizedTest
  @EnumSource(DeweyIdDocuments.class)
  void aRecordUnderTheCursorKeepsItsDeweyIdWhenItLeavesItsPage(final DeweyIdDocuments document) {
    try (final Database<?> database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true)) {
      try (final NodeTrx writer = beginWriter(session)) {
        document.insert(writer, FEW_GROUPS);
        writer.commit();
      }
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        for (long key = 0; key <= reader.getMaxNodeKey(); key++) {
          final SirixDeweyID stored = storedDeweyId(reader, key);
          assertTrue(cursor(reader).moveTo(key));
          final ImmutableNode node = ((AbstractNodeReadOnlyTrx<?, ?, ?>) reader).getCurrentNodeView();
          ((FlyweightNode) node).unbind();
          assertEquals(stored, node.getDeweyID(), "node " + key);
        }
      }
    }
  }

  /**
   * The part of clause 4 that holds in any JVM: an array takes at least 16 bytes, so a scan that
   * copies the DeweyIDs allocates at least that much more per node. The exact bound is held by
   * {@code CursorDeweyIdAllocationBudgetTest} in a JVM without a top-tier compiler.
   */
  @ParameterizedTest
  @EnumSource(DeweyIdDocuments.class)
  void aScanThatAsksForNoDeweyIdCopiesNone(final DeweyIdDocuments document) {
    final long[] without = scan(document, false);
    final long[] with = scan(document, true);
    assertEquals(without[0], with[0], "both scans must visit the same nodes");
    assertTrue(with[1] - without[1] < with[0] * Long.BYTES, "a scan of " + with[0] + " nodes allocated " + with[1]
        + " bytes with stored DeweyIDs and " + without[1] + " without");
  }

  /** Nodes and allocated bytes of a warm scan of a document of several pages. */
  private long[] scan(final DeweyIdDocuments document, final boolean deweyIds) {
    try (final Database<?> database = document.open(directory.resolve("scan-" + deweyIds));
        final ResourceSession<?, ?> session = createResource(database, deweyIds)) {
      try (final NodeTrx writer = beginWriter(session)) {
        document.insert(writer, MANY_GROUPS);
        writer.commit();
      }
      final ThreadMXBean bean = ZeroAllocationBudget.counter();
      final long thread = Thread.currentThread().threadId();
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        final NodeCursor cursor = cursor(reader);
        long visited = 0;
        long bytes = 0;
        for (int round = 0; round < 3; round++) {
          final long before = bean.getThreadAllocatedBytes(thread);
          visited = 0;
          for (long key = 0, last = reader.getMaxNodeKey(); key <= last; key++) {
            if (cursor.moveTo(key)) {
              visited++;
            }
          }
          bytes = bean.getThreadAllocatedBytes(thread) - before;
        }
        return new long[] {visited, bytes};
      }
    }
  }

  @ParameterizedTest
  @EnumSource(DeweyIdDocuments.class)
  void aNewDeweyIdOfAPreparedRecordIsStoredAtOnce(final DeweyIdDocuments document) {
    try (final Database<?> database = document.open(directory.resolve("database"));
        final ResourceSession<?, ?> session = createResource(database, true);
        final NodeTrx writer = beginWriter(session)) {
      document.insert(writer, FEW_GROUPS);
      final NodeCursor cursor = cursor(writer);
      final StorageEngineWriter engine = writer.getStorageEngineWriter();
      // The document node is left out: its DeweyID is always the root ID.
      for (long key = 1; key <= writer.getMaxNodeKey(); key++) {
        final SirixDeweyID longer = storedDeweyId(writer, key).getNewChildID().getNewChildID();
        final Node prepared = engine.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
        prepared.setDeweyID(longer);
        assertEquals(longer, prepared.getDeweyID(), "node " + key);
        assertEquals(longer, storedDeweyId(writer, key), "node " + key);
        assertTrue(cursor.moveTo(key));
        assertEquals(longer, writer.getDeweyID(), "node " + key);
      }
      writer.rollback();
    }
  }

  private static void editAndCompare(final NodeTrx writer, final Consumer<NodeTrx> edit) {
    assertTrue(cursor(writer).moveToDocumentRoot());
    edit.accept(writer);
    assertCursorHasItsStoredDeweyId(writer);
    assertEveryCursorPositionHasItsStoredDeweyId(writer);
  }

  private static void assertCursorHasItsStoredDeweyId(final NodeReadOnlyTrx transaction) {
    final long key = cursor(transaction).getNodeKey();
    final SirixDeweyID onCursor = transaction.getDeweyID();
    assertEquals(storedDeweyId(transaction, key), onCursor, "node " + key);
    assertEquals(onCursor, cursor(transaction).getNode().getDeweyID());
  }

  private static void takeEveryNode(final NodeReadOnlyTrx transaction, final List<ImmutableNode> nodes,
      final List<SirixDeweyID> expected) {
    final NodeCursor cursor = cursor(transaction);
    for (long key = 0; key <= transaction.getMaxNodeKey(); key++) {
      if (cursor.moveTo(key)) {
        nodes.add(cursor.getNode());
        expected.add(storedDeweyId(transaction, key));
      }
    }
  }

  private static void assertDeweyIds(final List<SirixDeweyID> expected, final List<ImmutableNode> nodes) {
    for (int i = 0; i < nodes.size(); i++) {
      assertEquals(expected.get(i), nodes.get(i).getDeweyID(), "node " + nodes.get(i).getNodeKey());
    }
  }

  private static Stream<Arguments> edits() {
    return Stream.of(DeweyIdDocuments.values()).flatMap(CursorDeweyIdTest::editsOf);
  }

  @SuppressWarnings("unchecked")
  private static Consumer<NodeTrx> editOf(final Arguments arguments) {
    return ((Named<Consumer<NodeTrx>>) arguments.get()[1]).getPayload();
  }

  private static Stream<Arguments> editsOf(final DeweyIdDocuments document) {
    return switch (document) {
      case XML -> Stream.of(xml("text value", NodeKind.TEXT, writer -> writer.setValue(LONG_VALUE)),
          xml("comment value", NodeKind.COMMENT, writer -> writer.setValue(LONG_VALUE)),
          xml("instruction value", NodeKind.PROCESSING_INSTRUCTION, writer -> writer.setValue(LONG_VALUE)),
          xml("attribute value", NodeKind.ATTRIBUTE, writer -> writer.setValue(LONG_VALUE)),
          xml("element name", NodeKind.ELEMENT, writer -> writer.setName(new QNm("urn:n", "n", "renamed"))),
          xml("new element", NodeKind.ELEMENT, writer -> writer.insertElementAsFirstChild(new QNm("new"))),
          xml("new attribute", NodeKind.ELEMENT,
              writer -> writer.insertAttribute(new QNm("new" + writer.getMaxNodeKey()), LONG_VALUE)),
          xml("new comment", NodeKind.TEXT, writer -> writer.insertCommentAsLeftSibling("new")),
          xml("removed comment", NodeKind.COMMENT, XmlNodeTrx::remove));
      case JSON -> Stream.of(json("string value", NodeKind.STRING_VALUE, writer -> writer.setStringValue(LONG_VALUE)),
          json("number value", NodeKind.NUMBER_VALUE, writer -> writer.setNumberValue(Long.MAX_VALUE)),
          json("boolean value", NodeKind.BOOLEAN_VALUE, writer -> writer.setBooleanValue(false)),
          json("member string", NodeKind.OBJECT_NAMED_STRING, writer -> writer.setStringValue(LONG_VALUE)),
          json("member number", NodeKind.OBJECT_NAMED_NUMBER, writer -> writer.setNumberValue(Long.MAX_VALUE)),
          json("member name", NodeKind.OBJECT_NAMED_OBJECT, writer -> writer.setObjectKeyName("renamed")),
          json("new array", NodeKind.ARRAY, JsonNodeTrx::insertArrayAsFirstChild),
          json("new string", NodeKind.NULL_VALUE, writer -> writer.insertStringValueAsLeftSibling(LONG_VALUE)),
          json("removed null", NodeKind.NULL_VALUE, JsonNodeTrx::remove));
    };
  }

  private static Arguments xml(final String name, final NodeKind kind, final Consumer<XmlNodeTrx> edit) {
    return Arguments.of(DeweyIdDocuments.XML, Named.of(name, (Consumer<NodeTrx>) writer -> {
      moveToLast(writer, kind);
      edit.accept((XmlNodeTrx) writer);
    }));
  }

  private static Arguments json(final String name, final NodeKind kind, final Consumer<JsonNodeTrx> edit) {
    return Arguments.of(DeweyIdDocuments.JSON, Named.of(name, (Consumer<NodeTrx>) writer -> {
      moveToLast(writer, kind);
      edit.accept((JsonNodeTrx) writer);
    }));
  }

  private static void moveToLast(final NodeTrx writer, final NodeKind kind) {
    final NodeCursor cursor = cursor(writer);
    for (long key = writer.getMaxNodeKey(); key > 0; key--) {
      if (cursor.moveTo(key) && cursor.getKind() == kind) {
        return;
      }
    }
    throw new AssertionError("no node of kind " + kind);
  }

  /** Moves a group of the document in front of all others and leaves the cursor on it. */
  private static void moveToFront(final NodeTrx writer, final long group) {
    final NodeCursor cursor = cursor(writer);
    assertTrue(cursor.moveToDocumentRoot() && cursor.moveToFirstChild());
    if (writer instanceof XmlNodeTrx xml) {
      xml.moveSubtreeToFirstChild(group);
    } else {
      ((JsonNodeTrx) writer).moveSubtreeToFirstChild(group);
    }
  }

  private static long lastGroup(final NodeTrx writer) {
    final NodeCursor cursor = cursor(writer);
    assertTrue(cursor.moveToDocumentRoot() && cursor.moveToFirstChild() && cursor.moveToFirstChild());
    while (cursor.moveToRightSibling()) {
      // to the last child of the root
    }
    return cursor.getNodeKey();
  }

  private static Set<NodeKind> kindsOnCursor(final NodeReadOnlyTrx transaction) {
    final Set<NodeKind> kinds = EnumSet.noneOf(NodeKind.class);
    final NodeCursor cursor = cursor(transaction);
    for (long key = 0; key <= transaction.getMaxNodeKey(); key++) {
      assertTrue(cursor.moveTo(key));
      kinds.add((NodeKind) cursor.getKind());
    }
    return kinds;
  }

  private static Set<NodeKind> kindsOf(final DeweyIdDocuments document) {
    return switch (document) {
      case XML -> EnumSet.of(NodeKind.XML_DOCUMENT, NodeKind.ELEMENT, NodeKind.ATTRIBUTE, NodeKind.NAMESPACE,
          NodeKind.TEXT, NodeKind.COMMENT, NodeKind.PROCESSING_INSTRUCTION);
      case JSON -> EnumSet.of(NodeKind.JSON_DOCUMENT, NodeKind.OBJECT, NodeKind.ARRAY, NodeKind.STRING_VALUE,
          NodeKind.NUMBER_VALUE, NodeKind.BOOLEAN_VALUE, NodeKind.NULL_VALUE, NodeKind.OBJECT_NAMED_OBJECT,
          NodeKind.OBJECT_NAMED_ARRAY, NodeKind.OBJECT_NAMED_STRING, NodeKind.OBJECT_NAMED_NUMBER,
          NodeKind.OBJECT_NAMED_BOOLEAN, NodeKind.OBJECT_NAMED_NULL);
    };
  }
}
