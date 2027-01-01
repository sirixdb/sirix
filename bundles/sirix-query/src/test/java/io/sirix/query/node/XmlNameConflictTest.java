/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Kind;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

final class XmlNameConflictTest {
  @TempDir
  Path directory;

  @ParameterizedTest
  @Verifies("TXN-921")
  @ValueSource(strings = {"rename node $$/r/@a as 'b'", "replace node $$/r/@a with attribute b {'replacement'}"})
  void aConflictingUpdateLeavesBothAttributes(final String update) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context =
            SirixQueryContext.createWithNodeStoreAndCommitStrategy(store, CommitStrategy.AUTO)) {
      final XmlDBCollection collection = store.create("data", new DocumentParser("<r a='one' b='two'/>"));
      final XmlDBNode original = collection.getDocument();
      context.setContextItem(original);
      assertThrows(QueryException.class, () -> new Query(chain, update).execute(context));
      assertEquals(1, original.getTrx().getResourceSession().getMostRecentRevisionNumber());
      assertAttributes(collection.getDocument().getFirstChild());
    }
  }

  @ParameterizedTest
  @Verifies("TXN-921")
  @ValueSource(strings = {"rename", "rename-read-wrapper", "replace", "replace-same-writer", "replace-read-wrapper",
      "replace-kind"})
  void aConflictingNodeCallLeavesTheWriterUsable(final String operation) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      final XmlDBCollection collection = store.create("data", new DocumentParser("<r a='one' b='two'/>"));
      final XmlDBNode original = collection.getDocument();
      final XmlDBNode source = original.getFirstChild().getAttribute(new QNm("b"));
      try (final XmlNodeTrx writer = original.getTrx().getResourceSession().beginNodeTrx(1)) {
        writer.moveToFirstChild();
        writer.moveToAttribute(0);
        writer.setValue("pending");
        final XmlDBNode target = new XmlDBNode(writer, collection);
        final XmlDBNode readTarget = original.getFirstChild().getAttribute(new QNm("a"));
        writer.moveToParent();
        writer.moveToAttribute(1);
        final XmlDBNode writerSource = new XmlDBNode(writer, collection);
        final long originalKey = writer.getNodeKey();
        final long sequence = writer.getMutationSequence();
        assertThrows(QueryException.class, () -> {
          switch (operation) {
            case "rename" -> target.setName(new QNm("b"));
            case "rename-read-wrapper" -> readTarget.setName(new QNm("b"));
            case "replace" -> target.replaceWith(source);
            case "replace-same-writer" -> target.replaceWith(writerSource);
            case "replace-read-wrapper" -> readTarget.replaceWith(source);
            case "replace-kind" -> target.replaceWith(Kind.ATTRIBUTE, new QNm("b"), new Str("replacement"));
            default -> throw new AssertionError(operation);
          }
        });
        assertEquals(originalKey, writer.getNodeKey());
        assertEquals(sequence, writer.getMutationSequence());
        assertEquals(1, writer.getResourceSession().getMostRecentRevisionNumber());
        assertTrue(writer.moveTo(target.getNodeKey()));
        assertEquals("pending", writer.getValue());
        writer.moveToParent();
        assertEquals(2, writer.getAttributeCount());
        assertTrue(writer.moveToAttribute(1));
        assertEquals(new QNm("b"), writer.getName());
        assertEquals("two", writer.getValue());
        writer.rollback();
      }
      assertAttributes(collection.getDocument().getFirstChild());
    }
  }

  @ParameterizedTest
  @Verifies("TXN-921")
  @ValueSource(strings = {"rename", "replace", "replace-kind"})
  void aConflictLeavesAWriterOnTheDocumentUsable(final String operation) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      final XmlDBCollection collection = store.create("data", new DocumentParser("<r a='one' b='two'/>"));
      final XmlDBNode root = collection.getDocument().getFirstChild();
      final XmlDBNode source = root.getAttribute(new QNm("b"));
      final XmlDBNode target = root.getAttribute(new QNm("a"));
      try (final XmlNodeTrx writer = root.getTrx().getResourceSession().beginNodeTrx(1)) {
        writer.moveToFirstChild();
        writer.moveToAttribute(0);
        writer.setValue("pending");
        writer.moveToDocumentRoot();
        assertThrows(QueryException.class, () -> conflict(operation, target, source));
        assertTrue(writer.isDocumentRoot());
        writer.commit();
      }
      final XmlDBNode changed = collection.getDocument().getFirstChild();
      assertEquals("pending", changed.getAttribute(new QNm("a")).getValue().stringValue());
      assertEquals("two", changed.getAttribute(new QNm("b")).getValue().stringValue());
    }
  }

  @ParameterizedTest
  @Verifies("TXN-921")
  @ValueSource(strings = {"rename", "replace", "replace-kind"})
  void aConflictLeavesNoWriterThatTheCallOpened(final String operation) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      final XmlDBCollection collection = store.create("data", new DocumentParser("<r a='one' b='two'/>"));
      final XmlDBNode root = collection.getDocument().getFirstChild();
      final XmlDBNode source = root.getAttribute(new QNm("b"));
      final XmlDBNode target = root.getAttribute(new QNm("a"));
      final XmlResourceSession session = root.getTrx().getResourceSession();
      assertThrows(QueryException.class, () -> conflict(operation, target, source));
      assertFalse(session.hasRunningNodeWriteTrx());
      try (final XmlNodeTrx next = session.beginNodeTrx()) {
        next.moveToFirstChild();
        next.moveToAttribute(0);
        next.setValue("later");
        next.commit();
      }
      assertEquals(2, session.getMostRecentRevisionNumber());
      assertEquals("later",
          collection.getDocument().getFirstChild().getAttribute(new QNm("a")).getValue().stringValue());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"node", "node-read-wrapper", "kind", "kind-read-wrapper"})
  void aReplacementReturnsTheNewAttribute(final String operation) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      final XmlDBCollection collection = store.create("data", new DocumentParser("<r a='one'><s c='three'/></r>"));
      final XmlDBNode root = collection.getDocument().getFirstChild();
      final XmlDBNode source = root.getFirstChild().getAttribute(new QNm("c"));
      try (final XmlNodeTrx writer = root.getTrx().getResourceSession().beginNodeTrx()) {
        writer.moveToFirstChild();
        writer.moveToAttribute(0);
        final XmlDBNode target = operation.endsWith("read-wrapper")
            ? root.getAttribute(new QNm("a"))
            : new XmlDBNode(writer, collection);
        final XmlDBNode replacement = operation.startsWith("node")
            ? target.replaceWith(source)
            : target.replaceWith(Kind.ATTRIBUTE, new QNm("c"), new Str("three"));
        assertEquals(Kind.ATTRIBUTE, replacement.getKind());
        assertEquals(new QNm("c"), replacement.getName());
        assertEquals("three", replacement.getValue().stringValue());
        writer.commit();
      }
      final XmlDBNode changed = collection.getDocument().getFirstChild();
      assertEquals(1, changed.getTrx().getAttributeCount());
      assertEquals("three", changed.getAttribute(new QNm("c")).getValue().stringValue());
    }
  }

  private static void conflict(final String operation, final XmlDBNode target, final XmlDBNode source) {
    switch (operation) {
      case "rename" -> target.setName(new QNm("b"));
      case "replace" -> target.replaceWith(source);
      case "replace-kind" -> target.replaceWith(Kind.ATTRIBUTE, new QNm("b"), new Str("replacement"));
      default -> throw new AssertionError(operation);
    }
  }

  private static void assertAttributes(final XmlDBNode root) {
    assertEquals("one", root.getAttribute(new QNm("a")).getValue().stringValue());
    assertEquals("two", root.getAttribute(new QNm("b")).getValue().stringValue());
  }
}
