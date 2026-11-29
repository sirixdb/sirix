/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import io.brackit.query.atomic.QNm;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.Movement;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.node.NodeKind;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-903's reference: the same records inserted <em>one at a time in document order in an ordinary
 * transaction</em> (TXN-902). An import's result at each boundary must equal this reference:
 * identical counts on every container and, with ROLLING, identical hashes.
 *
 * <p>
 * The reference replays a source subtree record by record through the per-record insert operations
 * of {@link JsonNodeTrx} and {@link XmlNodeTrx}, never through {@code insertSubtreeAs*} (which is a
 * streaming import under TXN-903). XML elements receive their namespaces and then their attributes,
 * in source order, as the XML shredder does, so the reference allocates node keys in the same order
 * an import does and the two results can be compared key by key.
 */
public final class CountReference {

  /** The four insertion positions of TXN-903. */
  public enum Position {
    FIRST_CHILD, LAST_CHILD, LEFT_SIBLING, RIGHT_SIBLING
  }

  private CountReference() {
    throw new AssertionError("no instances");
  }

  /**
   * Replays the roots of {@code source} (its record {@code rootKeys}, in order) at {@code position}
   * relative to the writer's cursor, one record at a time; returns the new roots' keys.
   */
  public static LongArrayList replay(final CountModel model, final NodeTrx writer, final NodeReadOnlyTrx source,
      final LongArrayList rootKeys, final Position position) {
    final LongArrayList roots = new LongArrayList();
    long previous = -1;
    for (int i = 0; i < rootKeys.size(); i++) {
      assertTrue(source.moveTo(rootKeys.getLong(i)));
      final long inserted;
      if (previous < 0) {
        inserted = insertAt(model, writer, source, position);
      } else {
        assertTrue(writer.moveTo(previous));
        inserted = insertOne(model, writer, source, Position.RIGHT_SIBLING);
      }
      copyChildren(model, writer, source, inserted);
      previous = inserted;
      roots.add(inserted);
    }
    return roots;
  }

  /**
   * Inserts the source's current record at {@code position} of the writer's cursor; returns its key.
   */
  private static long insertAt(final CountModel model, final NodeTrx writer, final NodeReadOnlyTrx source,
      final Position position) {
    final NodeCursor cursor = (NodeCursor) writer;
    switch (position) {
      case FIRST_CHILD -> {
        return insertOne(model, writer, source, Position.FIRST_CHILD);
      }
      case LAST_CHILD -> {
        if (cursor.moveToLastChild()) {
          return insertOne(model, writer, source, Position.RIGHT_SIBLING);
        }
        return insertOne(model, writer, source, Position.FIRST_CHILD);
      }
      case LEFT_SIBLING -> {
        if (cursor.moveToLeftSibling()) {
          return insertOne(model, writer, source, Position.RIGHT_SIBLING);
        }
        assertTrue(cursor.moveToParent());
        return insertOne(model, writer, source, Position.FIRST_CHILD);
      }
      default -> {
        return insertOne(model, writer, source, Position.RIGHT_SIBLING);
      }
    }
  }

  /** Recursively inserts the children of the source's current record below {@code parent}. */
  private static void copyChildren(final CountModel model, final NodeTrx writer, final NodeReadOnlyTrx source,
      final long parent) {
    final NodeCursor sourceCursor = (NodeCursor) source;
    final long sourceKey = source.getNodeKey();
    if (model == CountModel.XML) {
      copyNamespacesAndAttributes((XmlNodeTrx) writer, (XmlNodeReadOnlyTrx) source, parent);
      assertTrue(source.moveTo(sourceKey));
    }
    if (!sourceCursor.moveToFirstChild()) {
      return;
    }
    long previous = -1;
    do {
      if (source instanceof JsonNodeReadOnlyTrx json && json.isFusedSyntheticChild()) {
        continue;
      }
      final long child = source.getNodeKey();
      final long inserted;
      if (previous < 0) {
        assertTrue(writer.moveTo(parent));
        inserted = insertOne(model, writer, source, Position.FIRST_CHILD);
      } else {
        assertTrue(writer.moveTo(previous));
        inserted = insertOne(model, writer, source, Position.RIGHT_SIBLING);
      }
      copyChildren(model, writer, source, inserted);
      assertTrue(source.moveTo(child));
      previous = inserted;
    } while (sourceCursor.moveToRightSibling());
    assertTrue(source.moveTo(sourceKey));
  }

  private static void copyNamespacesAndAttributes(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx source,
      final long element) {
    if (!source.isElement()) {
      return;
    }
    final long sourceKey = source.getNodeKey();
    for (int i = 0; i < source.getNamespaceCount(); i++) {
      assertTrue(source.moveToNamespace(i));
      final QNm name = source.getName();
      assertTrue(source.moveTo(sourceKey));
      assertTrue(writer.moveTo(element));
      writer.insertNamespace(name, Movement.TOPARENT);
    }
    for (int i = 0; i < source.getAttributeCount(); i++) {
      assertTrue(source.moveToAttribute(i));
      final QNm name = source.getName();
      final String value = source.getValue();
      assertTrue(source.moveTo(sourceKey));
      assertTrue(writer.moveTo(element));
      writer.insertAttribute(name, value, Movement.TOPARENT);
    }
  }

  /** Inserts one record copied from the source's current record; returns the new record's key. */
  private static long insertOne(final CountModel model, final NodeTrx writer, final NodeReadOnlyTrx source,
      final Position position) {
    final boolean child = position == Position.FIRST_CHILD;
    if (model == CountModel.JSON) {
      final JsonNodeTrx json = (JsonNodeTrx) writer;
      final JsonNodeReadOnlyTrx from = (JsonNodeReadOnlyTrx) source;
      final NodeKind kind = (NodeKind) from.getKind();
      switch (kind) {
        case OBJECT -> {
          if (child) {
            json.insertObjectAsFirstChild();
          } else {
            json.insertObjectAsRightSibling();
          }
        }
        case ARRAY -> {
          if (child) {
            json.insertArrayAsFirstChild();
          } else {
            json.insertArrayAsRightSibling();
          }
        }
        case STRING_VALUE -> {
          if (child) {
            json.insertStringValueAsFirstChild(from.getValue());
          } else {
            json.insertStringValueAsRightSibling(from.getValue());
          }
        }
        case NUMBER_VALUE -> {
          if (child) {
            json.insertNumberValueAsFirstChild(from.getNumberValue());
          } else {
            json.insertNumberValueAsRightSibling(from.getNumberValue());
          }
        }
        case BOOLEAN_VALUE -> {
          if (child) {
            json.insertBooleanValueAsFirstChild(from.getBooleanValue());
          } else {
            json.insertBooleanValueAsRightSibling(from.getBooleanValue());
          }
        }
        case NULL_VALUE -> {
          if (child) {
            json.insertNullValueAsFirstChild();
          } else {
            json.insertNullValueAsRightSibling();
          }
        }
        case OBJECT_NAMED_OBJECT, OBJECT_NAMED_ARRAY -> {
          final String key = from.getName().getLocalName();
          final ObjectRecordValue<?> value = kind == NodeKind.OBJECT_NAMED_OBJECT
              ? ObjectValue.INSTANCE
              : ArrayValue.INSTANCE;
          if (child) {
            json.insertObjectRecordAsFirstChild(key, value);
          } else {
            json.insertObjectRecordAsRightSibling(key, value);
          }
        }
        case OBJECT_NAMED_STRING, OBJECT_NAMED_NUMBER, OBJECT_NAMED_BOOLEAN, OBJECT_NAMED_NULL -> {
          final String key = from.getName().getLocalName();
          final ObjectRecordValue<?> value = switch (kind) {
            case OBJECT_NAMED_STRING -> new StringValue(from.getValue());
            case OBJECT_NAMED_NUMBER -> new NumberValue(from.getNumberValue());
            case OBJECT_NAMED_BOOLEAN -> new BooleanValue(from.getBooleanValue());
            default -> NullValue.INSTANCE;
          };
          if (child) {
            json.insertObjectRecordWithPrimitiveAsFirstChild(key, value);
          } else {
            json.insertObjectRecordWithPrimitiveAsRightSibling(key, value);
          }
        }
        default -> throw new IllegalStateException("the reference cannot replay a " + kind + " record");
      }
      return json.getNodeKey();
    }
    final XmlNodeTrx xml = (XmlNodeTrx) writer;
    final XmlNodeReadOnlyTrx from = (XmlNodeReadOnlyTrx) source;
    final NodeKind kind = (NodeKind) from.getKind();
    switch (kind) {
      case ELEMENT -> {
        if (child) {
          xml.insertElementAsFirstChild(from.getName());
        } else {
          xml.insertElementAsRightSibling(from.getName());
        }
      }
      case TEXT -> {
        if (child) {
          xml.insertTextAsFirstChild(from.getValue());
        } else {
          xml.insertTextAsRightSibling(from.getValue());
        }
      }
      case COMMENT -> {
        if (child) {
          xml.insertCommentAsFirstChild(from.getValue());
        } else {
          xml.insertCommentAsRightSibling(from.getValue());
        }
      }
      case PROCESSING_INSTRUCTION -> {
        if (child) {
          xml.insertPIAsFirstChild(from.getName().getLocalName(), from.getValue());
        } else {
          xml.insertPIAsRightSibling(from.getName().getLocalName(), from.getValue());
        }
      }
      default -> throw new IllegalStateException("the reference cannot replay a " + kind + " record");
    }
    return xml.getNodeKey();
  }

  /** A host whose depth-3 anchor has boundary siblings on both sides (TXN-903's non-root anchor). */
  public static String host(final CountModel model) {
    return model == CountModel.JSON
        ? "[[\"L\",[\"x\"],\"R\"]]"
        : "<a><b>L<c>x</c>R</b></a>";
  }

  /** Moves to the depth-3 anchor of {@link #host}. */
  public static long moveToHostAnchor(final NodeReadOnlyTrx trx) {
    final NodeCursor cursor = (NodeCursor) trx;
    cursor.moveToDocumentRoot();
    assertTrue(cursor.moveToFirstChild());
    assertTrue(cursor.moveToFirstChild());
    assertTrue(cursor.moveToFirstChild());
    assertTrue(cursor.moveToRightSibling());
    return cursor.getNodeKey();
  }

  /**
   * Asserts that {@code revision} of a resource created as {@link #host} plus one streaming import at
   * {@code position} of the host anchor equals a fresh host into which exactly the imported records
   * present in that revision were inserted one at a time: identical keys, counts and, with ROLLING,
   * hashes. This is TXN-905's per-operation reference "that inserted the same prefix and committed".
   */
  public static void assertRevisionEqualsOneAtATime(final CountModel model, final CountModel.Settings settings,
      final Path actualDatabase, final int revision, final Position position, final Path scratch) throws Exception {
    try (final Database<?> db = model.open(actualDatabase);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeReadOnlyTrx host = session.beginNodeReadOnlyTrx(1);
        final NodeReadOnlyTrx actual = session.beginNodeReadOnlyTrx(revision)) {
      final long hostMax = host.getMaxNodeKey();
      final long anchor = moveToHostAnchor(host);
      assertTrue(actual.moveTo(anchor));
      if (position != Position.FIRST_CHILD && position != Position.LAST_CHILD) {
        assertTrue(((NodeCursor) actual).moveToParent());
      }
      final LongArrayList roots = new LongArrayList();
      final NodeCursor cursor = (NodeCursor) actual;
      if (cursor.moveToFirstChild()) {
        do {
          if (cursor.getNodeKey() > hostMax) {
            roots.add(cursor.getNodeKey());
          }
        } while (cursor.moveToRightSibling());
      }
      final Path directory = Files.createDirectories(scratch.resolve("one-at-a-time-r" + revision));
      final Path reference = model.create(directory, settings);
      try (final Database<?> refDb = model.open(reference);
          final ResourceSession<?, ?> refSession = model.session(refDb);
          final NodeTrx writer = refSession.beginNodeTrx()) {
        model.importAsFirstChild(writer, host(model));
        writer.commit();
        assertEquals(hostMax, writer.getMaxNodeKey(), "the reference host allocates the same keys");
        assertEquals(anchor, moveToHostAnchor(writer));
        replay(model, writer, actual, roots, position);
        assertSameCountsAndHashes(model, actual, writer, settings.hashKind == HashType.ROLLING,
            "revision " + revision + " against one-at-a-time insertion of its prefix");
        writer.rollback();
      }
    }
  }

  /**
   * Asserts that two views hold the same records under the same keys with identical stored counts
   * and, when {@code hashes} is set, identical stored hashes, attributes and namespaces included.
   */
  public static void assertSameCountsAndHashes(final CountModel model, final NodeReadOnlyTrx actual,
      final NodeReadOnlyTrx reference, final boolean hashes, final String context) {
    final LongArrayList actualKeys = preorder(model, actual);
    final LongArrayList referenceKeys = preorder(model, reference);
    assertEquals(referenceKeys, actualKeys, context + ": the import allocates the reference's records and keys");
    for (int i = 0; i < actualKeys.size(); i++) {
      final long key = actualKeys.getLong(i);
      assertTrue(actual.moveTo(key));
      assertTrue(reference.moveTo(key));
      assertEquals(((NodeCursor) reference).getKind(), ((NodeCursor) actual).getKind(), context + ": kind of " + key);
      assertEquals(reference.getDescendantCount(), actual.getDescendantCount(), context + ": count of " + key);
      if (hashes) {
        assertEquals(reference.getHash(), actual.getHash(),
            context + ": ROLLING hash of " + key + " equals one-at-a-time insertion");
      }
    }
  }

  /** Every record in preorder, XML namespaces and attributes right after their element. */
  public static LongArrayList preorder(final CountModel model, final NodeReadOnlyTrx trx) {
    final NodeCursor cursor = (NodeCursor) trx;
    final LongArrayList keys = new LongArrayList();
    cursor.moveToDocumentRoot();
    do {
      if (trx instanceof JsonNodeReadOnlyTrx json && json.isFusedSyntheticChild()) {
        continue;
      }
      final long key = cursor.getNodeKey();
      keys.add(key);
      if (model == CountModel.XML && trx instanceof XmlNodeReadOnlyTrx xml && xml.isElement()) {
        for (int i = 0; i < xml.getNamespaceCount(); i++) {
          assertTrue(xml.moveToNamespace(i));
          keys.add(xml.getNodeKey());
          assertTrue(xml.moveTo(key));
        }
        for (int i = 0; i < xml.getAttributeCount(); i++) {
          assertTrue(xml.moveToAttribute(i));
          keys.add(xml.getNodeKey());
          assertTrue(xml.moveTo(key));
        }
      }
    } while (next(cursor));
    cursor.moveToDocumentRoot();
    return keys;
  }

  private static boolean next(final NodeCursor cursor) {
    if (cursor.moveToFirstChild()) {
      return true;
    }
    do {
      if (cursor.moveToRightSibling()) {
        return true;
      }
    } while (cursor.moveToParent());
    return false;
  }
}
