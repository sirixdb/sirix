/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrowsExactly;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import com.google.gson.stream.JsonReader;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Fixed;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.StringReader;
import java.nio.file.Path;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Every mutating call of both writers asks first whether the writer may work at all (TXN-308) and
 * counts itself behind the changes that are due (TXN-309). Each call is valid where it is made, so
 * only the state of the writer decides.
 */
final class MutationAdmissionTest {
  private static final String XML =
      "<r xmlns:p='u' a='1' b='2'><c>text</c><d x='3'><e/>tail</d><!--k--><f y='4'/><?t v?><g>last</g></r>";
  private static final String JSON =
      "[1,{\"a\":2,\"b\":{\"c\":[3]}},\"t\",[4],true,{\"d\":5,\"e\":null,\"f\":\"s\",\"g\":true},{}]";

  @TempDir
  Path directory;

  /** What a call does to a writer that publishes after each change. */
  enum Effect {
    /** The changes that are due are published before the call. */
    CHANGE,
    /** One change of several steps; nothing is published until the next call. */
    COMPOUND,
    /** The call has nothing to change. */
    NOTHING
  }

  record XmlCall(String name, Effect effect, Consumer<XmlNodeTrx> position,
      BiFunction<XmlNodeTrx, XmlNodeReadOnlyTrx, XmlNodeTrx> action) {
    @Override
    public String toString() {
      return name;
    }
  }

  record JsonCall(String name, Effect effect, Consumer<JsonNodeTrx> position,
      BiFunction<JsonNodeTrx, JsonNodeReadOnlyTrx, JsonNodeTrx> action) {
    @Override
    public String toString() {
      return name;
    }
  }

  // ---- positions: the path of child numbers from the document root

  private static void go(final XmlNodeReadOnlyTrx cursor, final int... path) {
    assertTrue(cursor.moveToDocumentRoot());
    for (final int step : path) {
      assertTrue(cursor.moveToFirstChild());
      for (int i = 0; i < step; i++) {
        assertTrue(cursor.moveToRightSibling());
      }
    }
  }

  private static void go(final JsonNodeReadOnlyTrx cursor, final int... path) {
    assertTrue(cursor.moveToDocumentRoot());
    for (final int step : path) {
      assertTrue(cursor.moveToFirstChild());
      for (int i = 0; i < step; i++) {
        assertTrue(cursor.moveToRightSibling());
      }
    }
  }

  private static long key(final XmlNodeReadOnlyTrx cursor, final int... path) {
    go(cursor, path);
    return cursor.getNodeKey();
  }

  private static long key(final JsonNodeReadOnlyTrx cursor, final int... path) {
    go(cursor, path);
    return cursor.getNodeKey();
  }

  private static XmlCall xml(final String name, final Consumer<XmlNodeTrx> position,
      final BiFunction<XmlNodeTrx, XmlNodeReadOnlyTrx, XmlNodeTrx> action) {
    return new XmlCall(name, Effect.CHANGE, position, action);
  }

  private static XmlCall xml(final String name, final Effect effect, final Consumer<XmlNodeTrx> position,
      final BiFunction<XmlNodeTrx, XmlNodeReadOnlyTrx, XmlNodeTrx> action) {
    return new XmlCall(name, effect, position, action);
  }

  private static JsonCall json(final String name, final Consumer<JsonNodeTrx> position,
      final BiFunction<JsonNodeTrx, JsonNodeReadOnlyTrx, JsonNodeTrx> action) {
    return new JsonCall(name, Effect.CHANGE, position, action);
  }

  private static JsonCall json(final String name, final Effect effect, final Consumer<JsonNodeTrx> position,
      final BiFunction<JsonNodeTrx, JsonNodeReadOnlyTrx, JsonNodeTrx> action) {
    return new JsonCall(name, effect, position, action);
  }

  static Stream<XmlCall> xmlCalls() {
    final QNm name = new QNm("n");
    final Consumer<XmlNodeTrx> d = w -> go(w, 0, 1);
    final Consumer<XmlNodeTrx> attribute = w -> {
      go(w, 0, 1);
      assertTrue(w.moveToAttribute(0));
    };
    return Stream.of(xml("element first", d, (w, r) -> w.insertElementAsFirstChild(name)),
        xml("element left", d, (w, r) -> w.insertElementAsLeftSibling(name)),
        xml("element right", d, (w, r) -> w.insertElementAsRightSibling(name)),
        xml("text first", d, (w, r) -> w.insertTextAsFirstChild("v")),
        xml("text left", d, (w, r) -> w.insertTextAsLeftSibling("v")),
        xml("text right", d, (w, r) -> w.insertTextAsRightSibling("v")),
        xml("comment first", d, (w, r) -> w.insertCommentAsFirstChild("v")),
        xml("comment left", d, (w, r) -> w.insertCommentAsLeftSibling("v")),
        xml("comment right", d, (w, r) -> w.insertCommentAsRightSibling("v")),
        xml("instruction first", d, (w, r) -> w.insertPIAsFirstChild("i", "v")),
        xml("instruction left", d, (w, r) -> w.insertPIAsLeftSibling("i", "v")),
        xml("instruction right", d, (w, r) -> w.insertPIAsRightSibling("i", "v")),
        xml("attribute", d, (w, r) -> w.insertAttribute(name, "v")),
        xml("namespace", d, (w, r) -> w.insertNamespace(new QNm("z", "q", ""))),
        xml("import first", d,
            (w, r) -> w.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<x/>"), XmlNodeTrx.Commit.No)),
        xml("import left", d,
            (w, r) -> w.insertSubtreeAsLeftSibling(XmlShredder.createStringReader("<x/>"), XmlNodeTrx.Commit.No)),
        xml("import right", d,
            (w, r) -> w.insertSubtreeAsRightSibling(XmlShredder.createStringReader("<x/>"), XmlNodeTrx.Commit.No)),
        xml("copy first", d, (w, r) -> {
          go(r, 0, 1);
          return w.copySubtreeAsFirstChild(r);
        }), xml("copy left", d, (w, r) -> {
          go(r, 0, 1);
          return w.copySubtreeAsLeftSibling(r);
        }), xml("copy right", d, (w, r) -> {
          go(r, 0, 1);
          return w.copySubtreeAsRightSibling(r);
        }), xml("move first", d, (w, r) -> w.moveSubtreeToFirstChild(key(r, 0, 3))),
        xml("move left", d, (w, r) -> w.moveSubtreeToLeftSibling(key(r, 0, 3))),
        xml("move left of the first", w -> go(w, 0, 0), (w, r) -> w.moveSubtreeToLeftSibling(key(r, 0, 3))),
        xml("move left, already there", Effect.NOTHING, d, (w, r) -> w.moveSubtreeToLeftSibling(key(r, 0, 0))),
        xml("move right", d, (w, r) -> w.moveSubtreeToRightSibling(key(r, 0, 3))),
        xml("remove element", d, (w, r) -> w.remove()), xml("remove attribute", attribute, (w, r) -> w.remove()),
        xml("remove between texts", w -> go(w, 0, 1, 0), (w, r) -> w.remove()),
        xml("rename element", d, (w, r) -> w.setName(name)),
        xml("rename attribute", attribute, (w, r) -> w.setName(name)),
        xml("rename to the same name", Effect.NOTHING, d, (w, r) -> w.setName(new QNm("d"))),
        xml("rename to another prefix", d, (w, r) -> w.setName(new QNm("w", "s", "d"))),
        xml("value of attribute", attribute, (w, r) -> w.setValue("v")),
        xml("value of text", w -> go(w, 0, 0, 0), (w, r) -> w.setValue("v")),
        xml("replace by stream", d, (w, r) -> w.replaceNode(XmlShredder.createStringReader("<x><y/></x>"))),
        xml("replace first by stream", w -> go(w, 0, 0),
            (w, r) -> w.replaceNode(XmlShredder.createStringReader("<x><y/></x>"))),
        xml("replace element by element", Effect.COMPOUND, d, (w, r) -> {
          go(r, 0, 0);
          return w.replaceNode(r);
        }), xml("replace element by comment", Effect.COMPOUND, d, (w, r) -> {
          go(r, 0, 2);
          return w.replaceNode(r);
        }), xml("replace first element by instruction", Effect.COMPOUND, w -> go(w, 0, 0), (w, r) -> {
          go(r, 0, 4);
          return w.replaceNode(r);
        }), xml("replace text by text", Effect.COMPOUND, w -> go(w, 0, 0, 0), (w, r) -> {
          go(r, 0, 5, 0);
          return w.replaceNode(r);
        }), xml("replace attribute by attribute", Effect.COMPOUND, attribute, (w, r) -> {
          go(r, 0, 3);
          assertTrue(r.moveToAttribute(0));
          return w.replaceNode(r);
        }), xml("replace attribute", Effect.COMPOUND, attribute,
            (w, r) -> ((InternalXmlNodeTrx) w).replaceAttribute(name, "v")));
  }

  static Stream<JsonCall> jsonCalls() {
    final Consumer<JsonNodeTrx> array = w -> go(w, 0);
    final Consumer<JsonNodeTrx> item = w -> go(w, 0, 2);
    final Consumer<JsonNodeTrx> object = w -> go(w, 0, 1);
    final Consumer<JsonNodeTrx> member = w -> go(w, 0, 1, 0);
    final StringValue value = new StringValue("v");
    return Stream.of(json("object first", array, (w, r) -> w.insertObjectAsFirstChild()),
        json("object last", array, (w, r) -> w.insertObjectAsLastChild()),
        json("object left", item, (w, r) -> w.insertObjectAsLeftSibling()),
        json("object right", item, (w, r) -> w.insertObjectAsRightSibling()),
        json("array first", array, (w, r) -> w.insertArrayAsFirstChild()),
        json("array last", array, (w, r) -> w.insertArrayAsLastChild()),
        json("array left", item, (w, r) -> w.insertArrayAsLeftSibling()),
        json("array right", item, (w, r) -> w.insertArrayAsRightSibling()),
        json("string first", array, (w, r) -> w.insertStringValueAsFirstChild("v")),
        json("string last", array, (w, r) -> w.insertStringValueAsLastChild("v")),
        json("string left", item, (w, r) -> w.insertStringValueAsLeftSibling("v")),
        json("string right", item, (w, r) -> w.insertStringValueAsRightSibling("v")),
        json("number first", array, (w, r) -> w.insertNumberValueAsFirstChild(7)),
        json("number last", array, (w, r) -> w.insertNumberValueAsLastChild(7)),
        json("number left", item, (w, r) -> w.insertNumberValueAsLeftSibling(7)),
        json("number right", item, (w, r) -> w.insertNumberValueAsRightSibling(7)),
        json("boolean first", array, (w, r) -> w.insertBooleanValueAsFirstChild(false)),
        json("boolean last", array, (w, r) -> w.insertBooleanValueAsLastChild(false)),
        json("boolean left", item, (w, r) -> w.insertBooleanValueAsLeftSibling(false)),
        json("boolean right", item, (w, r) -> w.insertBooleanValueAsRightSibling(false)),
        json("null first", array, (w, r) -> w.insertNullValueAsFirstChild()),
        json("null last", array, (w, r) -> w.insertNullValueAsLastChild()),
        json("null left", item, (w, r) -> w.insertNullValueAsLeftSibling()),
        json("null right", item, (w, r) -> w.insertNullValueAsRightSibling()),
        json("member first", object, (w, r) -> w.insertObjectRecordAsFirstChild("n", ObjectValue.INSTANCE)),
        json("member last", object, (w, r) -> w.insertObjectRecordAsLastChild("n", ObjectValue.INSTANCE)),
        json("member left", member, (w, r) -> w.insertObjectRecordAsLeftSibling("n", ObjectValue.INSTANCE)),
        json("member right", member, (w, r) -> w.insertObjectRecordAsRightSibling("n", ObjectValue.INSTANCE)),
        json("string member first", object, (w, r) -> w.insertObjectRecordAsFirstChild("n", value)),
        json("string member last", object, (w, r) -> w.insertObjectRecordAsLastChild("n", value)),
        json("string member left", member, (w, r) -> w.insertObjectRecordAsLeftSibling("n", value)),
        json("string member right", member, (w, r) -> w.insertObjectRecordAsRightSibling("n", value)),
        json("primitive member first", object, (w, r) -> w.insertObjectRecordWithPrimitiveAsFirstChild("n", value)),
        json("primitive member right", member, (w, r) -> w.insertObjectRecordWithPrimitiveAsRightSibling("n", value)),
        json("import first", array,
            (w, r) -> w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"x\":1}"), JsonNodeTrx.Commit.NO)),
        json("import last", array,
            (w, r) -> w.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"x\":1}"), JsonNodeTrx.Commit.NO)),
        json("import left", item,
            (w, r) -> w.insertSubtreeAsLeftSibling(JsonShredder.createStringReader("{\"x\":1}"),
                JsonNodeTrx.Commit.NO)),
        json("import right", item, (w, r) -> w.insertSubtreeAsRightSibling(JsonShredder.createStringReader("{\"x\":1}"),
            JsonNodeTrx.Commit.NO)),
        json("copy first", array, (w, r) -> {
          go(r, 0, 1);
          return w.copySubtreeAsFirstChild(r);
        }), json("copy left", item, (w, r) -> {
          go(r, 0, 1);
          return w.copySubtreeAsLeftSibling(r);
        }), json("copy right", item, (w, r) -> {
          go(r, 0, 1);
          return w.copySubtreeAsRightSibling(r);
        }), json("move first", array, (w, r) -> w.moveSubtreeToFirstChild(key(r, 0, 3))),
        json("move left", item, (w, r) -> w.moveSubtreeToLeftSibling(key(r, 0, 0))),
        json("move left of the first", w -> go(w, 0, 0), (w, r) -> w.moveSubtreeToLeftSibling(key(r, 0, 3))),
        json("move left, already there", Effect.NOTHING, item, (w, r) -> w.moveSubtreeToLeftSibling(key(r, 0, 1))),
        json("move right", item, (w, r) -> w.moveSubtreeToRightSibling(key(r, 0, 0))),
        json("remove item", item, (w, r) -> w.remove()), json("remove member", member, (w, r) -> w.remove()),
        json("rename", member, (w, r) -> w.setObjectKeyName("n")),
        json("rename to the same name", member, (w, r) -> w.setObjectKeyName("a")),
        json("rename of an object member", w -> go(w, 0, 1, 1), (w, r) -> w.setObjectKeyName("n")),
        json("string value", item, (w, r) -> w.setStringValue("v")),
        json("number value", w -> go(w, 0, 3, 0), (w, r) -> w.setNumberValue(7)),
        json("boolean value", w -> go(w, 0, 4), (w, r) -> w.setBooleanValue(false)),
        json("string of a member", w -> go(w, 0, 5, 2), (w, r) -> w.setStringValue("v")),
        json("boolean of a member", w -> go(w, 0, 5, 3), (w, r) -> w.setBooleanValue(false)),
        json("number of a member", member, (w, r) -> w.setNumberValue(7)),
        json("replace null by null", w -> go(w, 0, 5, 1), (w, r) -> w.replaceObjectRecordValue(NullValue.INSTANCE)),
        json("member last of an empty object", w -> go(w, 0, 6),
            (w, r) -> w.insertObjectRecordAsLastChild("n", ObjectValue.INSTANCE)),
        json("string member last of an empty object", w -> go(w, 0, 6),
            (w, r) -> w.insertObjectRecordAsLastChild("n", value)),
        json("import of nothing", array,
            (w, r) -> w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[]"), JsonNodeTrx.Commit.NO,
                JsonNodeTrx.CheckParentNode.NO, JsonNodeTrx.SkipRootToken.YES)),
        json("replace member by number", member, (w, r) -> w.replaceObjectRecordValue(new NumberValue(7))),
        json("replace member by string", member, (w, r) -> w.replaceObjectRecordValue(value)),
        json("replace member by object", member, (w, r) -> w.replaceObjectRecordValue(ObjectValue.INSTANCE)));
  }

  // ---- what a tree holds: key, kind, name and value of every node in document order

  private static String dump(final XmlNodeReadOnlyTrx cursor) {
    final long start = cursor.getNodeKey();
    final StringBuilder tree = new StringBuilder();
    cursor.moveToDocumentRoot();
    dump(cursor, tree);
    cursor.moveTo(start);
    return tree.toString();
  }

  private static void dump(final XmlNodeReadOnlyTrx cursor, final StringBuilder tree) {
    final long node = cursor.getNodeKey();
    tree.append('(').append(node).append(' ').append(cursor.getKind()).append(' ').append(cursor.getName());
    if (cursor.getKind() == NodeKind.ELEMENT) {
      for (int i = 0; i < cursor.getNamespaceCount(); i++) {
        cursor.moveToNamespace(i);
        tree.append(' ').append(cursor.getName()).append(':').append(cursor.getName().getNamespaceURI());
        cursor.moveTo(node);
      }
      for (int i = 0; i < cursor.getAttributeCount(); i++) {
        cursor.moveToAttribute(i);
        tree.append(' ').append(cursor.getName()).append('=').append(cursor.getValue());
        cursor.moveTo(node);
      }
    } else if (cursor.getKind() != NodeKind.XML_DOCUMENT) {
      tree.append(' ').append(cursor.getValue());
    }
    if (cursor.moveToFirstChild()) {
      do {
        dump(cursor, tree);
      } while (cursor.moveToRightSibling());
    }
    cursor.moveTo(node);
    tree.append(')');
  }

  private static String dump(final JsonNodeReadOnlyTrx cursor) {
    final long start = cursor.getNodeKey();
    final StringBuilder tree = new StringBuilder();
    cursor.moveToDocumentRoot();
    dump(cursor, tree);
    cursor.moveTo(start);
    return tree.toString();
  }

  private static void dump(final JsonNodeReadOnlyTrx cursor, final StringBuilder tree) {
    final long node = cursor.getNodeKey();
    tree.append('(').append(node).append(' ').append(cursor.getKind()).append(' ').append(cursor.getName());
    if (!cursor.hasFirstChild() && !cursor.isObject() && !cursor.isArray() && !cursor.isDocumentRoot()) {
      tree.append(' ').append(cursor.getValue());
    }
    if (cursor.moveToFirstChild()) {
      do {
        dump(cursor, tree);
      } while (cursor.moveToRightSibling());
    }
    cursor.moveTo(node);
    tree.append(')');
  }

  // ---- the two rules

  /** The part of the state of a writer that no refused call may change. */
  private record State(long node, long maxNode, long maxPath, long sequence, String tree) {
    static State of(final XmlNodeTrx writer) {
      return new State(writer.getNodeKey(), writer.getMaxNodeKey(), writer.getPathSummary().getMaxNodeKey(),
          writer.getMutationSequence(), dump(writer));
    }

    static State of(final JsonNodeTrx writer) {
      return new State(writer.getNodeKey(), writer.getMaxNodeKey(), writer.getPathSummary().getMaxNodeKey(),
          writer.getMutationSequence(), dump(writer));
    }
  }

  private static void refuse(final NodeTrx writer, final Runnable call) {
    writer.markRollbackOnly(new IllegalStateException("half-way"));
    final SirixUsageException refusal = assertThrowsExactly(SirixUsageException.class, call::run);
    assertTrue(refusal.getMessage().contains("rollback-only"), refusal.getMessage());
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("xmlCalls")
  @Verifies("TXN-308")
  void aRollbackOnlyXmlWriterRefusesEveryCall(final XmlCall call) {
    withXml(-1, (session, writer, source) -> {
      call.position.accept(writer);
      final State before = State.of(writer);
      refuse(writer, () -> assertSame(writer, call.action.apply(writer, source)));
      assertEquals(before, State.of(writer));
      // The streaming import of the REST server inserts record by record with this switch on.
      ((InternalNodeTrx<?>) writer).setBulkInsertion(true);
      refuse(writer, () -> assertSame(writer, call.action.apply(writer, source)));
      assertEquals(before, State.of(writer));
      ((InternalNodeTrx<?>) writer).setBulkInsertion(false);

      writer.rollback();
      call.position.accept(writer);
      assertSame(writer, call.action.apply(writer, source));
      writer.commit();
    });
  }

  /** What a rollback-only writer holds may be half a change, so no call is judged by it. */
  @Test
  @Verifies("TXN-308")
  void aRollbackOnlyXmlWriterIsRefusedBeforeTheCallIsJudged() {
    withXml(-1, (session, writer, source) -> {
      go(writer, 0, 1);
      final State before = State.of(writer);
      refuse(writer, () -> ((InternalXmlNodeTrx) writer).replaceAttribute(new QNm("n"), "v"));
      go(source, 0, 3);
      assertTrue(source.moveToAttribute(0));
      refuse(writer, () -> writer.replaceNode(source));
      refuse(writer, () -> writer.moveSubtreeToRightSibling(before.node));
      assertEquals(before, State.of(writer));
      writer.rollback();
    });
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("jsonCalls")
  @Verifies("TXN-308")
  void aRollbackOnlyJsonWriterRefusesEveryCall(final JsonCall call) {
    withJson(-1, (session, writer, source) -> {
      call.position.accept(writer);
      final State before = State.of(writer);
      refuse(writer, () -> assertSame(writer, call.action.apply(writer, source)));
      assertEquals(before, State.of(writer));
      // The streaming import of the REST server inserts record by record with this switch on.
      ((InternalNodeTrx<?>) writer).setBulkInsertion(true);
      refuse(writer, () -> assertSame(writer, call.action.apply(writer, source)));
      assertEquals(before, State.of(writer));
      ((InternalNodeTrx<?>) writer).setBulkInsertion(false);

      writer.rollback();
      call.position.accept(writer);
      assertSame(writer, call.action.apply(writer, source));
      writer.commit();
    });
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("xmlCalls")
  @Verifies("TXN-309")
  void anXmlCallCountsItselfBehindWhatIsDue(final XmlCall call) {
    withXml(1, (session, writer, source) -> {
      go(writer, 0);
      writer.moveToAttribute(0);
      writer.setValue("due");
      final String due = dump(writer);
      final int revision = session.getMostRecentRevisionNumber();
      call.position.accept(writer);
      final long sequence = writer.getMutationSequence();
      assertSame(writer, call.action.apply(writer, source));
      final String after = dump(writer);
      assertEquals(call.effect != Effect.NOTHING, writer.getMutationSequence() > sequence);
      if (call.effect == Effect.CHANGE) {
        try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision + 1)) {
          assertEquals(due, dump(reader));
        }
      } else {
        assertEquals(revision, session.getMostRecentRevisionNumber());
      }

      // The next change publishes the call, whole.
      go(writer, 0);
      writer.moveToAttribute(0);
      writer.setValue("next");
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        assertTrue(reader.getRevisionNumber() > revision);
        assertEquals(after, dump(reader));
      }
      writer.rollback();
    });
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("jsonCalls")
  @Verifies("TXN-309")
  void aJsonCallCountsItselfBehindWhatIsDue(final JsonCall call) {
    withJson(1, (session, writer, source) -> {
      go(writer, 0, 5, 0);
      writer.setNumberValue(70);
      final String due = dump(writer);
      final int revision = session.getMostRecentRevisionNumber();
      call.position.accept(writer);
      final long sequence = writer.getMutationSequence();
      assertSame(writer, call.action.apply(writer, source));
      final String after = dump(writer);
      assertEquals(call.effect != Effect.NOTHING, writer.getMutationSequence() > sequence);
      if (call.effect == Effect.CHANGE) {
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision + 1)) {
          assertEquals(due, dump(reader));
        }
      } else {
        assertEquals(revision, session.getMostRecentRevisionNumber());
      }

      // The next change publishes the call, whole.
      writer.moveTo(Fixed.DOCUMENT_NODE_KEY.getStandardProperty());
      writer.moveToFirstChild();
      writer.insertNullValueAsLastChild();
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        assertTrue(reader.getRevisionNumber() > revision);
        assertEquals(after, dump(reader));
      }
      writer.rollback();
    });
  }

  @Test
  @Verifies("TXN-308")
  void aRollbackOnlyJsonWriterIsRefusedBeforeTheCallIsJudged() {
    withJson(-1, (session, writer, source) -> {
      go(writer, 0, 0);
      final State before = State.of(writer);
      final List<Runnable> misplaced = List.of(() -> writer.insertObjectRecordAsLastChild("n", ObjectValue.INSTANCE),
          () -> writer.insertObjectRecordAsLastChild("n", new StringValue("v")),
          () -> writer.insertObjectRecordAsFirstChild("n", ObjectValue.INSTANCE),
          () -> writer.insertObjectRecordAsLeftSibling("n", new StringValue("v")),
          () -> writer.insertObjectRecordAsRightSibling("n", ObjectValue.INSTANCE),
          () -> writer.insertObjectAsLastChild(), () -> writer.insertArrayAsLastChild(),
          () -> writer.insertNullValueAsLastChild(), () -> writer.setObjectKeyName("n"),
          () -> writer.setStringValue("v"), () -> writer.setBooleanValue(true),
          () -> writer.replaceObjectRecordValue(ObjectValue.INSTANCE),
          () -> writer.moveSubtreeToRightSibling(before.node), () -> writer.moveSubtreeToFirstChild(before.node));
      for (final Runnable call : misplaced) {
        refuse(writer, call);
        assertEquals(before, State.of(writer));
      }
      writer.rollback();
    });
  }

  /** The input of an import may come out of the writer itself, whose change then fails half-way. */
  @Test
  @Verifies("TXN-308")
  void anImportWhoseInputMakesTheWriterRollbackOnlyIsRefusedBeforeItCounts() {
    withJson(-1, (session, writer, source) -> {
      go(writer, 0);
      final State before = State.of(writer);
      final JsonReader input = new JsonReader(new StringReader("{\"x\":1}") {
        @Override
        public int read(final char[] buffer, final int offset, final int length) throws IOException {
          writer.markRollbackOnly(new IllegalStateException("half-way"));
          return super.read(buffer, offset, length);
        }
      });
      assertThrowsExactly(SirixUsageException.class,
          () -> writer.insertSubtreeAsFirstChild(input, JsonNodeTrx.Commit.NO));
      assertEquals(before, State.of(writer));
      writer.rollback();
    });
  }

  /** The copy of a node under its own key follows both rules; its source is a longer document. */
  @Test
  @Verifies("TXN-308")
  void aCopyUnderTheSameKeyAsksAndCountsLikeEveryCall() {
    final Path path = directory.resolve("source");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final JsonResourceSession longer = database.beginResourceSession("data");
          final JsonNodeTrx longWriter = longer.beginNodeTrx()) {
        longWriter.insertArrayAsFirstChild();
        for (int i = 0; i < 100; i++) {
          longWriter.insertStringValueAsFirstChild("s" + i);
          longWriter.moveToParent();
        }
        longWriter.commit();
        try (final JsonNodeReadOnlyTrx source = longer.beginNodeReadOnlyTrx()) {
          assertTrue(source.moveTo(source.getMaxNodeKey()));
          withJson(1, (session, writer, unused) -> {
            go(writer, 0);
            final State before = State.of(writer);
            refuse(writer, () -> writer.copyNodeWithKey(source, InsertPosition.AS_FIRST_CHILD));
            assertEquals(before, State.of(writer));
            writer.rollback();

            go(writer, 0, 5, 0);
            writer.setNumberValue(70);
            final String due = dump(writer);
            final int revision = session.getMostRecentRevisionNumber();
            go(writer, 0);
            writer.copyNodeWithKey(source, InsertPosition.AS_FIRST_CHILD);
            assertEquals(source.getNodeKey(), writer.getNodeKey());
            assertEquals("s99", writer.getValue());
            try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision + 1)) {
              assertEquals(due, dump(reader));
            }
            writer.rollback();
          });
        }
      }
    }
  }

  private interface XmlBody {
    void run(XmlResourceSession session, XmlNodeTrx writer, XmlNodeReadOnlyTrx source);
  }

  private interface JsonBody {
    void run(JsonResourceSession session, JsonNodeTrx writer, JsonNodeReadOnlyTrx source);
  }

  private void withXml(final int limit, final XmlBody body) {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final XmlResourceSession session = database.beginResourceSession("data")) {
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(XML), XmlNodeTrx.Commit.No);
          writer.commit();
        }
        try (final XmlNodeReadOnlyTrx source = session.beginNodeReadOnlyTrx();
            final XmlNodeTrx writer = limit < 0
                ? session.beginNodeTrx()
                : session.beginNodeTrx(limit)) {
          body.run(session, writer, source);
        }
      }
    }
  }

  private void withJson(final int limit, final JsonBody body) {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final JsonResourceSession session = database.beginResourceSession("data")) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(JSON), JsonNodeTrx.Commit.NO);
          writer.commit();
        }
        try (final JsonNodeReadOnlyTrx source = session.beginNodeReadOnlyTrx();
            final JsonNodeTrx writer = limit < 0
                ? session.beginNodeTrx()
                : session.beginNodeTrx(limit)) {
          body.run(session, writer, source);
        }
      }
    }
  }
}
