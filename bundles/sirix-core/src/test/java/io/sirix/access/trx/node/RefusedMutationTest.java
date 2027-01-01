/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.google.gson.stream.JsonReader;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.InternalJsonNodeTrx;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.objectvalue.ByteStringValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.PrimitiveNumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.access.trx.node.xml.XmlIndexController;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.replay.JsonIdentityDeltaReader;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import io.sirix.settings.Fixed;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** A rejected node call is invisible even when the next valid mutation is due to auto-commit. */
final class RefusedMutationTest {
  @TempDir
  Path directory;

  record Case(String name, Consumer<Path> run) {
    @Override
    public String toString() {
      return name;
    }
  }

  private static Case json(String name, Consumer<JsonNodeTrx> position,
      BiConsumer<JsonNodeTrx, JsonNodeReadOnlyTrx> action) {
    return new Case("JSON " + name, path -> {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder("data").hashType(HashType.ROLLING).build());
        try (final JsonResourceSession session = database.beginResourceSession("data")) {
          try (final JsonNodeTrx writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,{\"a\":2}]"), JsonNodeTrx.Commit.NO);
            writer.commit();
          }
          try (final JsonNodeReadOnlyTrx source = session.beginNodeReadOnlyTrx();
              final JsonNodeTrx writer = session.beginNodeTrx(1)) {
            writer.moveToFirstChild();
            writer.moveToFirstChild();
            writer.setNumberValue(7);
            writer.moveToDocumentRoot();
            position.accept(writer);
            final int revision = session.getMostRecentRevisionNumber();
            checkRefusal(writer, () -> action.accept(writer, source));
            assertEquals(revision, session.getMostRecentRevisionNumber());
            writer.moveToDocumentRoot();
            writer.moveToFirstChild();
            writer.moveToFirstChild();
            assertEquals(7, writer.getNumberValue().intValue());
            writer.setNumberValue(8);
            assertEquals(revision + 1, session.getMostRecentRevisionNumber());
            writer.rollback();
          }
        }
      }
    });
  }

  private static Case xml(String name, Consumer<XmlNodeTrx> position,
      BiConsumer<XmlNodeTrx, XmlNodeReadOnlyTrx> action) {
    return new Case("XML " + name, path -> {
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
      try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder("data").hashType(HashType.ROLLING).build());
        try (final XmlResourceSession session = database.beginResourceSession("data")) {
          try (final XmlNodeTrx writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(
                XmlShredder.createStringReader("<r xmlns:p='u' xmlns:q='v' a='1' b='2'><c>text</c></r>"),
                XmlNodeTrx.Commit.No);
            writer.commit();
          }
          try (final XmlNodeReadOnlyTrx source = session.beginNodeReadOnlyTrx();
              final XmlNodeTrx writer = session.beginNodeTrx(1)) {
            writer.moveToFirstChild();
            writer.moveToAttribute(0);
            writer.setValue("7");
            writer.moveToDocumentRoot();
            position.accept(writer);
            final int revision = session.getMostRecentRevisionNumber();
            checkRefusal(writer, () -> action.accept(writer, source));
            assertEquals(revision, session.getMostRecentRevisionNumber());
            writer.moveToDocumentRoot();
            writer.moveToFirstChild();
            while (writer.getKind() != NodeKind.ELEMENT && writer.moveToRightSibling()) {
              // A preflight case has a leading processing instruction.
            }
            assertEquals(2, writer.getAttributeCount());
            assertEquals(2, writer.getNamespaceCount());
            writer.moveToAttribute(1);
            assertEquals(new QNm("b"), writer.getName());
            assertEquals("2", writer.getValue());
            writer.moveToParent();
            writer.moveToAttribute(0);
            assertEquals(new QNm("a"), writer.getName());
            assertEquals("7", writer.getValue());
            writer.setValue("8");
            assertEquals(revision + 1, session.getMostRecentRevisionNumber());
            writer.rollback();
          }
        }
      }
    });
  }

  private static void checkRefusal(final NodeTrx writer, final Runnable call) {
    final long nodeKey = writer.getNodeKey();
    final long maxNodeKey = writer.getMaxNodeKey();
    final long maxPathKey = writer.getPathSummary().getMaxNodeKey();
    final long hash = writer.getHash();
    final long sequence = writer.getMutationSequence();
    writer.moveTo(Fixed.DOCUMENT_NODE_KEY.getStandardProperty());
    final long documentHash = writer.getHash();
    writer.moveTo(nodeKey);
    assertThrows(RuntimeException.class, call::run);
    assertEquals(nodeKey, writer.getNodeKey());
    assertEquals(maxNodeKey, writer.getMaxNodeKey());
    assertEquals(maxPathKey, writer.getPathSummary().getMaxNodeKey());
    assertEquals(hash, writer.getHash());
    assertEquals(sequence, writer.getMutationSequence());
    writer.moveTo(Fixed.DOCUMENT_NODE_KEY.getStandardProperty());
    assertEquals(documentHash, writer.getHash());
    writer.moveTo(nodeKey);
  }

  private static void xmlAttribute(XmlNodeTrx writer) {
    writer.moveToFirstChild();
    writer.moveToAttribute(0);
  }

  private static void xmlNamespace(XmlNodeTrx writer) {
    writer.moveToFirstChild();
    writer.moveToNamespace(0);
  }

  private static void jsonScalar(JsonNodeTrx writer) {
    writer.moveToFirstChild();
    writer.moveToFirstChild();
  }

  private static void xmlText(XmlNodeTrx writer) {
    writer.moveToFirstChild();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
  }

  private static long textOfTheChild(final XmlNodeReadOnlyTrx reader) {
    reader.moveToDocumentRoot();
    reader.moveToFirstChild();
    reader.moveToFirstChild();
    assertTrue(reader.moveToFirstChild());
    return reader.getNodeKey();
  }

  private static void jsonObject(JsonNodeTrx writer) {
    writer.moveToFirstChild();
    writer.moveToFirstChild();
    writer.moveToRightSibling();
  }

  private static void jsonMember(JsonNodeTrx writer) {
    jsonObject(writer);
    writer.moveToFirstChild();
  }

  private static void armProjection(final JsonNodeTrx writer) {
    final var controller =
        (JsonIndexController) writer.getResourceSession().getWtxIndexController(writer.getRevisionNumber());
    final var definition = IndexDefs.createProjectionIdxDef(parse("/[]/rows/[]", PathParser.Type.JSON),
        List.of(parse("/[]/rows/[]/score", PathParser.Type.JSON)), List.of(Type.LON), 0, IndexDef.DbType.JSON);
    controller.createProjectionIndexesAtLoadStart(Set.of(definition), writer);
  }

  private static void armProjection(final XmlNodeTrx writer) {
    final var controller =
        (XmlIndexController) writer.getResourceSession().getWtxIndexController(writer.getRevisionNumber());
    final var definition = IndexDefs.createProjectionIdxDef(parse("/rows/row", PathParser.Type.XML),
        List.of(parse("/rows/row/score", PathParser.Type.XML)), List.of(Type.LON), 0, IndexDef.DbType.XML);
    controller.createProjectionIndexesAtLoadStart(Set.of(definition), writer, 1);
  }

  private record InvalidValue(NodeKind kind, Object payload) implements ObjectRecordValue<Object> {
    @Override
    public NodeKind getKind() {
      return kind;
    }

    @Override
    public Object getValue() {
      return payload;
    }
  }

  private record InvalidPrimitiveNumber(byte primitiveType, long primitiveValue) implements PrimitiveNumberValue {
    @Override
    public NodeKind getKind() {
      return NodeKind.NUMBER_VALUE;
    }

    @Override
    public Number getValue() {
      return primitiveValue;
    }
  }

  private static void withParser(final Consumer<JsonParser> action) {
    try (final JsonParser parser = new JsonFactory().createParser("[]")) {
      action.accept(parser);
    } catch (final IOException failure) {
      throw new AssertionError(failure);
    }
  }

  static Stream<Case> refusals() {
    return Stream.of(json("remove document", w -> {
    }, (w, r) -> w.remove()),
        json("object left", JsonNodeTrx::moveToFirstChild, (w, r) -> w.insertObjectAsLeftSibling()),
        json("object right", JsonNodeTrx::moveToFirstChild, (w, r) -> w.insertObjectAsRightSibling()),
        json("array left", JsonNodeTrx::moveToFirstChild, (w, r) -> w.insertArrayAsLeftSibling()),
        json("array right", JsonNodeTrx::moveToFirstChild, (w, r) -> w.insertArrayAsRightSibling()),
        json("string left", JsonNodeTrx::moveToFirstChild, (w, r) -> w.insertStringValueAsLeftSibling("v")),
        json("string right", JsonNodeTrx::moveToFirstChild, (w, r) -> w.insertStringValueAsRightSibling("v")),
        json("number left", JsonNodeTrx::moveToFirstChild, (w, r) -> w.insertNumberValueAsLeftSibling(2)),
        json("number right", JsonNodeTrx::moveToFirstChild, (w, r) -> w.insertNumberValueAsRightSibling(2)),
        json("boolean left", JsonNodeTrx::moveToFirstChild, (w, r) -> w.insertBooleanValueAsLeftSibling(true)),
        json("boolean right", JsonNodeTrx::moveToFirstChild, (w, r) -> w.insertBooleanValueAsRightSibling(true)),
        json("null left", JsonNodeTrx::moveToFirstChild, (w, r) -> w.insertNullValueAsLeftSibling()),
        json("null right", JsonNodeTrx::moveToFirstChild, (w, r) -> w.insertNullValueAsRightSibling()),
        json("object child of number", w -> {
          w.moveToFirstChild();
          w.moveToFirstChild();
        }, (w, r) -> w.insertObjectAsFirstChild()),
        json("array child of object", RefusedMutationTest::jsonObject, (w, r) -> w.insertArrayAsLastChild()),
        json("primitive child of object", RefusedMutationTest::jsonObject, (w, r) -> w.insertNullValueAsFirstChild()),
        json("object last child of number", RefusedMutationTest::jsonScalar, (w, r) -> w.insertObjectAsLastChild()),
        json("array first child of number", RefusedMutationTest::jsonScalar, (w, r) -> w.insertArrayAsFirstChild()),
        json("string first child of number", RefusedMutationTest::jsonScalar,
            (w, r) -> w.insertStringValueAsFirstChild("v")),
        json("string last child of number", RefusedMutationTest::jsonScalar,
            (w, r) -> w.insertStringValueAsLastChild("v")),
        json("number first child of number", RefusedMutationTest::jsonScalar,
            (w, r) -> w.insertNumberValueAsFirstChild(2)),
        json("number last child of number", RefusedMutationTest::jsonScalar,
            (w, r) -> w.insertNumberValueAsLastChild(2)),
        json("boolean first child of number", RefusedMutationTest::jsonScalar,
            (w, r) -> w.insertBooleanValueAsFirstChild(true)),
        json("boolean last child of number", RefusedMutationTest::jsonScalar,
            (w, r) -> w.insertBooleanValueAsLastChild(true)),
        json("null last child of number", RefusedMutationTest::jsonScalar, (w, r) -> w.insertNullValueAsLastChild()),
        json("invalid string slice last child", JsonNodeTrx::moveToFirstChild,
            (w, r) -> ((InternalJsonNodeTrx) w).insertStringValueAsLastChild(new byte[1], 0, 2)),
        json("invalid string slice left sibling", RefusedMutationTest::jsonScalar,
            (w, r) -> ((InternalJsonNodeTrx) w).insertStringValueAsLeftSibling(new byte[1], 0, 2)),
        json("invalid string slice child", JsonNodeTrx::moveToFirstChild,
            (w, r) -> ((InternalJsonNodeTrx) w).insertStringValueAsFirstChild(new byte[1], 0, 2)),
        json("invalid string slice sibling", w -> {
          w.moveToFirstChild();
          w.moveToFirstChild();
        }, (w, r) -> ((InternalJsonNodeTrx) w).insertStringValueAsRightSibling(new byte[1], 0, 2)),
        json("named child of array", JsonNodeTrx::moveToFirstChild,
            (w, r) -> w.insertObjectRecordAsLastChild("x", ObjectValue.INSTANCE)),
        json("named sibling of array", JsonNodeTrx::moveToFirstChild,
            (w, r) -> w.insertObjectRecordAsLeftSibling("x", new StringValue("v"))),
        json("named first child of array", JsonNodeTrx::moveToFirstChild,
            (w, r) -> w.insertObjectRecordAsFirstChild("x", ObjectValue.INSTANCE)),
        json("named right sibling of array", RefusedMutationTest::jsonScalar,
            (w, r) -> w.insertObjectRecordAsRightSibling("x", ObjectValue.INSTANCE)),
        json("invalid fused string carrier", RefusedMutationTest::jsonMember,
            (w, r) -> w.insertObjectRecordWithPrimitiveAsRightSibling("x", new ByteStringValue())),
        json("invalid fused integer carrier", RefusedMutationTest::jsonObject,
            (w, r) -> w.insertObjectRecordWithPrimitiveAsFirstChild("x",
                new InvalidPrimitiveNumber(PrimitiveNumberValue.INT, Long.MAX_VALUE))),
        json("invalid primitive tag", RefusedMutationTest::jsonObject,
            (w, r) -> w.insertObjectRecordWithPrimitiveAsFirstChild("x", new InvalidPrimitiveNumber((byte) 99, 0))),
        json("invalid primitive carrier", RefusedMutationTest::jsonObject,
            (w, r) -> w.insertObjectRecordWithPrimitiveAsFirstChild("x", ObjectValue.INSTANCE)),
        json("invalid last child carrier", RefusedMutationTest::jsonObject,
            (w, r) -> w.insertObjectRecordAsLastChild("x", new InvalidValue(NodeKind.BOOLEAN_VALUE, "v"))),
        json("invalid replacement kind", RefusedMutationTest::jsonMember,
            (w, r) -> w.replaceObjectRecordValue(new InvalidValue(NodeKind.UNKNOWN, null))),
        json("invalid replacement number", RefusedMutationTest::jsonMember,
            (w, r) -> w.replaceObjectRecordValue(new InvalidValue(NodeKind.NUMBER_VALUE, Double.NaN))),
        json("positive infinite replacement", RefusedMutationTest::jsonMember,
            (w, r) -> w.replaceObjectRecordValue(new InvalidValue(NodeKind.NUMBER_VALUE, Double.POSITIVE_INFINITY))),
        json("negative infinite replacement", RefusedMutationTest::jsonMember,
            (w, r) -> w.replaceObjectRecordValue(new InvalidValue(NodeKind.NUMBER_VALUE, Float.NEGATIVE_INFINITY))),
        json("nonfinite named insert", RefusedMutationTest::jsonObject,
            (w, r) -> w.insertObjectRecordAsFirstChild("bad", new InvalidValue(NodeKind.NUMBER_VALUE, Double.NaN))),
        json("nonfinite primitive insert", RefusedMutationTest::jsonObject,
            (w, r) -> w.insertObjectRecordWithPrimitiveAsFirstChild("bad",
                new InvalidValue(NodeKind.NUMBER_VALUE, Double.POSITIVE_INFINITY))),
        json("nonfinite named sibling", RefusedMutationTest::jsonMember,
            (w, r) -> w.insertObjectRecordAsRightSibling("bad",
                new InvalidValue(NodeKind.NUMBER_VALUE, Float.NEGATIVE_INFINITY))),
        json("invalid rename", RefusedMutationTest::jsonMember, (w, r) -> w.setObjectKeyName("x\uD800")),
        json("invalid set string", RefusedMutationTest::jsonMember, (w, r) -> w.setStringValue("v")),
        json("invalid set bool", RefusedMutationTest::jsonMember, (w, r) -> w.setBooleanValue(true)),
        json("invalid set number", RefusedMutationTest::jsonMember, (w, r) -> w.setNumberValue(Double.NaN)),
        json("copy allocated key", JsonNodeTrx::moveToFirstChild, (w, r) -> {
          r.moveToFirstChild();
          w.copyNodeWithKey(r, InsertPosition.AS_FIRST_CHILD);
        }), json("copy first child of number", RefusedMutationTest::jsonScalar, (w, r) -> {
          r.moveToFirstChild();
          w.copySubtreeAsFirstChild(r);
        }), json("copy right sibling of root", JsonNodeTrx::moveToFirstChild, (w, r) -> {
          r.moveToFirstChild();
          w.copySubtreeAsRightSibling(r);
        }), json("move left sibling of document", w -> {
        }, (w, r) -> w.moveSubtreeToLeftSibling(w.getFirstChildKey())), json("move right sibling of document", w -> {
        }, (w, r) -> w.moveSubtreeToRightSibling(w.getFirstChildKey())),
        json("move first child of number", RefusedMutationTest::jsonScalar,
            (w, r) -> w.moveSubtreeToFirstChild(w.getParentKey())),
        json("copy sibling", JsonNodeTrx::moveToFirstChild, (w, r) -> {
          r.moveToFirstChild();
          w.copySubtreeAsLeftSibling(r);
        }), json("move ancestor", w -> {
          w.moveToFirstChild();
          w.moveToFirstChild();
        }, (w, r) -> w.moveSubtreeToRightSibling(w.getParentKey())), json("move left refused by delegate", w -> {
          w.moveToFirstChild();
          w.moveToFirstChild();
        }, (w, r) -> w.moveSubtreeToLeftSibling(w.getParentKey())),
        json("rename during append-only projection load", w -> {
          armProjection(w);
          jsonMember(w);
        }, (w, r) -> w.setObjectKeyName("changed")), json("move during append-only projection load", w -> {
          armProjection(w);
          w.moveToFirstChild();
        }, (w, r) -> {
          final long first = w.getFirstChildKey();
          w.moveToFirstChild();
          final long second = w.getRightSiblingKey();
          w.moveToParent();
          assertEquals(first, w.getFirstChildKey());
          w.moveSubtreeToFirstChild(second);
        }), json("move right during append-only projection load", w -> {
          armProjection(w);
          w.moveToFirstChild();
          w.moveToFirstChild();
          w.moveToRightSibling();
        }, (w, r) -> w.moveSubtreeToRightSibling(w.getLeftSiblingKey())),
        json("string of a number", RefusedMutationTest::jsonObject,
            (w, r) -> w.insertObjectRecordAsFirstChild("x", new InvalidValue(NodeKind.STRING_VALUE, 5))),
        json("stream first child of number", RefusedMutationTest::jsonScalar,
            (w, r) -> w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[]"), JsonNodeTrx.Commit.NO)),
        json("stream left sibling of root", JsonNodeTrx::moveToFirstChild,
            (w, r) -> w.insertSubtreeAsLeftSibling(JsonShredder.createStringReader("[]"), JsonNodeTrx.Commit.NO)),
        json("Jackson stream last child of number", RefusedMutationTest::jsonScalar,
            (w, r) -> withParser(parser -> w.insertSubtreeAsLastChild(parser, JsonNodeTrx.Commit.NO))),
        json("atomic item import", JsonNodeTrx::moveToFirstChild,
            (w, r) -> w.insertSubtreeAsFirstChild(new Str("not a subtree"), JsonNodeTrx.Commit.NO)),
        json("LDJSON into number", RefusedMutationTest::jsonScalar,
            (w, r) -> withParser(parser -> w.insertLdjsonAsFirstChild(parser, JsonNodeTrx.Commit.NO))),
        json("identity import into dirty epoch", JsonNodeTrx::moveToFirstChild,
            (w, r) -> ((InternalJsonNodeTrx) w).importRevision(JsonIdentityDeltaReader.snapshot(r, 1), r)),
        xml("stream first child of text", RefusedMutationTest::xmlText,
            (w, r) -> w.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<x/>"), XmlNodeTrx.Commit.No)),
        xml("stream first child of attribute", RefusedMutationTest::xmlAttribute,
            (w, r) -> w.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<x/>"), XmlNodeTrx.Commit.No)),
        xml("stream left sibling of namespace", RefusedMutationTest::xmlNamespace,
            (w, r) -> w.insertSubtreeAsLeftSibling(XmlShredder.createStringReader("<x/>"), XmlNodeTrx.Commit.No)),
        xml("stream right sibling of document", w -> {
        }, (w, r) -> w.insertSubtreeAsRightSibling(XmlShredder.createStringReader("<x/>"), XmlNodeTrx.Commit.No)),
        xml("remove document", w -> {
        }, (w, r) -> w.remove()), xml("text as document child", w -> {
        }, (w, r) -> w.insertTextAsFirstChild("v")), xml("element child of attribute",
            RefusedMutationTest::xmlAttribute, (w, r) -> w.insertElementAsFirstChild(new QNm("v"))),
        xml("element left of document", w -> {
        }, (w, r) -> w.insertElementAsLeftSibling(new QNm("v"))), xml("element right of namespace",
            RefusedMutationTest::xmlNamespace, (w, r) -> w.insertElementAsRightSibling(new QNm("v"))),
        xml("PI right of document", w -> {
        }, (w, r) -> w.insertPIAsRightSibling("target", "v")), xml("comment left of document", w -> {
        }, (w, r) -> w.insertCommentAsLeftSibling("v")), xml("comment right of document", w -> {
        }, (w, r) -> w.insertCommentAsRightSibling("v")), xml("text left of document", w -> {
        }, (w, r) -> w.insertTextAsLeftSibling("v")), xml("text right of document", w -> {
        }, (w, r) -> w.insertTextAsRightSibling("v")),
        xml("text child of text", RefusedMutationTest::xmlText, (w, r) -> w.insertTextAsFirstChild("v")),
        xml("PI invalid target", XmlNodeTrx::moveToFirstChild, (w, r) -> w.insertPIAsFirstChild("bad target", "v")),
        xml("PI left of document", w -> {
        }, (w, r) -> w.insertPIAsLeftSibling("target", "v")),
        xml("comment invalid", XmlNodeTrx::moveToFirstChild, (w, r) -> w.insertCommentAsRightSibling("--")),
        xml("text empty", XmlNodeTrx::moveToFirstChild, (w, r) -> w.insertTextAsRightSibling("")),
        xml("attribute on document", w -> {
        }, (w, r) -> w.insertAttribute(new QNm("v"), "v")),
        xml("rename attribute to existing name", RefusedMutationTest::xmlAttribute, (w, r) -> w.setName(new QNm("b"))),
        xml("rename namespace to existing prefix", RefusedMutationTest::xmlNamespace,
            (w, r) -> w.setName(new QNm("different", "q", ""))),
        xml("rename element to conflicting namespace binding", XmlNodeTrx::moveToFirstChild,
            (w, r) -> w.setName(new QNm("different", "p", "new"))),
        xml("rename attribute to conflicting namespace binding", RefusedMutationTest::xmlAttribute,
            (w, r) -> w.setName(new QNm("different", "p", "new"))),
        xml("rename invalid", RefusedMutationTest::xmlAttribute, (w, r) -> w.setName(new QNm("bad name"))),
        xml("value invalid", RefusedMutationTest::xmlAttribute, (w, r) -> w.setValue("\uD800")),
        xml("duplicate namespace", XmlNodeTrx::moveToFirstChild, (w, r) -> w.insertNamespace(new QNm("u", "p", ""))),
        xml("replace root element with text", XmlNodeTrx::moveToFirstChild, (w, r) -> {
          r.moveToFirstChild();
          r.moveToFirstChild();
          r.moveToFirstChild();
          w.replaceNode(r);
        }), xml("PI child of text", w -> {
          w.moveToFirstChild();
          w.moveToFirstChild();
          w.moveToFirstChild();
        }, (w, r) -> w.insertPIAsFirstChild("target", "value")), xml("comment child of text", w -> {
          w.moveToFirstChild();
          w.moveToFirstChild();
          w.moveToFirstChild();
        }, (w, r) -> w.insertCommentAsFirstChild("value")), xml("replace document with stream", w -> {
        }, (w, r) -> w.replaceNode(XmlShredder.createStringReader("<x/>"))),
        xml("replace attribute with stream", RefusedMutationTest::xmlAttribute,
            (w, r) -> w.replaceNode(XmlShredder.createStringReader("<x/>"))),
        xml("replace namespace with stream", RefusedMutationTest::xmlNamespace,
            (w, r) -> w.replaceNode(XmlShredder.createStringReader("<x/>"))),
        xml("replace attribute with duplicate", RefusedMutationTest::xmlAttribute, (w, r) -> {
          r.moveToFirstChild();
          r.moveToAttribute(1);
          w.replaceNode(r);
        }), xml("replace namespace with duplicate", RefusedMutationTest::xmlNamespace, (w, r) -> {
          r.moveToFirstChild();
          r.moveToNamespace(1);
          w.replaceNode(r);
        }),
        xml("replace attribute with invalid name", RefusedMutationTest::xmlAttribute,
            (w, r) -> ((InternalXmlNodeTrx) w).replaceAttribute(new QNm("bad name"), "v")),
        xml("replace attribute with invalid value", RefusedMutationTest::xmlAttribute,
            (w, r) -> ((InternalXmlNodeTrx) w).replaceAttribute(new QNm("n"), "\uD800")),
        xml("replace attribute at an element", XmlNodeTrx::moveToFirstChild,
            (w, r) -> ((InternalXmlNodeTrx) w).replaceAttribute(new QNm("n"), "v")),
        xml("replace attribute with element", RefusedMutationTest::xmlAttribute, (w, r) -> {
          r.moveToFirstChild();
          w.replaceNode(r);
        }), xml("replace namespace with element", RefusedMutationTest::xmlNamespace, (w, r) -> {
          r.moveToFirstChild();
          w.replaceNode(r);
        }), xml("replace document with element", w -> {
        }, (w, r) -> {
          r.moveToFirstChild();
          w.replaceNode(r);
        }), xml("copy left sibling of document", w -> {
        }, (w, r) -> {
          r.moveToFirstChild();
          w.copySubtreeAsLeftSibling(r);
        }), xml("copy right sibling of root", XmlNodeTrx::moveToFirstChild, (w, r) -> {
          r.moveToFirstChild();
          w.copySubtreeAsRightSibling(r);
        }), xml("move left sibling of document", w -> {
        }, (w, r) -> w.moveSubtreeToLeftSibling(w.getFirstChildKey())), xml("move right sibling of document", w -> {
        }, (w, r) -> w.moveSubtreeToRightSibling(w.getFirstChildKey())),
        xml("move first child of text", RefusedMutationTest::xmlText,
            (w, r) -> w.moveSubtreeToFirstChild(w.getParentKey())),
        xml("copy nonstructural source", XmlNodeTrx::moveToFirstChild, (w, r) -> {
          r.moveToFirstChild();
          r.moveToAttribute(0);
          w.copySubtreeAsFirstChild(r);
        }), xml("rename during append-only projection load", w -> {
          armProjection(w);
          w.moveToFirstChild();
        }, (w, r) -> w.setName(new QNm("changed"))), xml("move during append-only projection load", w -> {
          armProjection(w);
          w.moveToFirstChild();
        }, (w, r) -> w.moveSubtreeToFirstChild(textOfTheChild(r))),
        xml("move right during append-only projection load", w -> {
          armProjection(w);
          w.moveToFirstChild();
          w.moveToFirstChild();
        }, (w, r) -> w.moveSubtreeToRightSibling(textOfTheChild(r))), xml("move left refused by delegate", w -> {
          w.moveToFirstChild();
          w.moveToFirstChild();
        }, (w, r) -> w.moveSubtreeToLeftSibling(w.getParentKey())), xml("move ancestor", w -> {
          w.moveToFirstChild();
          w.moveToFirstChild();
        }, (w, r) -> w.moveSubtreeToRightSibling(w.getParentKey())));
  }

  @Test
  @Verifies("TXN-921")
  void aFailedStreamingReplacementCannotCommitPartialInput() {
    final Path path = directory.resolve("stream-replacement");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final XmlResourceSession session = database.beginResourceSession("data");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><old/></r>"), XmlNodeTrx.Commit.No);
        writer.commit();
        final int revision = session.getMostRecentRevisionNumber();
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        assertThrows(RuntimeException.class,
            () -> writer.replaceNode(XmlShredder.createStringReader("<new><child></new>")));
        assertThrows(RuntimeException.class, writer::commit);
        assertEquals(revision, session.getMostRecentRevisionNumber());
        writer.rollback();
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        assertEquals(new QNm("old"), writer.getName());
        writer.setName(new QNm("updated"));
        writer.commit();
        assertEquals(revision + 1, session.getMostRecentRevisionNumber());
      }
    }
  }

  /** What is in place needs no move, so nothing about the load speaks against the call. */
  /**
   * A place the current node does not have is a wrong use of the call, for a subtree as for a single
   * value.
   */
  @Test
  @Verifies("TXN-921")
  @Verifies("REST-229")
  void aJsonSubtreeIsRefusedWhereItCannotStand() {
    json("subtree", JsonNodeTrx::moveToFirstChild, (writer, _) -> {
      final long array = writer.getNodeKey();
      jsonScalar(writer);
      refuseSubtree(writer::insertSubtreeAsFirstChild, "[3]", "{\"b\":3}");
      writer.moveToDocumentRoot();
      jsonMember(writer);
      refuseSubtree(writer::insertSubtreeAsFirstChild, "[3]", "{\"b\":3}");
      refuseSubtree(writer::insertSubtreeAsLeftSibling, "[3]", "{\"b\":3}");
      refuseSubtree(writer::insertSubtreeAsRightSibling, "[3]", "{\"b\":3}");
      writer.moveToDocumentRoot();
      jsonObject(writer);
      refuseSubtree(writer::insertSubtreeAsFirstChild, "[3]");
      writer.moveTo(array);
      refuseSubtree(writer::insertSubtreeAsLeftSibling, "[3]", "{\"b\":3}");
      refuseSubtree(writer::insertSubtreeAsRightSibling, "[3]", "{\"b\":3}");
      throw new SirixUsageException("All refused.");
    }).run().accept(directory.resolve("database"));
  }

  private static void refuseSubtree(final Consumer<JsonReader> call, final String... contents) {
    for (final String content : contents) {
      assertThrows(SirixUsageException.class, () -> call.accept(JsonShredder.createStringReader(content)), content);
    }
  }

  @Test
  @Verifies("JAPI-312")
  void aMoveToTheSamePlaceIsAcceptedDuringAnAppendOnlyLoad() {
    final Path path = directory.resolve("same-place");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final JsonResourceSession session = database.beginResourceSession("data");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,{\"a\":2}]"), JsonNodeTrx.Commit.NO);
        writer.commit();
        armProjection(writer);
        jsonScalar(writer);
        final long first = writer.getNodeKey();
        final long second = writer.getRightSiblingKey();
        writer.moveSubtreeToRightSibling(second);
        assertTrue(writer.moveTo(first));
        assertEquals(second, writer.getRightSiblingKey());
        writer.rollback();
      }
    }
  }

  /** The same for XML; an attribute has no subtree, so its name is no structural change either. */
  @Test
  @Verifies("JAPI-312")
  void xmlCallsThatChangeNoStructureAreAcceptedDuringAnAppendOnlyLoad() {
    final Path path = directory.resolve("xml-same-place");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final XmlResourceSession session = database.beginResourceSession("data");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r x='1'><a/><b/></r>"), XmlNodeTrx.Commit.No);
        writer.commit();
        armProjection(writer);
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        final long root = writer.getNodeKey();
        final long first = writer.getFirstChildKey();
        writer.moveSubtreeToFirstChild(first);
        assertTrue(writer.moveTo(first));
        final long second = writer.getRightSiblingKey();
        writer.moveSubtreeToRightSibling(second);
        assertTrue(writer.moveTo(first));
        assertEquals(second, writer.getRightSiblingKey());
        writer.setName(new QNm("a"));
        assertTrue(writer.moveTo(root));
        assertEquals(first, writer.getFirstChildKey());
        assertTrue(writer.moveToAttribute(0));
        writer.setName(new QNm("y"));
        assertEquals(new QNm("y"), writer.getName());
        writer.rollback();
      }
    }
  }

  /**
   * The load appends records in document order, so a changed structure would leave them wrong. Its
   * listener refuses the change itself, also when the caller did not ask before.
   */
  @Test
  @Verifies("TXN-921")
  void theRunningLoadItselfRefusesAStructuralChange() {
    final Path path = directory.resolve("load");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final XmlResourceSession session = database.beginResourceSession("data");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><a/></r>"), XmlNodeTrx.Commit.No);
        writer.commit();
        writer.moveToDocumentRoot();
        final long root = writer.getFirstChildKey();
        armProjection(writer);
        final var controller = session.getWtxIndexController(writer.getRevisionNumber());
        assertThrows(IllegalStateException.class, () -> controller.notifyBeforeStructuralChange(root));
        writer.rollback();
      }
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("refusals")
  @Verifies("TXN-921")
  void refusedCallLeavesTheTransactionUnchanged(final Case testCase) {
    testCase.run().accept(directory.resolve("store"));
  }
}
