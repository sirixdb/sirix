/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A writer whose commit has an unknown outcome reports that to every call that would change the
 * document, wherever its cursor stands and whatever the call would look at first
 * ({@code spec: TXN-705} clause 3).
 */
@Isolated
@Verifies("TXN-705")
final class ChangesOfAFencedWriterTest {

  private static final Pattern CHANGE = Pattern.compile("(insert|copy|moveSubtree|replace|set|remove).*");

  private Path workRoot;

  private ForceFaults faults;

  private Path database;

  /** Where the cursor stands when the commit fails: at the first node of a kind. */
  enum JsonPlace {
    ARRAY(NodeKind.ARRAY), NUMBER(NodeKind.NUMBER_VALUE), OBJECT(NodeKind.OBJECT), MEMBER(
        NodeKind.OBJECT_NAMED_NUMBER), STRING(NodeKind.STRING_VALUE), BOOLEAN(NodeKind.BOOLEAN_VALUE);

    private final NodeKind kind;

    JsonPlace(final NodeKind kind) {
      this.kind = kind;
    }
  }

  enum XmlPlace {
    ROOT(NodeKind.ELEMENT), TEXT(NodeKind.TEXT), COMMENT(NodeKind.COMMENT);

    private final NodeKind kind;

    XmlPlace(final NodeKind kind) {
      this.kind = kind;
    }
  }

  /** A changing call, by the name of its method. */
  private record Change(String method, Executable call) {
  }

  @BeforeEach
  void setUp() throws IOException {
    workRoot = Files.createTempDirectory("sirix-fenced-writer-").toRealPath();
    faults = ForceFaults.install(workRoot);
    database = workRoot.resolve("db");
  }

  @AfterEach
  void tearDown() throws IOException {
    Databases.removeDatabase(database);
    faults.close();
    FaultedStore.deleteRecursive(workRoot);
  }

  @ParameterizedTest
  @EnumSource(JsonPlace.class)
  void everyChangeOfJsonIsRefusedWithTheReport(final JsonPlace place) {
    FaultedStore.create(database, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      try (final JsonNodeTrx writer = (JsonNodeTrx) session.beginNodeTrx()) {
        writer.moveToFirstChild();
        writer.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader("[1,{\"a\":2,\"b\":3},[4],5,\"text\",true,null]"), JsonNodeTrx.Commit.NO);
        writer.commit();
      }
      try (final JsonNodeReadOnlyTrx source = (JsonNodeReadOnlyTrx) session.beginNodeReadOnlyTrx()) {
        assertTrue(source.moveToFirstChild());
        assertTrue(source.moveToFirstChild());
        assertTrue(source.moveToFirstChild());
        final JsonNodeTrx writer = (JsonNodeTrx) session.beginNodeTrx();
        final long other = failTheCommit(writer, place.kind, writer::insertNullValueAsFirstChild);
        assertReported(writer, changes(writer, source, other));
      }
    }
  }

  @ParameterizedTest
  @EnumSource(XmlPlace.class)
  void everyChangeOfXmlIsRefusedWithTheReport(final XmlPlace place) {
    FaultedStore.create(database, Flavor.XML, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.XML);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      try (final XmlNodeTrx writer = (XmlNodeTrx) session.beginNodeTrx()) {
        writer.moveToFirstChild();
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r a='1'>text<!--c--><b/><d/></r>"),
            XmlNodeTrx.Commit.No);
        writer.commit();
      }
      try (final XmlNodeReadOnlyTrx source = (XmlNodeReadOnlyTrx) session.beginNodeReadOnlyTrx()) {
        assertTrue(source.moveToFirstChild());
        assertTrue(source.moveToFirstChild());
        final XmlNodeTrx writer = (XmlNodeTrx) session.beginNodeTrx();
        final long other =
            failTheCommit(writer, place.kind, () -> writer.insertElementAsFirstChild(new QNm("pending")));
        assertReported(writer, changes(writer, source, other));
      }
    }
  }

  @Test
  void theTablesHoldEveryChangingCallOfTheInterfaces() {
    assertEquals(changingCallsOf(JsonNodeTrx.class), names(changes((JsonNodeTrx) null, null, 0)));
    assertEquals(changingCallsOf(XmlNodeTrx.class), names(changes((XmlNodeTrx) null, null, 0)));
  }

  private static Set<String> changingCallsOf(final Class<?> writer) {
    final Set<String> names = new TreeSet<>();
    for (final Method method : writer.getDeclaredMethods()) {
      if (!method.isSynthetic() && CHANGE.matcher(method.getName()).matches()) {
        names.add(method.getName());
      }
    }
    return names;
  }

  private static Set<String> names(final List<Change> changes) {
    final Set<String> names = new TreeSet<>();
    for (final Change change : changes) {
      names.add(change.method);
    }
    return names;
  }

  /**
   * Leaves a change behind, stands on the first node of a kind and commits with a failing barrier.
   *
   * @return the key of the last node of the document, which none of the places is
   */
  private <W extends NodeTrx & NodeReadOnlyTrx & NodeCursor> long failTheCommit(final W writer, final NodeKind kind,
      final Runnable change) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    change.run();
    writer.moveToDocumentRoot();
    long place = -1;
    long last = -1;
    for (final var axis = new DescendantAxis(writer); axis.hasNext();) {
      last = axis.nextLong();
      if (place == -1 && writer.getKind() == kind) {
        place = last;
      }
    }
    assertTrue(place != -1 && place != last, "the document has a node of kind " + kind);
    assertTrue(writer.moveTo(place));
    faults.arm(1, Loss.KEPT);
    assertThrows(CommitOutcomeUnknownException.class, writer::commit);
    assertTrue(faults.fired());
    return last;
  }

  private void assertReported(final NodeTrx writer, final List<Change> changes) {
    final long node = writer.getNodeKey();
    final long sequence = writer.getMutationSequence();
    final int modifications = faults.modifications();
    final List<Executable> refused = new ArrayList<>(changes.size());
    for (final Change change : changes) {
      refused.add(() -> {
        final CommitOutcomeUnknownException report =
            assertThrows(CommitOutcomeUnknownException.class, change.call, change.method);
        assertFalse(report.isRefusal(), "it is the writer's own commit");
        assertEquals(node, writer.getNodeKey(), change.method);
        assertEquals(sequence, writer.getMutationSequence(), change.method);
      });
    }
    assertAll(refused);
    assertEquals(modifications, faults.modifications(), "a refused change wrote");
    assertDoesNotThrow(writer::close);
  }

  private static JsonParser parser() {
    try {
      return new JsonFactory().createParser("[1]");
    } catch (final IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }

  private static List<Change> changes(final JsonNodeTrx w, final JsonNodeReadOnlyTrx source, final long other) {
    final JsonNodeTrx.Commit no = JsonNodeTrx.Commit.NO;
    return List.of(new Change("remove", () -> w.remove()),
        new Change("copySubtreeAsFirstChild", () -> w.copySubtreeAsFirstChild(source)),
        new Change("copySubtreeAsLeftSibling", () -> w.copySubtreeAsLeftSibling(source)),
        new Change("copySubtreeAsRightSibling", () -> w.copySubtreeAsRightSibling(source)),
        new Change("copyNodeWithKey", () -> w.copyNodeWithKey(source, InsertPosition.AS_RIGHT_SIBLING)),
        new Change("insertObjectAsFirstChild", () -> w.insertObjectAsFirstChild()),
        new Change("insertObjectAsLastChild", () -> w.insertObjectAsLastChild()),
        new Change("insertObjectAsLeftSibling", () -> w.insertObjectAsLeftSibling()),
        new Change("insertObjectAsRightSibling", () -> w.insertObjectAsRightSibling()),
        new Change("insertObjectRecordAsFirstChild",
            () -> w.insertObjectRecordAsFirstChild("n", new NumberValue(1))),
        new Change("insertObjectRecordAsLastChild", () -> w.insertObjectRecordAsLastChild("n", new NumberValue(1))),
        new Change("insertObjectRecordAsLeftSibling",
            () -> w.insertObjectRecordAsLeftSibling("n", new NumberValue(1))),
        new Change("insertObjectRecordAsRightSibling",
            () -> w.insertObjectRecordAsRightSibling("n", new NumberValue(1))),
        new Change("insertObjectRecordWithPrimitiveAsFirstChild",
            () -> w.insertObjectRecordWithPrimitiveAsFirstChild("n", new NumberValue(1))),
        new Change("insertObjectRecordWithPrimitiveAsRightSibling",
            () -> w.insertObjectRecordWithPrimitiveAsRightSibling("n", new NumberValue(1))),
        new Change("insertArrayAsFirstChild", () -> w.insertArrayAsFirstChild()),
        new Change("insertArrayAsLastChild", () -> w.insertArrayAsLastChild()),
        new Change("insertArrayAsLeftSibling", () -> w.insertArrayAsLeftSibling()),
        new Change("insertArrayAsRightSibling", () -> w.insertArrayAsRightSibling()),
        new Change("replaceObjectRecordValue", () -> w.replaceObjectRecordValue(new NumberValue(9))),
        new Change("setObjectKeyName", () -> w.setObjectKeyName("renamed")),
        new Change("setStringValue", () -> w.setStringValue("changed")),
        new Change("setBooleanValue", () -> w.setBooleanValue(false)),
        new Change("setNumberValue", () -> w.setNumberValue(9)),
        new Change("moveSubtreeToFirstChild", () -> w.moveSubtreeToFirstChild(other)),
        new Change("moveSubtreeToRightSibling", () -> w.moveSubtreeToRightSibling(other)),
        new Change("moveSubtreeToLeftSibling", () -> w.moveSubtreeToLeftSibling(other)),
        new Change("insertStringValueAsFirstChild", () -> w.insertStringValueAsFirstChild("v")),
        new Change("insertStringValueAsLastChild", () -> w.insertStringValueAsLastChild("v")),
        new Change("insertStringValueAsLeftSibling", () -> w.insertStringValueAsLeftSibling("v")),
        new Change("insertStringValueAsRightSibling", () -> w.insertStringValueAsRightSibling("v")),
        new Change("insertBooleanValueAsFirstChild", () -> w.insertBooleanValueAsFirstChild(true)),
        new Change("insertBooleanValueAsLastChild", () -> w.insertBooleanValueAsLastChild(true)),
        new Change("insertBooleanValueAsLeftSibling", () -> w.insertBooleanValueAsLeftSibling(true)),
        new Change("insertBooleanValueAsRightSibling", () -> w.insertBooleanValueAsRightSibling(true)),
        new Change("insertNumberValueAsFirstChild", () -> w.insertNumberValueAsFirstChild(9)),
        new Change("insertNumberValueAsLastChild", () -> w.insertNumberValueAsLastChild(9)),
        new Change("insertNumberValueAsLeftSibling", () -> w.insertNumberValueAsLeftSibling(9)),
        new Change("insertNumberValueAsRightSibling", () -> w.insertNumberValueAsRightSibling(9)),
        new Change("insertNullValueAsFirstChild", () -> w.insertNullValueAsFirstChild()),
        new Change("insertNullValueAsLastChild", () -> w.insertNullValueAsLastChild()),
        new Change("insertNullValueAsLeftSibling", () -> w.insertNullValueAsLeftSibling()),
        new Change("insertNullValueAsRightSibling", () -> w.insertNullValueAsRightSibling()),
        new Change("insertSubtreeAsFirstChild",
            () -> w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"), no)),
        new Change("insertSubtreeAsLastChild",
            () -> w.insertSubtreeAsLastChild(JsonShredder.createStringReader("[1]"), no)),
        new Change("insertSubtreeAsLeftSibling",
            () -> w.insertSubtreeAsLeftSibling(JsonShredder.createStringReader("[1]"), no)),
        new Change("insertSubtreeAsRightSibling",
            () -> w.insertSubtreeAsRightSibling(JsonShredder.createStringReader("[1]"), no)),
        new Change("insertSubtreeAsFirstChild", () -> w.insertSubtreeAsFirstChild(parser(), no)),
        new Change("insertSubtreeAsLastChild", () -> w.insertSubtreeAsLastChild(parser(), no)),
        new Change("insertSubtreeAsLeftSibling", () -> w.insertSubtreeAsLeftSibling(parser(), no)),
        new Change("insertSubtreeAsRightSibling", () -> w.insertSubtreeAsRightSibling(parser(), no)),
        new Change("insertSubtreeAsFirstChild", () -> w.insertSubtreeAsFirstChild(new Str("item"), no)),
        new Change("insertSubtreeAsLastChild", () -> w.insertSubtreeAsLastChild(new Str("item"), no)),
        new Change("insertSubtreeAsLeftSibling", () -> w.insertSubtreeAsLeftSibling(new Str("item"), no)),
        new Change("insertSubtreeAsRightSibling", () -> w.insertSubtreeAsRightSibling(new Str("item"), no)),
        new Change("insertLdjsonAsFirstChild", () -> w.insertLdjsonAsFirstChild(parser(), no)),
        new Change("insertLdjsonAsLastChild", () -> w.insertLdjsonAsLastChild(parser(), no)));
  }

  private static List<Change> changes(final XmlNodeTrx w, final XmlNodeReadOnlyTrx source, final long other) {
    final QNm name = new QNm("n");
    return List.of(new Change("remove", () -> w.remove()), new Change("setName", () -> w.setName(name)),
        new Change("setValue", () -> w.setValue("changed")),
        new Change("copySubtreeAsFirstChild", () -> w.copySubtreeAsFirstChild(source)),
        new Change("copySubtreeAsLeftSibling", () -> w.copySubtreeAsLeftSibling(source)),
        new Change("copySubtreeAsRightSibling", () -> w.copySubtreeAsRightSibling(source)),
        new Change("replaceNode", () -> w.replaceNode(source)),
        new Change("replaceNode", () -> w.replaceNode(XmlShredder.createStringReader("<x/>"))),
        new Change("moveSubtreeToFirstChild", () -> w.moveSubtreeToFirstChild(other)),
        new Change("moveSubtreeToRightSibling", () -> w.moveSubtreeToRightSibling(other)),
        new Change("moveSubtreeToLeftSibling", () -> w.moveSubtreeToLeftSibling(other)),
        new Change("insertCommentAsLeftSibling", () -> w.insertCommentAsLeftSibling("v")),
        new Change("insertCommentAsRightSibling", () -> w.insertCommentAsRightSibling("v")),
        new Change("insertCommentAsFirstChild", () -> w.insertCommentAsFirstChild("v")),
        new Change("insertPIAsLeftSibling", () -> w.insertPIAsLeftSibling("t", "v")),
        new Change("insertPIAsRightSibling", () -> w.insertPIAsRightSibling("t", "v")),
        new Change("insertPIAsFirstChild", () -> w.insertPIAsFirstChild("t", "v")),
        new Change("insertElementAsFirstChild", () -> w.insertElementAsFirstChild(name)),
        new Change("insertElementAsLeftSibling", () -> w.insertElementAsLeftSibling(name)),
        new Change("insertElementAsRightSibling", () -> w.insertElementAsRightSibling(name)),
        new Change("insertTextAsFirstChild", () -> w.insertTextAsFirstChild("v")),
        new Change("insertTextAsLeftSibling", () -> w.insertTextAsLeftSibling("v")),
        new Change("insertTextAsRightSibling", () -> w.insertTextAsRightSibling("v")),
        new Change("insertAttribute", () -> w.insertAttribute(name, "v")),
        new Change("insertNamespace", () -> w.insertNamespace(new QNm("u", "p", ""))),
        new Change("insertSubtreeAsFirstChild",
            () -> w.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<x/>"), XmlNodeTrx.Commit.No)),
        new Change("insertSubtreeAsLeftSibling",
            () -> w.insertSubtreeAsLeftSibling(XmlShredder.createStringReader("<x/>"), XmlNodeTrx.Commit.No)),
        new Change("insertSubtreeAsRightSibling",
            () -> w.insertSubtreeAsRightSibling(XmlShredder.createStringReader("<x/>"), XmlNodeTrx.Commit.No)));
  }
}
