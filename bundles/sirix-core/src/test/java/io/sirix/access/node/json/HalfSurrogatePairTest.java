/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.node.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonParser;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Item;
import io.brackit.query.jsonitem.array.DArray;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.access.trx.node.json.BulkJsonTreeAssembler;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonNodeTrx.CheckParentNode;
import io.sirix.api.json.JsonNodeTrx.Commit;
import io.sirix.api.json.JsonNodeTrx.SkipRootToken;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * JSON refuses half a surrogate pair on every route, names its position and changes nothing
 * (TXN-921).
 */
final class HalfSurrogatePairTest {

  private static final String DOCUMENT = "[\"text\",{\"name\":\"value\",\"list\":[1],\"other\":2}]";

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  @BeforeEach
  void open() {
    final Path path = directory.resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    session = resource("data", true, false);
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
  }

  private JsonResourceSession resource(final String name, final boolean pathSummary, final boolean history) {
    database.createResource(ResourceConfiguration.newBuilder(name)
                                                 .buildPathSummary(pathSummary)
                                                 .buildPathStatistics(pathSummary)
                                                 .storeNodeHistory(history)
                                                 .build());
    return database.beginResourceSession(name);
  }

  /**
   * A call that stores {@code text}; the cursor stands on the string, the object or the member "name"
   * before it.
   */
  private static Arguments call(final String name, final String cursor, final BiConsumer<JsonNodeTrx, String> call) {
    return Arguments.of(name, cursor, call);
  }

  static Stream<Arguments> calls() {
    return Stream.of(call("set a string", "string", JsonNodeTrx::setStringValue),
        call("set a member", "member", JsonNodeTrx::setStringValue),
        call("rename a member", "member", JsonNodeTrx::setObjectKeyName),
        call("rename a list", "list", JsonNodeTrx::setObjectKeyName),
        call("first in a list", "list", JsonNodeTrx::insertStringValueAsFirstChild),
        call("last in a list", "list", JsonNodeTrx::insertStringValueAsLastChild),
        call("left of a string", "string", JsonNodeTrx::insertStringValueAsLeftSibling),
        call("right of a string", "string", JsonNodeTrx::insertStringValueAsRightSibling),
        call("replace a string", "member", (writer, text) -> writer.replaceObjectRecordValue(new StringValue(text))),
        call("replace a number", "number", (writer, text) -> writer.replaceObjectRecordValue(new StringValue(text))),
        call("replace a list", "list", (writer, text) -> writer.replaceObjectRecordValue(new StringValue(text))),
        call("first member, value", "object",
            (writer, text) -> writer.insertObjectRecordAsFirstChild("new", new StringValue(text))),
        call("last member, value", "object",
            (writer, text) -> writer.insertObjectRecordAsLastChild("new", new StringValue(text))),
        call("left member, value", "member",
            (writer, text) -> writer.insertObjectRecordAsLeftSibling("new", new StringValue(text))),
        call("right member, value", "member",
            (writer, text) -> writer.insertObjectRecordAsRightSibling("new", new StringValue(text))),
        call("first member, name", "object",
            (writer, text) -> writer.insertObjectRecordAsFirstChild(text, new NumberValue(1))),
        call("last member, name", "object",
            (writer, text) -> writer.insertObjectRecordAsLastChild(text, new StringValue("v"))),
        call("left member, name", "member",
            (writer, text) -> writer.insertObjectRecordAsLeftSibling(text, new StringValue("v"))),
        call("right member, name", "member",
            (writer, text) -> writer.insertObjectRecordAsRightSibling(text, new NumberValue(1))),
        call("first object, name", "object",
            (writer, text) -> writer.insertObjectRecordAsFirstChild(text, ObjectValue.INSTANCE)),
        call("last list, name", "object",
            (writer, text) -> writer.insertObjectRecordAsLastChild(text, ArrayValue.INSTANCE)),
        call("left object, name", "member",
            (writer, text) -> writer.insertObjectRecordAsLeftSibling(text, ObjectValue.INSTANCE)),
        call("right list, name", "member",
            (writer, text) -> writer.insertObjectRecordAsRightSibling(text, ArrayValue.INSTANCE)),
        call("commit message", "object", JsonNodeTrx::commit));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("calls")
  @Verifies("TXN-921")
  void aRefusedCallChangesNothing(final String name, final String cursor, final BiConsumer<JsonNodeTrx, String> call) {
    for (final boolean pathSummary : new boolean[] {true, false}) {
      try (final JsonResourceSession resource = resource("calls-" + pathSummary, pathSummary, true);
          final JsonNodeTrx writer = resource.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DOCUMENT), Commit.NO);
        writer.commit();
        final long node = moveTo(writer, cursor);
        for (final Half half : HALVES) {
          final long nodes = writer.getMaxNodeKey();
          final long sequence = writer.getMutationSequence();
          final String message =
              assertThrows(SirixUsageException.class, () -> call.accept(writer, half.text)).getMessage();
          assertTrue(message.contains("U+" + half.unit + " at index " + half.index), message);
          assertEquals(node, writer.getNodeKey(), "the cursor");
          assertEquals(nodes, writer.getMaxNodeKey(), "records");
          assertEquals(sequence, writer.getMutationSequence(), "a refusal is not a mutation");
        }
        // The transaction is still usable, and what it stores is what the calls before the refusals gave.
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertStringValueAsFirstChild("\uD83D\uDE00?");
        writer.commit();
        assertEquals(DOCUMENT.replaceFirst("\\[", "[\"\uD83D\uDE00?\","), print(resource, 2));
        if (pathSummary) {
          assertEquals(pathNodes(resource, 1), pathNodes(resource, 2), "paths");
        }
      }
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("calls")
  @Verifies("TXN-921")
  void aRefusedTextDoesNotTriggerAutoCommit(final String name, final String cursor,
      final BiConsumer<JsonNodeTrx, String> call) {
    for (final boolean pathSummary : new boolean[] {true, false}) {
      try (final JsonResourceSession resource = resource("auto-" + pathSummary, pathSummary, false)) {
        try (final JsonNodeTrx writer = resource.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DOCUMENT), Commit.NO);
          writer.commit();
        }
        try (final JsonNodeTrx writer = resource.beginNodeTrx(1)) {
          final int committedRevision = resource.getMostRecentRevisionNumber();
          moveTo(writer, "string");
          writer.setStringValue("pending");
          final long node = moveTo(writer, cursor);
          final long sequence = writer.getMutationSequence();

          assertThrows(SirixUsageException.class, () -> call.accept(writer, "\uD800"));

          assertEquals(committedRevision, resource.getMostRecentRevisionNumber(),
              "a refusal must not publish the pending mutation");
          assertEquals(sequence, writer.getMutationSequence(), "a refusal is not a mutation");
          assertEquals(node, writer.getNodeKey(), "the cursor");
          writer.rollback();
          assertEquals(DOCUMENT, print(resource, resource.getMostRecentRevisionNumber()));
        }
      }
    }
  }

  /**
   * The other side of the refusals: a call that is accepted is a mutation, so the boundary before it
   * is a commit.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("calls")
  @Verifies("TXN-309")
  void anAcceptedTextPublishesThePendingMutation(final String name, final String cursor,
      final BiConsumer<JsonNodeTrx, String> call) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DOCUMENT), Commit.NO);
      writer.commit();
    }
    try (final JsonNodeTrx writer = session.beginNodeTrx(1)) {
      final int committedRevision = session.getMostRecentRevisionNumber();
      moveTo(writer, "string");
      writer.setStringValue("pending");
      moveTo(writer, cursor);

      call.accept(writer, "accepted");

      assertEquals(committedRevision + 1, session.getMostRecentRevisionNumber());
      assertEquals(DOCUMENT.replace("text", "pending"), print(session, committedRevision + 1),
          "the pending mutation without the one that follows it");
      writer.rollback();
    }
  }

  static Stream<Arguments> valuesOfTheSameKind() {
    return Stream.of(Arguments.of("\"old\"", new StringValue("new")), Arguments.of("1", new NumberValue(2)),
        Arguments.of("true", new BooleanValue(false)), Arguments.of("null", new NullValue()));
  }

  /**
   * A replacement by a value of the same kind is a mutation as well, whether the value differs or
   * not.
   */
  @ParameterizedTest(name = "{0}")
  @MethodSource("valuesOfTheSameKind")
  @Verifies("TXN-309")
  void aReplacementOfTheSameKindPublishesThePendingMutation(final String old, final ObjectRecordValue<?> value) {
    final String document = "{\"name\":" + old + ",\"last\":1}";
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), Commit.NO);
      writer.commit();
    }
    try (final JsonNodeTrx writer = session.beginNodeTrx(1)) {
      final int committedRevision = session.getMostRecentRevisionNumber();
      writer.moveToFirstChild();
      writer.moveToLastChild();
      writer.setNumberValue(2);
      writer.moveToLeftSibling();
      final long node = writer.getNodeKey();

      writer.replaceObjectRecordValue(value);

      assertEquals(committedRevision + 1, session.getMostRecentRevisionNumber());
      assertEquals(document.replace("\"last\":1", "\"last\":2"), print(session, committedRevision + 1));
      assertEquals(node, writer.getNodeKey(), "the member stays the same node");
      writer.rollback();
    }
  }

  /** The number of path nodes ever made; a refused call that left one behind would show here. */
  private static long pathNodes(final JsonResourceSession resource, final int revision) {
    try (final PathSummaryReader summary = resource.openPathSummary(revision)) {
      return summary.getMaxNodeKey();
    }
  }

  private record Half(String text, String unit, int index) {
  }

  private static final List<Half> HALVES = List.of(new Half("\uD800", "D800", 0), new Half("\uDFFF", "DFFF", 0),
      new Half("??\uDBFF", "DBFF", 2), new Half("a\uDC00?", "DC00", 1), new Half("\uD83D\uDE00\uDE00", "DE00", 2),
      new Half("\uD83D\uD83D\uDE00", "D83D", 0), new Half("\u65E5?\u00E9\uD800x", "D800", 3),
      new Half("x".repeat(100) + '\uD800' + "?".repeat(50), "D800", 100),
      new Half("\u00E9".repeat(5_000) + '\uDC01', "DC01", 5_000));

  private static long moveTo(final JsonNodeTrx writer, final String cursor) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
    if (!"string".equals(cursor)) {
      writer.moveToRightSibling();
    }
    switch (cursor) {
      case "member" -> writer.moveToFirstChild();
      case "list" -> {
        writer.moveToFirstChild();
        writer.moveToRightSibling();
      }
      case "number" -> writer.moveToLastChild();
      default -> {
        // The cursor stands on the node already.
      }
    }
    return writer.getNodeKey();
  }

  private static String print(final JsonResourceSession resource, final int revision) {
    final StringWriter text = new StringWriter();
    JsonSerializer.newBuilder(resource, text, revision).build().call();
    return JsonParser.parseString(text.toString()).toString();
  }

  // ---- loads ----

  static Stream<Arguments> loads() {
    return Stream.of(
        load("Gson",
            (writer, json) -> writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), Commit.NO)),
        load("Jackson",
            (writer, json) -> writer.insertSubtreeAsFirstChild(JacksonJsonShredder.createStringParser(json), Commit.NO,
                CheckParentNode.YES, SkipRootToken.NO)),
        load("bulk", (writer, json) -> BulkJsonTreeAssembler.assemble(writer, new StringReader(json))),
        load("parallel", (writer, json) -> ParallelBulkJsonImporter.assemble(writer, new StringReader(json), 8)),
        load("parallel bytes", (writer, json) -> ParallelBulkJsonImporter.assembleBytes(writer,
            new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)), 8, 2)));
  }

  private static Arguments load(final String name, final BiConsumer<JsonNodeTrx, String> load) {
    return Arguments.of(name, load);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("loads")
  @Verifies("TXN-921")
  void aRefusedLoadStoresNothing(final String name, final BiConsumer<JsonNodeTrx, String> load) {
    int number = 0;
    for (final String json : List.of("[1,\"ab\\uD800c\"]", "[1,{\"ab\\uD800c\":2}]", "[1,{\"a\":\"ab\\uD800\"},3,4,5]",
        "{\"a\":[{\"ab\\uD800\":[]}]}")) {
      try (final JsonResourceSession resource = resource("load-" + number++, true, false);
          final JsonNodeTrx writer = resource.beginNodeTrx()) {
        final RuntimeException refusal = assertThrows(RuntimeException.class, () -> load.accept(writer, json));
        final String message = messages(refusal);
        // Jackson reads names itself and refuses such an escape as JSON that is not well formed.
        assertTrue(message.contains("U+D800 at index 2") || message.contains("Broken surrogate pair in field name"),
            message);

        writer.rollback();
        writer.moveToDocumentRoot();
        load.accept(writer, "[\"\uD83D\uDE00\"]");
        writer.commit();
        assertEquals("[\"\uD83D\uDE00\"]", print(resource, resource.getMostRecentRevisionNumber()));
      }
    }
  }

  private static String messages(final Throwable refusal) {
    final StringBuilder messages = new StringBuilder();
    for (Throwable cause = refusal; cause != null; cause = cause.getCause()) {
      messages.append(cause.getMessage()).append('\n');
    }
    return messages.toString();
  }

  /** After the refusal nothing of the load can be committed by mistake. */
  @Test
  @Verifies("TXN-921")
  void aRefusedLoadCannotBeCommitted() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      final var half = JsonShredder.createStringReader("[1,\"\\uD800\"]");
      assertThrows(SirixUsageException.class, () -> writer.insertSubtreeAsFirstChild(half, Commit.NO));
      assertThrows(SirixUsageException.class, writer::commit);
      writer.rollback();
    }
  }

  /** The items a query hands over: jn:store and updates come in here. */
  @Test
  @Verifies("TXN-921")
  void anItemWithHalfAPairIsRefused() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      final Item item = new DArray(List.of(new Str("fine"), new Str("ab\uD800")));
      final String message = messages(assertThrows(RuntimeException.class,
          () -> writer.insertSubtreeAsFirstChild(item, Commit.NO, CheckParentNode.YES, SkipRootToken.NO)));
      assertTrue(message.contains("U+D800 at index 2"), message);
      writer.rollback();
    }
  }

  /** A pair that the buffers of a load cut in two is a pair. */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 3})
  @Verifies("TXN-921")
  void aPairAcrossTheBufferOfALoadStaysWhole(final int shift) {
    final String text = "x".repeat(8_188 + shift) + "\uD83D\uDE00".repeat(9_000);
    assertTimeoutPreemptively(Duration.ofSeconds(60), () -> {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        ParallelBulkJsonImporter.assemble(writer, new StringReader("[\"" + text + "\"]"));
        writer.commit();
      }
    });
    assertEquals("[\"" + text + "\"]", print(session, 1));
  }

  @Test
  @Verifies("TXN-921")
  void halfAPairInTheCharsOfALoadIsRefused() {
    for (final String json : List.of("[\"abc\uD800\"]", "[\"abc\uDC00\"]")) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        final StringReader half = new StringReader(json);
        final String message =
            messages(assertThrows(RuntimeException.class, () -> ParallelBulkJsonImporter.assemble(writer, half)));
        assertTrue(message.contains("at index 5"), message);
        writer.rollback();
      }
    }
  }

  /** Bytes that are not UTF-8 stand for no text, so none is stored in their place. */
  @Test
  @Verifies("TXN-921")
  void bytesThatAreNotUtf8AreRefused() throws IOException {
    final byte[] json = "[\"ab?c\"]".getBytes(StandardCharsets.UTF_8);
    json[4] = (byte) 0xFF;
    final Path file = Files.write(directory.resolve("damaged.json"), json);
    final List<Consumer<JsonNodeTrx>> loads =
        List.of(writer -> writer.insertSubtreeAsFirstChild(JsonShredder.createFileReader(file), Commit.NO),
            writer -> writer.insertSubtreeAsFirstChild(JacksonJsonShredder.createFileParser(file), Commit.NO,
                CheckParentNode.YES, SkipRootToken.NO),
            writer -> ParallelBulkJsonImporter.assembleBytes(writer, new ByteArrayInputStream(json), 8, 2));
    for (final Consumer<JsonNodeTrx> load : loads) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        final RuntimeException refusal = assertThrows(RuntimeException.class, () -> load.accept(writer));
        assertTrue(rootCause(refusal) instanceof IOException, () -> messages(refusal));
        writer.rollback();
      }
    }
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      final Consumer<JsonNodeTrx> load = loads.getFirst();
      final Throwable refusal = assertThrows(UncheckedIOException.class, () -> load.accept(writer));
      assertTrue(rootCause(refusal) instanceof CharacterCodingException);
      writer.rollback();
    }
  }

  private static Throwable rootCause(final Throwable failure) {
    return failure.getCause() == null
        ? failure
        : rootCause(failure.getCause());
  }

  // ---- names outside the document ----

  @Test
  @Verifies("TXN-921")
  void theNameOfAnAuthorRefusesHalfAPair() {
    final UUID id = UUID.randomUUID();
    assertThrows(SirixUsageException.class, () -> new User("a\uD800", id));
    assertEquals("a\uD83D\uDE00?", new User("a\uD83D\uDE00?", id).getName());
  }

  /** Reading for a name that cannot be stored finds nothing. */
  @Test
  @Verifies("TXN-921")
  void aSearchForHalfAPairFindsNoQuestionMark() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      session.getWtxIndexController(writer.getRevisionNumber())
             .createIndexes(Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON)), writer);
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a?\":1}"), Commit.NO);
      writer.commit();
    }
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      final var controller = session.getRtxIndexController(reader.getRevisionNumber());
      final IndexDef definition =
          controller.getIndexes().getIndexDefs().stream().filter(IndexDef::isNameIndex).findFirst().orElseThrow();
      assertTrue(controller
                           .openNameIndex(reader.getStorageEngineReader(), definition,
                               controller.createNameFilter(Set.of("a?")))
                           .hasNext());
      assertTrue(!controller
                            .openNameIndex(reader.getStorageEngineReader(), definition,
                                controller.createNameFilter(Set.of("a\uD800")))
                            .hasNext());
    }
  }
}
