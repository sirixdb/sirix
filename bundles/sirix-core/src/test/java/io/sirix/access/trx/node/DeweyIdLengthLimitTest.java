/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.BooleanValue;
import io.sirix.access.trx.node.json.objectvalue.NullValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.node.DeweyIDEncoder;
import io.sirix.node.SirixDeweyID;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * The length limit of JAPI-305: a DeweyID within the limit commits and reads back on every kind of
 * node, and an edit that needs a longer one fails in that call and costs no committed revision.
 */
@Verifies("JAPI-305")
@Isolated("one test changes the sibling distance of the process")
final class DeweyIdLengthLimitTest {

  private static final String RESOURCE = "resource";
  private static final int XML_LIMIT = 1021;
  private static final int JSON_LIMIT = 893;
  private static final QNm NAME = new QNm("e");

  @TempDir
  Path temporary;

  @AfterEach
  void restoreTheSiblingDistance() {
    SirixDeweyID.resetDistanceToSibling();
  }

  @Test
  void anInsertCountsItsNewDeweyIdOnlyOnce() {
    withJson((session, writer) -> {
      try {
        final int deep = 220;
        for (int level = 0; level <= deep; level++) {
          if (level != 0 && level != deep) {
            writer.insertArrayAsFirstChild();
            continue;
          }
          assertEquals(1, encoderCalls("::encodedLength", writer::insertArrayAsFirstChild), "level " + level);
        }
      } finally {
        writer.rollback();
      }
    });
  }

  @Test
  void theLargestGuaranteedCountLeavesEncodingToTheNodeFactory() {
    for (final int limit : new int[] {XML_LIMIT, JSON_LIMIT}) {
      final int count = DeweyIDEncoder.guaranteedDivisionCount(limit);
      final int[] maximum = new int[count + 1];
      Arrays.fill(maximum, Integer.MAX_VALUE);
      maximum[0] = 1;
      final int[] beyond = Arrays.copyOf(maximum, maximum.length + 1);
      beyond[beyond.length - 1] = Integer.MAX_VALUE;
      assertTrue(DeweyIDEncoder.encode(maximum).length <= limit);
      assertTrue(DeweyIDEncoder.encode(beyond).length > limit);

      final var manager = new AbstractDeweyIDManager<XmlNodeTrx>(mock(XmlNodeTrx.class), limit) {};
      final SirixDeweyID id = new SirixDeweyID(maximum);
      assertEquals(0, encoderCalls("", () -> assertSame(id, manager.requireInsertStorable(id))));
      assertTrue(encoderCalls("", id::toBytes) > 0, "the trace sees an encoding");
      assertTrue(id.toBytes().length <= limit);
    }
  }

  /**
   * The calls of the encoder that {@code action} makes on this thread. A trace of the JVM and not a
   * static mock: a mocked class stays rewritten for the rest of the process, and every later DeweyID
   * then allocates, which fails the allocation tests that share the process.
   *
   * @param method {@code ::} and the name of the one method to count, or nothing for all of them
   */
  private int encoderCalls(final String method, final Runnable action) {
    final Path file = temporary.resolve("encoder.jfr");
    int calls = 0;
    try (final var recording = new Recording()) {
      recording.enable("jdk.MethodTrace")
               .with("filter", DeweyIDEncoder.class.getName() + method)
               .withoutStackTrace()
               .withoutThreshold();
      recording.start();
      action.run();
      recording.stop();
      recording.dump(file);
      for (final var event : RecordingFile.readAllEvents(file)) {
        if (event.getEventType().getName().equals("jdk.MethodTrace")
            && event.getThread().getJavaThreadId() == Thread.currentThread().threadId()) {
          calls++;
        }
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    return calls;
  }

  @Test
  @DisplayName("XML: every kind of node commits and reads back with the longest DeweyID")
  void everyXmlNodeCommitsWithTheLongestDeweyId() {
    withXml((session, wtx) -> {
      final Map<Long, SirixDeweyID> written = new LinkedHashMap<>();
      descendXml(wtx, XML_LIMIT - 1);
      final long parent = wtx.getNodeKey();
      for (final Consumer<XmlNodeTrx> insert : xmlChildren()) {
        wtx.moveTo(parent);
        insert.accept(wtx);
        wtx.moveTo(parent);
        wtx.moveToFirstChild();
        assertEquals(XML_LIMIT, idLength(wtx.getDeweyID()));
        written.put(wtx.getNodeKey(), wtx.getDeweyID());
      }
      wtx.commit();
      try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
        for (final Map.Entry<Long, SirixDeweyID> node : written.entrySet()) {
          assertTrue(rtx.moveTo(node.getKey()));
          assertEquals(node.getValue(), rtx.getDeweyID());
        }
      }
    });
  }

  @Test
  @DisplayName("XML: every kind of insert below the longest DeweyID is refused in that call")
  void everyXmlInsertBelowTheLongestDeweyIdIsRefused() {
    final List<Consumer<XmlNodeTrx>> inserts = new ArrayList<>(xmlChildren());
    inserts.add(wtx -> wtx.insertAttribute(new QNm("a"), "1"));
    inserts.add(wtx -> wtx.insertNamespace(new QNm("urn:p", "p", "")));
    inserts.add(wtx -> wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<x/>")));
    withXml((session, wtx) -> {
      descendXml(wtx, XML_LIMIT);
      final long deepest = wtx.getNodeKey();
      wtx.commit();
      for (final Consumer<XmlNodeTrx> insert : inserts) {
        wtx.moveTo(deepest);
        assertRefusedAndRolledBack(wtx, () -> insert.accept(wtx));
        assertTrue(wtx.moveTo(deepest));
        assertEquals(0, wtx.getChildCount() + wtx.getAttributeCount() + wtx.getNamespaceCount());
      }
      wtx.insertElementAsRightSibling(NAME);
      wtx.commit();
    });
  }

  @Test
  @DisplayName("XML: a move whose subtree would not fit is refused and the subtree stays")
  void anXmlMoveThatWouldNotFitIsRefused() {
    withXml((session, wtx) -> {
      descendXml(wtx, XML_LIMIT - 1);
      final long deepest = wtx.getNodeKey();
      wtx.moveToDocumentRoot();
      wtx.moveToFirstChild();
      wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<m><n/></m>"), XmlNodeTrx.Commit.No);
      wtx.moveToDocumentRoot();
      wtx.moveToFirstChild();
      wtx.moveToFirstChild();
      final long moved = wtx.getNodeKey();
      final long root = wtx.getParentKey();
      wtx.commit();

      wtx.moveTo(deepest);
      assertRefusedAndRolledBack(wtx, () -> wtx.moveSubtreeToFirstChild(moved));
      assertTrue(wtx.moveTo(moved));
      assertEquals(root, wtx.getParentKey());

      wtx.moveToFirstChild();
      final long leaf = wtx.getNodeKey();
      wtx.moveTo(deepest);
      wtx.moveSubtreeToFirstChild(leaf);
      wtx.commit();
      assertTrue(wtx.moveTo(leaf));
      assertEquals(deepest, wtx.getParentKey());
      assertEquals(XML_LIMIT, idLength(wtx.getDeweyID()));
    });
  }

  @Test
  @DisplayName("XML: moves to one place commit until the DeweyID is too long, then the move is refused")
  void xmlMovesToOnePlaceCommitUntilOneIsRefused() {
    withXml((session, wtx) -> {
      descendXml(wtx, XML_LIMIT - 20);
      final long parent = wtx.getNodeKey();
      final long first = wtx.insertElementAsFirstChild(NAME).getNodeKey();
      final long second = wtx.insertElementAsRightSibling(NAME).getNodeKey();
      wtx.commit();
      final int refused = untilRefused(step -> {
        wtx.moveTo(parent);
        wtx.moveSubtreeToFirstChild(step % 2 == 0
            ? second
            : first);
      }, () -> idLength(wtx.getDeweyID()) <= XML_LIMIT);
      assertRollbackIsAllThatIsLeft(wtx);
      for (int step = 0; step < refused; step++) {
        wtx.moveTo(parent);
        wtx.moveSubtreeToFirstChild(step % 2 == 0
            ? second
            : first);
      }
      wtx.commit();
      assertTrue(wtx.moveTo(parent) && wtx.moveToFirstChild());
      assertEquals(refused % 2 == 0
          ? first
          : second, wtx.getNodeKey());
    });
  }

  @Test
  @DisplayName("JSON: every kind of value and field commits and reads back with the longest DeweyID")
  void everyJsonNodeCommitsWithTheLongestDeweyId() {
    final String large = "x".repeat(5_000);
    final List<Consumer<JsonNodeTrx>> fields = new ArrayList<>();
    for (final ObjectRecordValue<?> value : List.of(new ObjectValue(), new ArrayValue(), new NullValue(),
        new BooleanValue(true), new NumberValue(1), new NumberValue(BigInteger.TWO.pow(20_000)), new StringValue("s"),
        new StringValue(large))) {
      fields.add(wtx -> wtx.insertObjectRecordAsFirstChild("f", value));
    }
    withJson((session, wtx) -> {
      wtx.insertObjectAsFirstChild();
      descendJson(wtx, JSON_LIMIT - 1, true);
      assertEachCommitsAsOnlyChild(session, wtx, fields);
    });
    withJson((session, wtx) -> {
      wtx.insertArrayAsFirstChild();
      descendJson(wtx, JSON_LIMIT - 1, false);
      assertEachCommitsAsOnlyChild(session, wtx, jsonItems(large));
    });
  }

  private static void assertEachCommitsAsOnlyChild(final JsonResourceSession session, final JsonNodeTrx wtx,
      final List<Consumer<JsonNodeTrx>> inserts) {
    final long parent = wtx.getNodeKey();
    for (final Consumer<JsonNodeTrx> insert : inserts) {
      wtx.moveTo(parent);
      insert.accept(wtx);
      assertTrue(wtx.moveTo(parent) && wtx.moveToFirstChild());
      final SirixDeweyID id = wtx.getDeweyID();
      assertEquals(JSON_LIMIT, idLength(id));
      final String value = wtx.getValue();
      wtx.commit();
      try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
        assertTrue(rtx.moveTo(parent) && rtx.moveToFirstChild());
        assertEquals(id, rtx.getDeweyID());
        assertEquals(value, rtx.getValue());
      }
      wtx.remove();
      wtx.commit();
    }
  }

  @Test
  @DisplayName("JSON: every kind of insert below the longest DeweyID is refused in that call")
  void everyJsonInsertBelowTheLongestDeweyIdIsRefused() {
    withJson((session, wtx) -> {
      wtx.insertArrayAsFirstChild();
      descendJson(wtx, JSON_LIMIT, false);
      final long deepest = wtx.getNodeKey();
      wtx.commit();
      for (final Consumer<JsonNodeTrx> insert : jsonItems("x")) {
        wtx.moveTo(deepest);
        assertRefusedAndRolledBack(wtx, () -> insert.accept(wtx));
        assertTrue(wtx.moveTo(deepest));
        assertEquals(0, wtx.getChildCount());
      }
      wtx.insertArrayAsRightSibling();
      wtx.commit();
    });
    withJson((session, wtx) -> {
      wtx.insertObjectAsFirstChild();
      descendJson(wtx, JSON_LIMIT, true);
      final long deepest = wtx.getNodeKey();
      wtx.commit();
      for (final ObjectRecordValue<?> value : List.of(new ObjectValue(), new ArrayValue(), new NumberValue(1))) {
        wtx.moveTo(deepest);
        assertRefusedAndRolledBack(wtx, () -> wtx.insertObjectRecordAsFirstChild("f", value));
      }
    });
  }

  @Test
  @DisplayName("JSON: a move whose subtree would not fit is refused and the subtree stays")
  void aJsonMoveThatWouldNotFitIsRefused() {
    withJson((session, wtx) -> {
      final long root = wtx.insertArrayAsFirstChild().getNodeKey();
      descendJson(wtx, JSON_LIMIT - 1, false);
      final long deepest = wtx.getNodeKey();
      wtx.moveTo(root);
      final long moved = wtx.insertArrayAsLastChild().getNodeKey();
      final long leaf = wtx.insertArrayAsFirstChild().getNodeKey();
      wtx.commit();

      wtx.moveTo(deepest);
      assertRefusedAndRolledBack(wtx, () -> wtx.moveSubtreeToFirstChild(moved));
      assertTrue(wtx.moveTo(moved));
      assertEquals(root, wtx.getParentKey());

      wtx.moveTo(deepest);
      wtx.moveSubtreeToFirstChild(leaf);
      wtx.commit();
      assertTrue(wtx.moveTo(leaf));
      assertEquals(deepest, wtx.getParentKey());
      assertEquals(JSON_LIMIT, idLength(wtx.getDeweyID()));
    });
  }

  @Test
  @DisplayName("an append behind the last a division can count is refused in that call")
  void anAppendBehindTheRangeOfADivisionIsRefused() {
    withXml((session, wtx) -> {
      wtx.insertElementAsFirstChild(NAME);
      SirixDeweyID.setDistanceToSibling(1 << 30);
      wtx.insertElementAsFirstChild(NAME);
      wtx.commit();
      assertRefusedAndRolledBack(wtx, () -> wtx.insertElementAsRightSibling(NAME));
    });
    SirixDeweyID.resetDistanceToSibling();
    withJson((session, wtx) -> {
      wtx.insertArrayAsFirstChild();
      SirixDeweyID.setDistanceToSibling(1 << 30);
      wtx.insertArrayAsFirstChild();
      wtx.commit();
      assertRefusedAndRolledBack(wtx, wtx::insertArrayAsRightSibling);
    });
  }

  private static List<Consumer<XmlNodeTrx>> xmlChildren() {
    return List.of(wtx -> wtx.insertElementAsFirstChild(NAME), wtx -> wtx.insertCommentAsFirstChild("c".repeat(3_000)),
        wtx -> wtx.insertPIAsFirstChild("target", "content"), wtx -> wtx.insertTextAsFirstChild("t".repeat(3_000)));
  }

  private static List<Consumer<JsonNodeTrx>> jsonItems(final String string) {
    return List.of(JsonNodeTrx::insertObjectAsLastChild, JsonNodeTrx::insertArrayAsLastChild,
        JsonNodeTrx::insertNullValueAsLastChild, wtx -> wtx.insertBooleanValueAsLastChild(true),
        wtx -> wtx.insertNumberValueAsLastChild(1), wtx -> wtx.insertStringValueAsLastChild(string));
  }

  /** The cursor ends on an element whose DeweyID has the given length. */
  private static void descendXml(final XmlNodeTrx wtx, final int length) {
    do {
      wtx.insertElementAsFirstChild(NAME);
    } while (idLength(wtx.getDeweyID()) < length);
    assertEquals(length, idLength(wtx.getDeweyID()));
  }

  /** The cursor is on a container and ends on one below it whose DeweyID has the given length. */
  private static void descendJson(final JsonNodeTrx wtx, final int length, final boolean fields) {
    while (idLength(wtx.getDeweyID()) < length) {
      final long parent = wtx.getNodeKey();
      if (fields) {
        wtx.insertObjectRecordAsFirstChild("o", new ObjectValue());
      } else {
        wtx.insertArrayAsFirstChild();
      }
      assertTrue(wtx.moveTo(parent) && wtx.moveToFirstChild());
    }
    assertEquals(length, idLength(wtx.getDeweyID()));
  }

  private static int untilRefused(final Consumer<Integer> edit, final BooleanSupplier invariant) {
    for (int step = 0; step < 1_000; step++) {
      final int current = step;
      try {
        edit.accept(current);
      } catch (final SirixUsageException refused) {
        assertTrue(step > 0);
        return step;
      }
      assertTrue(invariant.getAsBoolean());
    }
    throw new AssertionError("no edit was refused");
  }

  private static void assertRefusedAndRolledBack(final NodeTrx wtx, final Runnable edit) {
    assertThrows(SirixUsageException.class, edit::run);
    assertRollbackIsAllThatIsLeft(wtx);
  }

  private static void assertRollbackIsAllThatIsLeft(final NodeTrx wtx) {
    assertThrows(SirixUsageException.class, wtx::commit);
    wtx.rollback();
  }

  private static int idLength(final SirixDeweyID id) {
    return id.toBytes().length;
  }

  private interface Work<S, W> {
    void run(S session, W wtx);
  }

  private void withXml(final Work<XmlResourceSession, XmlNodeTrx> work) {
    final Path directory = temporary.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(true).build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx wtx = session.beginNodeTrx()) {
        work.run(session, wtx);
      }
    }
    Databases.removeDatabase(directory);
  }

  private void withJson(final Work<JsonResourceSession, JsonNodeTrx> work) {
    final Path directory = temporary.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).useDeweyIDs(true).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx wtx = session.beginNodeTrx()) {
        work.run(session, wtx);
      }
    }
    Databases.removeDatabase(directory);
  }
}
