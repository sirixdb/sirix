/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.json.Array;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.node.xml.XmlSubtreeDescription;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.algorithm.fmse.json.JsonFMSE;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.service.InsertPosition;
import io.sirix.service.ShredderCommit;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.service.json.shredder.JsonItemShredder;
import io.sirix.service.json.shredder.JsonResourceCopy;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.AbstractShredder;
import io.sirix.service.xml.shredder.XMLUpdateShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TXN-315: a load through the writer of its caller that fails after it changed the document leaves
 * nothing that can be committed, and one that fails before it changed the document leaves the
 * writer usable, with what its caller did before. Every loader and both subtree copies are checked,
 * each on a document that has no text behind the place of insertion.
 */
@Verifies("TXN-315")
final class FailedLoadTest {

  private static final String DOCUMENT = "<!--c--><r><a/></r>";

  private static final String JSON = "[0]";

  @TempDir
  Path directory;

  private Database<XmlResourceSession> xml;

  private Database<JsonResourceSession> json;

  @BeforeEach
  void setUp() {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve("xml")));
    xml = Databases.openXmlDatabase(directory.resolve("xml"));
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("json")));
    json = Databases.openJsonDatabase(directory.resolve("json"));
  }

  @AfterEach
  void tearDown() {
    xml.close();
    json.close();
  }

  // ---------------------------------------------------------------------------------------------
  // XML
  // ---------------------------------------------------------------------------------------------

  static Stream<Arguments> brokenXml() {
    return Stream.of(InsertPosition.AS_FIRST_CHILD, InsertPosition.AS_LEFT_SIBLING, InsertPosition.AS_RIGHT_SIBLING)
                 .flatMap(position -> Stream.of("<s><t/>", "<!--l--><s><t/>", "<?p x?><s>", "<s>text")
                                            .map(content -> Arguments.of(position, content)));
  }

  /** Clause 1: content that breaks off, below the root element at every position. */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("brokenXml")
  void anXmlShredderThatBreaksOffCommitsNothing(final InsertPosition position, final String content) {
    nothingIsLeft(writer -> {
      moveToRootElement(writer);
      if (position != InsertPosition.AS_FIRST_CHILD) {
        assertTrue(writer.moveToFirstChild());
      }
    }, SirixIOException.class, writer -> shred(writer, content, position));
  }

  /** Clause 1: the comment is in place when the second root element is refused. */
  @ParameterizedTest
  @EnumSource(value = InsertPosition.class, names = {"AS_FIRST_CHILD", "AS_LEFT_SIBLING", "AS_RIGHT_SIBLING"})
  void aRefusedElementTakesTheNodesBeforeItWithIt(final InsertPosition position) {
    nothingIsLeft(writer -> {
      if (position == InsertPosition.AS_FIRST_CHILD) {
        writer.moveToDocumentRoot();
      } else {
        moveToRootElement(writer);
      }
    }, IllegalStateException.class, writer -> shred(writer, "<!--l--><s/>", position));
  }

  /** Clause 2: nothing was inserted, so the caller keeps its change and goes on. */
  @ParameterizedTest
  @ValueSource(strings = {"<s/>", "", "no document"})
  void anXmlShredderThatChangesNothingCostsNothing(final String content) {
    try (final XmlResourceSession session = xmlResource("target", DOCUMENT);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      moveToRootElement(writer);
      writer.insertCommentAsRightSibling("mine");
      moveToRootElement(writer);
      assertThrows(RuntimeException.class, () -> shred(writer, content, InsertPosition.AS_RIGHT_SIBLING));
      writer.commit();
      assertEquals(describe(xmlResource("expected", DOCUMENT + "<!--mine-->")), describe(session));
    }
  }

  /**
   * Clause 2 beside the document node, where no node fits: also not one that stands before an
   * element.
   */
  @ParameterizedTest
  @CsvSource({"AS_LEFT_SIBLING,<?p x?><s/>", "AS_RIGHT_SIBLING,<?p x?><s/>", "AS_LEFT_SIBLING,<!--l--><s/>",
      "AS_RIGHT_SIBLING,<!--l--><s/>"})
  void noNodeOfAnImportStandsBesideTheDocumentNode(final InsertPosition position, final String content) {
    try (final XmlResourceSession session = xmlResource("target", DOCUMENT);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.insertCommentAsFirstChild("mine");
      writer.moveToDocumentRoot();
      assertThrows(RuntimeException.class, () -> shred(writer, content, position));
      writer.commit();
      assertEquals(describe(xmlResource("expected", "<!--mine-->" + DOCUMENT)), describe(session));
    }
  }

  /** The calls of a content handler, each with a value that the writer refuses. */
  private enum Call {
    COMMENT(handler -> handler.processComment("a--b")), INSTRUCTION(handler -> handler.processPI("x", "no name")), TEXT(
        handler -> handler.processText("\u0001")), ELEMENT(
            handler -> handler.processStartTag(new QNm("no name"))), EMPTY_ELEMENT(
                handler -> handler.processEmptyElement(new QNm("no name")));

    private final Consumer<AbstractShredder> refused;

    Call(final Consumer<AbstractShredder> refused) {
      this.refused = refused;
    }
  }

  /** Clause 1 for a handler that is driven by its caller, with no import around it. */
  @ParameterizedTest
  @EnumSource(Call.class)
  void aContentHandlerWhoseNodeIsRefusedCommitsNoPart(final Call call) {
    nothingIsLeft(FailedLoadTest::moveToRootElement, RuntimeException.class, writer -> {
      final AbstractShredder handler = handler(writer);
      handler.processComment("part");
      call.refused.accept(handler);
    });
    nothingIsLeft(FailedLoadTest::moveToRootElement, RuntimeException.class, writer -> {
      final AbstractShredder handler = handler(writer);
      handler.processStartTag(new QNm("s"));
      call.refused.accept(handler);
    });
  }

  /** Clause 2 for a handler: its first node is refused. */
  @ParameterizedTest
  @EnumSource(Call.class)
  void aContentHandlerWhoseFirstNodeIsRefusedCostsNothing(final Call call) {
    try (final XmlResourceSession session = xmlResource("target", DOCUMENT);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      moveToRootElement(writer);
      writer.insertCommentAsFirstChild("mine");
      moveToRootElement(writer);
      assertThrows(RuntimeException.class, () -> call.refused.accept(handler(writer)));
      writer.commit();
      assertEquals(describe(xmlResource("expected", "<!--c--><r><!--mine--><a/></r>")), describe(session));
    }
  }

  private static AbstractShredder handler(final XmlNodeTrx writer) {
    return new AbstractShredder(writer, InsertPosition.AS_FIRST_CHILD) {};
  }

  /** Clause 1 for a copy whose source cannot be read to its end. */
  @ParameterizedTest
  @EnumSource(value = InsertPosition.class, names = {"AS_FIRST_CHILD", "AS_LEFT_SIBLING", "AS_RIGHT_SIBLING"})
  void anXmlCopyThatBreaksOffCommitsNothing(final InsertPosition position) {
    try (final XmlResourceSession sources = xmlResource("source", "<s k=\"v\"><t/></s>");
        final XmlNodeReadOnlyTrx source = sources.beginNodeReadOnlyTrx()) {
      assertTrue(source.moveToFirstChild());
      nothingIsLeft(writer -> {
        moveToRootElement(writer);
        assertTrue(writer.moveToFirstChild());
      }, SirixIOException.class, writer -> {
        final XmlNodeReadOnlyTrx reader = mock(XmlNodeReadOnlyTrx.class, delegatesTo(sources.beginNodeReadOnlyTrx()));
        doThrow(new SirixIOException("the source cannot be read")).when(reader).moveToFirstChild();
        copy(writer, failing(source, sources, reader), position);
      });
    }
  }

  /** Clause 2 for a copy: the first node of the source cannot be read. */
  @Test
  void anXmlCopyThatCannotStartCostsNothing() {
    try (final XmlResourceSession sources = xmlResource("source", "<s/>");
        final XmlNodeReadOnlyTrx source = sources.beginNodeReadOnlyTrx();
        final XmlResourceSession session = xmlResource("target", DOCUMENT);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      assertTrue(source.moveToFirstChild());
      moveToRootElement(writer);
      writer.insertCommentAsFirstChild("mine");
      final XmlNodeReadOnlyTrx reader = mock(XmlNodeReadOnlyTrx.class, delegatesTo(sources.beginNodeReadOnlyTrx()));
      doThrow(new SirixIOException("the source cannot be read")).when(reader).getName();
      assertThrows(SirixIOException.class,
          () -> copy(writer, failing(source, sources, reader), InsertPosition.AS_RIGHT_SIBLING));
      writer.commit();
      assertEquals(describe(xmlResource("expected", "<!--c--><r><!--mine--><a/></r>")), describe(session));
    }
  }

  /** Clause 1 for an update that compares the document with a file and breaks off. */
  @Test
  void anXmlUpdateThatBreaksOffCommitsNothing() {
    nothingIsLeft("<r><a/><b/></r>", FailedLoadTest::moveToRootElement, SirixIOException.class,
        writer -> new XMLUpdateShredder(writer, XmlShredder.createStringReader("<r><new/><a/><b>"),
            InsertPosition.AS_FIRST_CHILD, new ArrayDeque<>(), ShredderCommit.NOCOMMIT).call());
  }

  private void nothingIsLeft(final Consumer<XmlNodeTrx> place, final Class<? extends RuntimeException> expected,
      final Consumer<XmlNodeTrx> load) {
    nothingIsLeft(DOCUMENT, place, expected, load);
  }

  /** The load fails, the commit is refused, and after the rollback the writer works again. */
  private void nothingIsLeft(final String document, final Consumer<XmlNodeTrx> place,
      final Class<? extends RuntimeException> expected, final Consumer<XmlNodeTrx> load) {
    final String name = "target" + xml.listResources().size();
    try (final XmlResourceSession session = xmlResource(name, document);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      final List<String> before = describe(session);
      place.accept(writer);
      assertThrows(expected, () -> load.accept(writer));
      assertRollbackOnly(writer);
      writer.rollback();
      assertEquals(before, XmlSubtreeDescription.describe(writer, 0L));
      assertEquals(1, session.getMostRecentRevisionNumber());
      moveToRootElement(writer);
      shred(writer, "<s/>", InsertPosition.AS_FIRST_CHILD);
      writer.commit();
      assertEquals(describe(xmlResource(name + "expected", document.replace("<r>", "<r><s/>"))), describe(session));
    }
  }

  private static void shred(final XmlNodeTrx writer, final String content, final InsertPosition position) {
    new XmlShredder.Builder(writer, XmlShredder.createStringReader(content), position).build().call();
  }

  private static void copy(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx source, final InsertPosition position) {
    switch (position) {
      case AS_FIRST_CHILD -> writer.copySubtreeAsFirstChild(source);
      case AS_LEFT_SIBLING -> writer.copySubtreeAsLeftSibling(source);
      default -> writer.copySubtreeAsRightSibling(source);
    }
  }

  /** A source on the node of {@code source} that a copy reads through {@code reader}. */
  private static XmlNodeReadOnlyTrx failing(final XmlNodeReadOnlyTrx source, final XmlResourceSession session,
      final XmlNodeReadOnlyTrx reader) {
    final XmlResourceSession sources = mock(XmlResourceSession.class, delegatesTo(session));
    doReturn(reader).when(sources).beginNodeReadOnlyTrx(anyInt());
    final XmlNodeReadOnlyTrx failing = mock(XmlNodeReadOnlyTrx.class, delegatesTo(source));
    doReturn(sources).when(failing).getResourceSession();
    return failing;
  }

  private XmlResourceSession xmlResource(final String name, final String document) {
    xml.createResource(ResourceConfiguration.newBuilder(name).hashType(HashType.ROLLING).build());
    final XmlResourceSession session = xml.beginResourceSession(name);
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
      writer.commit();
    }
    return session;
  }

  private static List<String> describe(final XmlResourceSession session) {
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      return XmlSubtreeDescription.describe(reader, 0L);
    }
  }

  private static void moveToRootElement(final XmlNodeReadOnlyTrx rtx) {
    rtx.moveToDocumentRoot();
    assertTrue(rtx.moveToFirstChild());
    while (!rtx.isElement()) {
      assertTrue(rtx.moveToRightSibling());
    }
  }

  // ---------------------------------------------------------------------------------------------
  // JSON
  // ---------------------------------------------------------------------------------------------

  /** The loaders of a JSON text; the broken text ends, or turns wrong, behind its first nodes. */
  private enum Loader {
    GSON(
        (writer,
            text) -> new JsonShredder.Builder(writer, JsonShredder.createStringReader(text),
                InsertPosition.AS_FIRST_CHILD).build().call()), JACKSON(
                    (writer,
                        text) -> new JacksonJsonShredder.Builder(writer, JacksonJsonShredder.createStringParser(text),
                            InsertPosition.AS_FIRST_CHILD).build().call()), JACKSON_LINES(
                                (writer,
                                    text) -> new JacksonJsonShredder.Builder(
                                        writer, JacksonJsonShredder.createStringParser(text),
                                        InsertPosition.AS_FIRST_CHILD).ldjsonMode().build().call());

    private final BiConsumer<JsonNodeTrx, String> load;

    Loader(final BiConsumer<JsonNodeTrx, String> load) {
      this.load = load;
    }
  }

  static Stream<Arguments> brokenJson() {
    return Stream.of(Loader.values())
                 .flatMap(loader -> Stream.of("[1,{\"a\":2},", "{\"a\":{\"b\":[3]", "[1,2}", "[\"x\",nothing]")
                                          .map(text -> Arguments.of(loader, text)));
  }

  /** Clause 1 for each loader of a JSON text. */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("brokenJson")
  void aJsonLoaderThatBreaksOffCommitsNothing(final Loader loader, final String text) {
    nothingIsLeftOfJson(RuntimeException.class, writer -> loader.load.accept(writer, text));
  }

  /** Clause 2 for each loader that inserts nothing before it reads the text. */
  @ParameterizedTest
  @CsvSource({"GSON,]", "GSON,nothing", "JACKSON,]", "JACKSON,nothing"})
  void aJsonLoaderThatChangesNothingCostsNothing(final Loader loader, final String text) {
    nothingIsLost(writer -> loader.load.accept(writer, text));
  }

  /** Clause 1 for the loader of an item whose second member cannot be read. */
  @Test
  void anItemThatCannotBeReadCommitsNothing() {
    final SirixIOException cause = new SirixIOException("the item cannot be read");
    final Array item = mock(Array.class);
    when(item.len()).thenReturn(2);
    when(item.at(0)).thenReturn(new Int32(1));
    when(item.at(1)).thenThrow(cause);
    assertSame(cause, nothingIsLeftOfJson(SirixIOException.class,
        writer -> new JsonItemShredder.Builder(writer, item, InsertPosition.AS_FIRST_CHILD).build().call()));
  }

  /** Clause 2 for the loader of an item that cannot be stored at all. */
  @Test
  void aRefusedItemCostsNothing() {
    nothingIsLost(writer -> {
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      new JsonItemShredder.Builder(writer, new Int32(1), InsertPosition.AS_FIRST_CHILD).build().call();
    });
  }

  /** Clause 1 for the copy of a resource, a subtree copy at each position and a difference import. */
  @ParameterizedTest
  @ValueSource(strings = {"RESOURCE", "AS_FIRST_CHILD", "AS_LEFT_SIBLING", "AS_RIGHT_SIBLING", "DIFFERENCE"})
  void aJsonSourceThatCannotBeReadCommitsNothing(final String copy) {
    try (final JsonResourceSession sources = jsonResource("source", "[7,8,[\"s\"]]");
        final JsonNodeReadOnlyTrx source = sources.beginNodeReadOnlyTrx()) {
      source.moveToFirstChild();
      nothingIsLeftOfJson(SirixIOException.class, writer -> {
        final JsonNodeReadOnlyTrx reader = mock(JsonNodeReadOnlyTrx.class, delegatesTo(sources.beginNodeReadOnlyTrx()));
        final boolean difference = copy.equals("DIFFERENCE");
        if (!difference) {
          doThrow(new SirixIOException("the source cannot be read")).when(reader).getValue();
        }
        switch (copy) {
          case "RESOURCE" -> {
            reader.moveToFirstChild();
            new JsonResourceCopy.Builder(writer, reader, InsertPosition.AS_FIRST_CHILD).build().call();
          }
          case "DIFFERENCE" -> {
            writer.moveToDocumentRoot();
            reader.moveToDocumentRoot();
            difference(writer, reader);
          }
          default -> {
            if (!copy.equals("AS_FIRST_CHILD")) {
              assertTrue(writer.moveToFirstChild());
            }
            final JsonNodeReadOnlyTrx failing = failing(source, sources, reader);
            switch (copy) {
              case "AS_FIRST_CHILD" -> writer.copySubtreeAsFirstChild(failing);
              case "AS_LEFT_SIBLING" -> writer.copySubtreeAsLeftSibling(failing);
              default -> writer.copySubtreeAsRightSibling(failing);
            }
          }
        }
      });
    }
  }

  /** The text of the source can be read until the first edit is made. */
  private static void difference(final JsonNodeTrx writer, final JsonNodeReadOnlyTrx reader) {
    final long mutationSequence = writer.getMutationSequence();
    doAnswer(_ -> {
      if (writer.getMutationSequence() != mutationSequence) {
        throw new SirixIOException("the source cannot be read");
      }
      return "s";
    }).when(reader).getValue();
    JsonFMSE.createInstance().diff(writer, reader);
  }

  /** Clause 2 for a JSON copy: the first node of the source cannot be read. */
  @Test
  void aJsonCopyThatCannotStartCostsNothing() {
    try (final JsonResourceSession sources = jsonResource("source", "[\"s\"]");
        final JsonNodeReadOnlyTrx source = sources.beginNodeReadOnlyTrx()) {
      source.moveToFirstChild();
      source.moveToFirstChild();
      nothingIsLost(writer -> {
        final JsonNodeReadOnlyTrx reader = mock(JsonNodeReadOnlyTrx.class, delegatesTo(sources.beginNodeReadOnlyTrx()));
        doThrow(new SirixIOException("the source cannot be read")).when(reader).getValue();
        writer.moveToFirstChild();
        writer.copySubtreeAsRightSibling(failing(source, sources, reader));
      });
    }
  }

  private <T extends RuntimeException> T nothingIsLeftOfJson(final Class<T> expected,
      final Consumer<JsonNodeTrx> load) {
    try (final JsonResourceSession session = jsonResource("target", JSON);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToFirstChild();
      final T failure = assertThrows(expected, () -> load.accept(writer));
      assertRollbackOnly(writer);
      writer.rollback();
      assertEquals(1, session.getMostRecentRevisionNumber());
      writer.moveToDocumentRoot();
      assertTrue(writer.moveToFirstChild());
      Loader.GSON.load.accept(writer, "[5]");
      writer.commit();
      assertEquals("[[5],0]", text(session));
      return failure;
    }
  }

  private void nothingIsLost(final Consumer<JsonNodeTrx> load) {
    try (final JsonResourceSession session = jsonResource("target", JSON);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToFirstChild();
      writer.insertStringValueAsFirstChild("mine");
      writer.moveToParent();
      assertThrows(RuntimeException.class, () -> load.accept(writer));
      writer.commit();
      assertEquals("[\"mine\",0]", text(session));
    }
  }

  private static JsonNodeReadOnlyTrx failing(final JsonNodeReadOnlyTrx source, final JsonResourceSession session,
      final JsonNodeReadOnlyTrx reader) {
    final JsonResourceSession sources = mock(JsonResourceSession.class, delegatesTo(session));
    doReturn(reader).when(sources).beginNodeReadOnlyTrx(anyInt());
    final JsonNodeReadOnlyTrx failing = mock(JsonNodeReadOnlyTrx.class, delegatesTo(source));
    doReturn(sources).when(failing).getResourceSession();
    return failing;
  }

  private JsonResourceSession jsonResource(final String name, final String text) {
    json.createResource(ResourceConfiguration.newBuilder(name).hashType(HashType.ROLLING).build());
    final JsonResourceSession session = json.beginResourceSession(name);
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
    return session;
  }

  private static String text(final JsonResourceSession session) {
    final StringWriter text = new StringWriter();
    new JsonSerializer.Builder(session, text).build().call();
    return text.toString();
  }

  /** The refusal has to be the one of a rollback-only writer. */
  private static void assertRollbackOnly(final NodeTrx writer) {
    final SirixUsageException refusal = assertThrows(SirixUsageException.class, writer::commit);
    assertTrue(refusal.getMessage().contains("rollback-only"), refusal.getMessage());
  }
}
