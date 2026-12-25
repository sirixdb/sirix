package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.AbstractShredder;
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

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static io.sirix.access.node.xml.XmlSubtreeDescription.describe;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * JAPI-304: an element becomes a child of the document node exactly when the document has no root
 * element at that moment. The comments and processing instructions beside the insertion point do
 * not change the answer, and replacing the root element leaves them in place. Every subtree
 * operation of a write transaction is checked: the imports, the copies and both forms of
 * {@code replaceNode}.
 */
@Verifies("JAPI-304")
final class XmlRootElementTest {

  private static final String TARGET = "target";

  private static final String SOURCE = "source";

  private static final String OLD = "<r><a/></r>";

  private static final String NEW = "<s k=\"v\"><t/></s>";

  /** The children of a document node on both sides of its root element. */
  private enum Misc {
    COMMENT_BEFORE(List.of("<!--c-->"), List.of()), COMMENT_AFTER(List.of(), List.of("<!--c-->")), COMMENTS_AROUND(
        List.of("<!--c-->"), List.of("<!--d-->")), INSTRUCTION_BEFORE(List.of("<?p x?>"),
            List.of()), INSTRUCTION_AFTER(List.of(), List.of("<?p x?>")), INSTRUCTIONS_AROUND(List.of("<?p x?>"),
                List.of("<?q y?>")), SEVERAL_AROUND(List.of("<!--c-->", "<?p x?>"), List.of("<?q y?>", "<!--d-->"));

    private final List<String> before;

    private final List<String> after;

    Misc(final List<String> before, final List<String> after) {
      this.before = before;
      this.after = after;
    }

    /** The document's children with the given root element. */
    private List<String> around(final String root) {
      return Stream.of(before, List.of(root), after).flatMap(List::stream).toList();
    }

    private List<String> withoutRoot() {
      return Stream.of(before, after).flatMap(List::stream).toList();
    }
  }

  /** The two ways a transaction can take the content from: a parsed document or a stored subtree. */
  private enum Content {
    IMPORT {
      @Override
      void replace(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx source) {
        writer.replaceNode(XmlShredder.createStringReader(NEW));
      }

      @Override
      void insert(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx source, final InsertPosition position) {
        final var reader = XmlShredder.createStringReader(NEW);
        switch (position) {
          case AS_FIRST_CHILD -> writer.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No);
          case AS_LEFT_SIBLING -> writer.insertSubtreeAsLeftSibling(reader, XmlNodeTrx.Commit.No);
          case AS_RIGHT_SIBLING -> writer.insertSubtreeAsRightSibling(reader, XmlNodeTrx.Commit.No);
          default -> throw new AssertionError(position);
        }
      }
    },
    COPY {
      @Override
      void replace(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx source) {
        writer.replaceNode(source);
      }

      @Override
      void insert(final XmlNodeTrx writer, final XmlNodeReadOnlyTrx source, final InsertPosition position) {
        final XmlNodeTrx copied = switch (position) {
          case AS_FIRST_CHILD -> writer.copySubtreeAsFirstChild(source);
          case AS_LEFT_SIBLING -> writer.copySubtreeAsLeftSibling(source);
          case AS_RIGHT_SIBLING -> writer.copySubtreeAsRightSibling(source);
          default -> throw new AssertionError(position);
        };
        assertEquals(source.getName(), copied.getName(), "the returned transaction stands on the copy");
      }
    };

    abstract void replace(XmlNodeTrx writer, XmlNodeReadOnlyTrx source);

    abstract void insert(XmlNodeTrx writer, XmlNodeReadOnlyTrx source, InsertPosition position);
  }

  @TempDir
  Path directory;

  private Database<XmlResourceSession> database;

  @BeforeEach
  void setUp() {
    final Path path = directory.resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    database = Databases.openXmlDatabase(path);
    for (final String resource : new String[] {TARGET, SOURCE}) {
      database.createResource(ResourceConfiguration.newBuilder(resource).hashType(HashType.ROLLING).build());
    }
  }

  @AfterEach
  void tearDown() {
    database.close();
  }

  static Stream<Arguments> contentsAndMisc() {
    return Stream.of(Content.values())
                 .flatMap(content -> Stream.of(Misc.values()).map(misc -> Arguments.of(content, misc)));
  }

  static Stream<Arguments> positionsAndMisc() {
    return contentsAndMisc().flatMap(
        arguments -> Stream.of(InsertPosition.AS_FIRST_CHILD, InsertPosition.AS_LEFT_SIBLING,
            InsertPosition.AS_RIGHT_SIBLING)
                           .map(position -> Arguments.of(arguments.get()[0], arguments.get()[1], position)));
  }

  /** Clause 2: the new root element takes the place of the old one. */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("contentsAndMisc")
  void theRootElementIsReplacedBesideCommentsAndInstructions(final Content content, final Misc misc) {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlResourceSession sourceSession = database.beginResourceSession(SOURCE)) {
      write(sourceSession, List.of(NEW));
      write(session, misc.around(OLD));
      final List<Long> before;
      final List<String> oldDocument;
      try (final XmlNodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        before = documentChildren(writer);
        oldDocument = describe(writer, 0L);
        assertTrue(source.moveToFirstChild());
        final long oldRoot = moveToRootElement(writer);

        content.replace(writer, source);

        assertEquals(new QNm("s"), nameOfRootElement(writer));
        final List<Long> after = documentChildren(writer);
        final int place = before.indexOf(oldRoot);
        final List<Long> expected = new ArrayList<>(before);
        expected.set(place, after.get(place));
        assertEquals(expected, after, "the nodes beside the root element keep their keys and places");
        writer.commit();
      }
      assertDocument(session, misc.around(NEW));
      try (final XmlNodeReadOnlyTrx earlier = session.beginNodeReadOnlyTrx(1)) {
        assertEquals(oldDocument, describe(earlier, 0L), "the earlier revision is unchanged");
      }
    }
  }

  /** A document whose root element was removed takes a new one at each position beside the rest. */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("positionsAndMisc")
  void anElementIsInsertedIntoADocumentWithoutARootElement(final Content content, final Misc misc,
      final InsertPosition position) {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlResourceSession sourceSession = database.beginResourceSession(SOURCE)) {
      write(sourceSession, List.of(NEW));
      write(session, misc.around(OLD));
      try (final XmlNodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        assertTrue(source.moveToFirstChild());
        moveToRootElement(writer);
        writer.remove();
        moveToAnchor(writer, position);

        content.insert(writer, source, position);

        writer.commit();
      }
      final List<String> expected = new ArrayList<>(misc.withoutRoot());
      // The sibling positions are taken beside the first remaining node.
      expected.add(position == InsertPosition.AS_RIGHT_SIBLING
          ? 1
          : 0, NEW);
      assertDocument(session, expected);
    }
  }

  /** Clause 3: whatever stands at the insertion point, a second root element is refused. */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("positionsAndMisc")
  void aSecondRootElementIsRefused(final Content content, final Misc misc, final InsertPosition position) {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlResourceSession sourceSession = database.beginResourceSession(SOURCE)) {
      write(sourceSession, List.of(NEW));
      write(session, misc.around(OLD));
      try (final XmlNodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx()) {
        assertTrue(source.moveToFirstChild());
        final List<Long> anchors;
        try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          anchors = position == InsertPosition.AS_FIRST_CHILD
              ? List.of(0L)
              : documentChildren(reader);
        }
        for (final long anchor : anchors) {
          try (final XmlNodeTrx writer = session.beginNodeTrx()) {
            final List<String> document = describe(writer, 0L);
            assertTrue(writer.moveTo(anchor));
            assertThrows(IllegalStateException.class, () -> content.insert(writer, source, position));
            assertEquals(document, describe(writer, 0L), "a refused element is not inserted");
            writer.rollback();
          }
        }
      }
    }
  }

  /** Clause 3: the root element stays, so an element cannot replace a node beside it. */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("contentsAndMisc")
  void aNodeBesideTheRootElementIsNotReplacedByAnElement(final Content content, final Misc misc) {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlResourceSession sourceSession = database.beginResourceSession(SOURCE)) {
      write(sourceSession, List.of(NEW));
      write(session, misc.around(OLD));
      try (final XmlNodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        assertTrue(source.moveToFirstChild());
        final List<String> document = describe(writer, 0L);
        final long root = moveToRootElement(writer);
        for (final long key : documentChildren(writer)) {
          if (key != root) {
            assertTrue(writer.moveTo(key));
            assertThrows(IllegalStateException.class, () -> content.replace(writer, source));
            assertEquals(document, describe(writer, 0L), "a refused replacement changes nothing");
          }
        }
        writer.rollback();
      }
    }
  }

  /**
   * An import that brings its own comments and instructions is one document with one root element.
   */
  @Test
  void anImportWithItsOwnCommentsIsRefusedBesideARootElement() {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET)) {
      final List<String> document = List.of("<!--lead-->", "<?p x?>", OLD);
      write(session, document);
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        final var reader = XmlShredder.createStringReader("<!--second--><s/>");
        assertThrows(IllegalStateException.class, () -> writer.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No));
        assertThrows(SirixUsageException.class, writer::commit, "the half import cannot be committed");
        writer.rollback();
      }
      assertDocument(session, document);
    }
  }

  /** Clause 4: nothing stands beside the document node, not even in an empty document. */
  @ParameterizedTest
  @EnumSource(value = InsertPosition.class, names = {"AS_LEFT_SIBLING", "AS_RIGHT_SIBLING"})
  void anElementIsNotInsertedBesideTheDocumentNode(final InsertPosition position) {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlResourceSession sourceSession = database.beginResourceSession(SOURCE)) {
      write(sourceSession, List.of(NEW));
      for (final Content content : Content.values()) {
        try (final XmlNodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx();
            final XmlNodeTrx writer = session.beginNodeTrx()) {
          assertTrue(source.moveToFirstChild());
          assertTrue(writer.moveToDocumentRoot());
          assertThrows(IllegalStateException.class, () -> content.insert(writer, source, position));
          assertEquals(1, describe(writer, 0L).size(), "the document stays empty");
          writer.rollback();
        }
      }
    }
  }

  /** Clause 4 for the nodes a content starts with, and for the single calls that insert them. */
  @ParameterizedTest
  @ValueSource(strings = {"<!--c--><s/>", "<?p x?><s/>"})
  void noNodeIsInsertedBesideTheDocumentNode(final String content) {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET)) {
      write(session, List.of("<!--c-->", OLD));
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        final List<String> document = describe(writer, 0L);
        for (final InsertPosition position : new InsertPosition[] {InsertPosition.AS_LEFT_SIBLING,
            InsertPosition.AS_RIGHT_SIBLING}) {
          assertTrue(writer.moveToDocumentRoot());
          final var shredder =
              new XmlShredder.Builder(writer, XmlShredder.createStringReader(content), position).build();
          assertThrows(IllegalStateException.class, shredder::call);
          assertEquals(document, describe(writer, 0L));
        }
        assertThrows(SirixUsageException.class, () -> writer.insertPIAsLeftSibling("p", "x"));
        assertThrows(SirixUsageException.class, () -> writer.insertPIAsRightSibling("p", "x"));
        assertThrows(SirixUsageException.class, () -> writer.insertCommentAsLeftSibling("c"));
        assertThrows(SirixUsageException.class, () -> writer.insertCommentAsRightSibling("c"));
        assertEquals(document, describe(writer, 0L));
        writer.commit();
      }
      assertDocument(session, List.of("<!--c-->", OLD));
    }
  }

  /** Clause 3: a text beside the root element is no exception, and the refusal keeps it. */
  @ParameterizedTest(name = "{0} before={1}")
  @CsvSource({"IMPORT,true", "IMPORT,false", "COPY,true", "COPY,false"})
  void aTextBesideTheRootElementIsNotReplacedByAnElement(final Content content, final boolean before) {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlResourceSession sourceSession = database.beginResourceSession(SOURCE)) {
      write(sourceSession, List.of(NEW));
      write(session, List.of(OLD));
      try (final XmlNodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        assertTrue(source.moveToFirstChild());
        final long root = moveToRootElement(writer);
        final long text = (before
            ? writer.insertTextAsLeftSibling("beside")
            : writer.insertTextAsRightSibling("beside")).getNodeKey();
        final List<String> document = describe(writer, 0L);
        assertTrue(writer.moveTo(text));

        assertThrows(IllegalStateException.class, () -> content.replace(writer, source));

        assertEquals(text, writer.getNodeKey(), "the cursor stays on the node");
        assertEquals(document, describe(writer, 0L));
        writer.commit();
        assertEquals(document, describe(writer, 0L), "the text is committed with the rest");

        assertTrue(writer.moveTo(root));
        writer.remove();
        assertTrue(writer.moveTo(text));
        content.replace(writer, source);
        writer.commit();
      }
      assertDocument(session, List.of(NEW));
    }
  }

  /**
   * Clause 7: what a failed replacement inserted before it failed is never committed, and the
   * rollback gives the caller the last revision and a writer that works.
   */
  @ParameterizedTest
  @ValueSource(strings = {"<s><t/>", "<!--c--><s><t/>", "<!--only-->"})
  void aReplacementThatFailsPartWayCommitsNothing(final String content) {
    final List<String> document = List.of("<!--c-->", OLD, "<?p x?>");
    try (final XmlResourceSession session = database.beginResourceSession(TARGET)) {
      write(session, document);
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        moveToRootElement(writer);
        assertThrows(SirixIOException.class, () -> writer.replaceNode(XmlShredder.createStringReader(content)));
        assertThrows(SirixUsageException.class, writer::commit);
        writer.rollback();
        moveToRootElement(writer);
        writer.replaceNode(XmlShredder.createStringReader(NEW));
        writer.commit();
      }
      assertEquals(2, session.getMostRecentRevisionNumber());
      assertDocument(session, List.of("<!--c-->", NEW, "<?p x?>"));
    }
  }

  /**
   * Clause 7 for a content handler, which has no import around it: a comment that was inserted before
   * the element was refused is not committed, and a refusal that inserted nothing costs nothing.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aContentHandlerWhoseElementIsRefusedCommitsNoPart(final boolean commentFirst) {
    final List<String> document = List.of("<!--c-->", OLD);
    try (final XmlResourceSession session = database.beginResourceSession(TARGET)) {
      write(session, document);
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        moveToRootElement(writer);
        final AbstractShredder handler = new AbstractShredder(writer, InsertPosition.AS_RIGHT_SIBLING) {};
        if (commentFirst) {
          handler.processComment("part");
        }
        assertThrows(IllegalStateException.class, () -> handler.processStartTag(new QNm("s")));
        if (commentFirst) {
          assertThrows(SirixUsageException.class, writer::commit);
          writer.rollback();
        } else {
          writer.commit();
        }
      }
      assertDocument(session, document);
    }
  }

  /**
   * Clause 7: a copy whose source fails after its first node leaves nothing that can be committed.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aCopyThatFailsPartWayCommitsNothing(final boolean replace) {
    final List<String> document = List.of("<!--c-->", OLD);
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlResourceSession sourceSession = database.beginResourceSession(SOURCE)) {
      write(session, document);
      write(sourceSession, List.of(NEW));
      try (final XmlNodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        assertTrue(source.moveToFirstChild());
        final XmlNodeReadOnlyTrx reader =
            mock(XmlNodeReadOnlyTrx.class, delegatesTo(sourceSession.beginNodeReadOnlyTrx()));
        doThrow(new SirixIOException("the source cannot be read")).when(reader).moveToFirstChild();
        final XmlNodeReadOnlyTrx failing = failingSource(source, sourceSession, reader);
        moveToRootElement(writer);

        assertThrows(SirixIOException.class, () -> {
          if (replace) {
            writer.replaceNode(failing);
          } else {
            writer.moveToFirstChild();
            writer.copySubtreeAsRightSibling(failing);
          }
        });

        verify(reader).close();
        assertThrows(SirixUsageException.class, writer::commit);
        writer.rollback();
        assertEquals(1, session.getMostRecentRevisionNumber());
      }
      assertDocument(session, document);
    }
  }

  /** Clause 7: a text that is gone before its replacement can be read is not lost by a commit. */
  @Test
  void aTextWhoseReplacementCannotBeReadIsNotLost() {
    final List<String> document = List.of("<r>text</r>");
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlResourceSession sourceSession = database.beginResourceSession(SOURCE)) {
      write(session, document);
      write(sourceSession, List.of(NEW));
      try (final XmlNodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        assertTrue(source.moveToFirstChild());
        final XmlNodeReadOnlyTrx reader =
            mock(XmlNodeReadOnlyTrx.class, delegatesTo(sourceSession.beginNodeReadOnlyTrx()));
        doThrow(new SirixIOException("the source cannot be read")).when(reader).getName();
        final XmlNodeReadOnlyTrx failing = failingSource(source, sourceSession, reader);
        moveToRootElement(writer);
        assertTrue(writer.moveToFirstChild());

        assertThrows(SirixIOException.class, () -> writer.replaceNode(failing));

        assertThrows(SirixUsageException.class, writer::commit);
        writer.rollback();
      }
      assertDocument(session, document);
    }
  }

  /** A source on the node of {@code source} that the copy reads through {@code reader}. */
  private static XmlNodeReadOnlyTrx failingSource(final XmlNodeReadOnlyTrx source, final XmlResourceSession session,
      final XmlNodeReadOnlyTrx reader) {
    final XmlResourceSession sourceSession = mock(XmlResourceSession.class, delegatesTo(session));
    doReturn(reader).when(sourceSession).beginNodeReadOnlyTrx(anyInt());
    final XmlNodeReadOnlyTrx failing = mock(XmlNodeReadOnlyTrx.class, delegatesTo(source));
    doReturn(sourceSession).when(failing).getResourceSession();
    return failing;
  }

  /** Below the root element elements stand beside each other as before, a replaced one included. */
  @ParameterizedTest
  @EnumSource(Content.class)
  void anElementBelowTheRootElementIsNotAffected(final Content content) {
    try (final XmlResourceSession session = database.beginResourceSession(TARGET);
        final XmlResourceSession sourceSession = database.beginResourceSession(SOURCE)) {
      write(sourceSession, List.of(NEW));
      write(session, List.of("<!--c-->", "<r><a/><b/></r>"));
      try (final XmlNodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx();
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        assertTrue(source.moveToFirstChild());
        final long root = moveToRootElement(writer);
        assertTrue(writer.moveToFirstChild());
        final long first = writer.getNodeKey();
        content.insert(writer, source, InsertPosition.AS_LEFT_SIBLING);
        assertTrue(writer.moveTo(first));
        content.insert(writer, source, InsertPosition.AS_RIGHT_SIBLING);
        assertTrue(writer.moveTo(first));
        content.replace(writer, source);
        assertTrue(writer.moveTo(root));
        content.insert(writer, source, InsertPosition.AS_FIRST_CHILD);
        writer.commit();
      }
      assertDocument(session, List.of("<!--c-->", "<r>" + NEW.repeat(4) + "<b/></r>"));
    }
  }

  /**
   * Clause 6: the document's children are read once for an import below the document node, else
   * never.
   */
  @Test
  void theCheckReadsNothingForAnImportBelowTheRootElement() {
    final String content = "<s><t/><t><u/></t></s>";
    try (final XmlResourceSession session = database.beginResourceSession(TARGET)) {
      write(session, List.of("<!--c-->", "<r><a/></r>"));
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        final long root = moveToRootElement(writer);
        assertTrue(writer.moveToFirstChild());
        final long child = writer.getNodeKey();
        assertEquals(0, documentReads(writer, content, InsertPosition.AS_LEFT_SIBLING));
        assertTrue(writer.moveTo(child));
        assertEquals(0, documentReads(writer, content, InsertPosition.AS_RIGHT_SIBLING));
        assertTrue(writer.moveTo(root));
        assertEquals(0, documentReads(writer, content, InsertPosition.AS_FIRST_CHILD));

        assertTrue(writer.moveTo(root));
        writer.remove();
        assertTrue(writer.moveToDocumentRoot());
        assertTrue(writer.moveToFirstChild());
        assertEquals(1, documentReads(writer, content, InsertPosition.AS_RIGHT_SIBLING));
        writer.rollback();
      }
    }
  }

  /** Imports a document and counts how often the import goes to the document node. */
  private static int documentReads(final XmlNodeTrx writer, final String content, final InsertPosition position) {
    final AtomicInteger reads = new AtomicInteger();
    final XmlNodeTrx counted = (XmlNodeTrx) Proxy.newProxyInstance(XmlNodeTrx.class.getClassLoader(),
        new Class<?>[] {XmlNodeTrx.class}, (proxy, method, arguments) -> {
          if (method.getName().equals("moveToDocumentRoot")) {
            reads.incrementAndGet();
          }
          return method.invoke(writer, arguments);
        });
    new XmlShredder.Builder(counted, XmlShredder.createStringReader(content), position).build().call();
    return reads.get();
  }

  /** Writes the expected children into a resource of their own and compares both documents. */
  private void assertDocument(final XmlResourceSession session, final List<String> expected) {
    final String name = "expected-" + database.listResources().size();
    database.createResource(ResourceConfiguration.newBuilder(name).hashType(HashType.ROLLING).build());
    try (final XmlResourceSession expectedSession = database.beginResourceSession(name)) {
      write(expectedSession, expected);
      try (final XmlNodeReadOnlyTrx reader = expectedSession.beginNodeReadOnlyTrx();
          final XmlNodeReadOnlyTrx actual = session.beginNodeReadOnlyTrx()) {
        assertEquals(describe(reader, 0L), describe(actual, 0L));
      }
    }
  }

  /** Commits a document of one element and the comments and instructions around it. */
  private static void write(final XmlResourceSession session, final List<String> children) {
    int root = 0;
    while (isMisc(children.get(root))) {
      root++;
    }
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(children.get(root)), XmlNodeTrx.Commit.No);
      final long rootKey = writer.getNodeKey();
      for (int i = 0; i < root; i++) {
        assertTrue(writer.moveTo(rootKey));
        insertMisc(writer, children.get(i), true);
      }
      for (int i = children.size() - 1; i > root; i--) {
        assertTrue(writer.moveTo(rootKey));
        insertMisc(writer, children.get(i), false);
      }
      writer.commit();
    }
  }

  private static boolean isMisc(final String child) {
    return child.startsWith("<!--") || child.startsWith("<?");
  }

  private static void insertMisc(final XmlNodeTrx writer, final String child, final boolean left) {
    if (child.startsWith("<!--")) {
      final String value = child.substring(4, child.length() - 3);
      if (left) {
        writer.insertCommentAsLeftSibling(value);
      } else {
        writer.insertCommentAsRightSibling(value);
      }
    } else {
      final String[] parts = child.substring(2, child.length() - 2).split(" ");
      if (left) {
        writer.insertPIAsLeftSibling(parts[0], parts[1]);
      } else {
        writer.insertPIAsRightSibling(parts[0], parts[1]);
      }
    }
  }

  private static List<Long> documentChildren(final XmlNodeReadOnlyTrx rtx) {
    final List<Long> keys = new ArrayList<>();
    assertTrue(rtx.moveToDocumentRoot());
    for (boolean child = rtx.moveToFirstChild(); child; child = rtx.moveToRightSibling()) {
      keys.add(rtx.getNodeKey());
    }
    return keys;
  }

  private static long moveToRootElement(final XmlNodeReadOnlyTrx rtx) {
    assertTrue(rtx.moveToDocumentRoot());
    assertTrue(rtx.moveToFirstChild());
    while (!rtx.isElement()) {
      assertTrue(rtx.moveToRightSibling());
    }
    return rtx.getNodeKey();
  }

  private static QNm nameOfRootElement(final XmlNodeReadOnlyTrx rtx) {
    moveToRootElement(rtx);
    return rtx.getName();
  }

  private static void moveToAnchor(final XmlNodeTrx writer, final InsertPosition position) {
    assertTrue(writer.moveToDocumentRoot());
    if (position != InsertPosition.AS_FIRST_CHILD) {
      assertTrue(writer.moveToFirstChild());
    }
  }
}
