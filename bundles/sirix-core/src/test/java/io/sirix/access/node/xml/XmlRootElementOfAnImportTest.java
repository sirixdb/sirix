package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.algorithm.fmse.FMSE;
import io.sirix.exception.SecondRootElementException;
import io.sirix.exception.SirixUsageException;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.List;

import static io.sirix.access.node.xml.XmlSubtreeDescription.describe;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-304 where several nodes come at once: the edit script of an import and the copy of a whole
 * document.
 */
@Verifies("JAPI-304")
final class XmlRootElementOfAnImportTest {

  private static final String STORED = "stored";
  private static final String GIVEN = "given";
  private static final QNm SECOND = new QNm("second");

  /** The places of a copy. */
  private enum Place {
    FIRST_CHILD, LEFT_SIBLING, RIGHT_SIBLING
  }

  @TempDir
  Path directory;

  private Database<XmlResourceSession> database;

  @BeforeEach
  void createDatabase() {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve("db")));
    database = Databases.openXmlDatabase(directory.resolve("db"));
  }

  @AfterEach
  void closeDatabase() {
    database.close();
  }

  /**
   * A part of the stored document becomes the new one. It keeps its node keys (JAPI-309), and the
   * import is one revision also when the writer commits on its own.
   */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 3, 7})
  void aPartThatBecomesTheDocumentKeepsItsNodeKeys(final int maxNodes) {
    final String part = "<chapter><title>The duties of a court</title><p>A court shall hear both sides.</p></chapter>";
    store(STORED, "<!--c--><book><title>Laws</title>" + part + "<x/></book>");
    store(GIVEN, part);
    try (final XmlResourceSession session = database.beginResourceSession(STORED);
        final XmlResourceSession given = database.beginResourceSession(GIVEN);
        final XmlNodeReadOnlyTrx expected = given.beginNodeReadOnlyTrx()) {
      final long chapter;
      try (final XmlNodeReadOnlyTrx before = session.beginNodeReadOnlyTrx()) {
        moveToRootElement(before);
        before.moveToFirstChild();
        before.moveToRightSibling();
        chapter = before.getNodeKey();
        assertEquals("chapter", before.getName().getLocalName());
      }

      try (final XmlNodeTrx writer = maxNodes == 0
          ? session.beginNodeTrx()
          : session.beginNodeTrx(maxNodes); final FMSE difference = FMSE.createInstance()) {
        difference.diff(writer, expected);
      }

      assertEquals(2, session.getMostRecentRevisionNumber());
      try (final XmlNodeReadOnlyTrx after = session.beginNodeReadOnlyTrx()) {
        assertEquals(describe(expected, 0L), describe(after, 0L));
        moveToRootElement(after);
        assertEquals(chapter, after.getNodeKey());
      }
    }
  }

  /** A script that ends with two root elements is refused, and nothing of it can be committed. */
  @Test
  void anEditScriptCannotLeaveASecondRootElement() {
    store(STORED, "<r/>");
    try (final XmlResourceSession session = database.beginResourceSession(STORED)) {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        assertThrows(SecondRootElementException.class, () -> ((InternalXmlNodeTrx) writer).applyEditScript(() -> {
          moveToRootElement(writer);
          writer.insertElementAsRightSibling(SECOND);
        }));
        assertThrows(SirixUsageException.class, writer::commit);
        writer.rollback();

        // The rule holds again after the script.
        moveToRootElement(writer);
        assertThrows(SecondRootElementException.class, () -> writer.insertElementAsRightSibling(SECOND));
      }
      assertEquals(1, session.getMostRecentRevisionNumber());
    }
  }

  /** While a script runs the old and the new root element may stand beside each other. */
  @Test
  void anEditScriptReplacesTheRootElement() {
    store(STORED, "<r/>");
    try (final XmlResourceSession session = database.beginResourceSession(STORED)) {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        assertSame(writer, ((InternalXmlNodeTrx) writer).applyEditScript(() -> {
          moveToRootElement(writer);
          final long old = writer.getNodeKey();
          writer.insertElementAsRightSibling(SECOND);
          writer.moveTo(old);
          writer.remove();
        }));
        writer.commit();
      }
      assertEquals(2, session.getMostRecentRevisionNumber());
      try (final XmlNodeReadOnlyTrx after = session.beginNodeReadOnlyTrx()) {
        after.moveToDocumentRoot();
        assertEquals(1, after.getChildCount());
        moveToRootElement(after);
        assertEquals(SECOND, after.getName());
      }
    }
  }

  /** The comment in front of the second root element is not left behind by a refused copy. */
  @ParameterizedTest
  @EnumSource(Place.class)
  void aRefusedCopyOfAWholeDocumentInsertsNothing(final Place place) {
    store(STORED, "<!--c--><r/>");
    store(GIVEN, "<!--d--><?p x?><s/>");
    try (final XmlResourceSession session = database.beginResourceSession(STORED);
        final XmlResourceSession given = database.beginResourceSession(GIVEN);
        final XmlNodeReadOnlyTrx source = given.beginNodeReadOnlyTrx();
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      source.moveToDocumentRoot();
      final List<String> before = describe(writer, 0L);
      writer.moveToDocumentRoot();
      if (place != Place.FIRST_CHILD) {
        writer.moveToFirstChild();
      }
      final long key = writer.getNodeKey();

      assertThrows(SecondRootElementException.class, () -> {
        switch (place) {
          case FIRST_CHILD -> writer.copySubtreeAsFirstChild(source);
          case LEFT_SIBLING -> writer.copySubtreeAsLeftSibling(source);
          case RIGHT_SIBLING -> writer.copySubtreeAsRightSibling(source);
        }
      });

      assertEquals(key, writer.getNodeKey());
      assertEquals(before, describe(writer, 0L));
      writer.commit();
    }
  }

  private static void moveToRootElement(final XmlNodeReadOnlyTrx reader) {
    reader.moveToDocumentRoot();
    assertTrue(reader.moveToFirstChild());
    while (!reader.isElement()) {
      assertTrue(reader.moveToRightSibling());
    }
  }

  private void store(final String name, final String document) {
    database.createResource(ResourceConfiguration.newBuilder(name).build());
    try (final XmlResourceSession session = database.beginResourceSession(name);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document));
    }
  }
}
