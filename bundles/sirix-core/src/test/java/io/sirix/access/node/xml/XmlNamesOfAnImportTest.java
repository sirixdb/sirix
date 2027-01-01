package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.api.Database;
import io.sirix.api.Movement;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.algorithm.fmse.FMSE;
import io.sirix.diff.service.FMSEImport;
import io.sirix.exception.SirixUsageException;
import io.sirix.exception.XmlNameConflictException;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;

import static io.sirix.access.node.xml.XmlSubtreeDescription.describe;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JAPI-310: the names on an element may contradict each other while the edit script of an import
 * runs, and may not when it has ended.
 */
@Verifies("JAPI-310")
final class XmlNamesOfAnImportTest {

  private static final String STORED = "stored";
  private static final String GIVEN = "given";

  private static final QNm ROOT = new QNm("r");
  private static final QNm DECLARED_ONE = new QNm("urn:1", "m", "");
  private static final QNm DECLARED_TWO = new QNm("urn:2", "m", "");
  private static final QNm ELEMENT_ONE = new QNm("urn:1", "m", "p");
  private static final QNm ELEMENT_TWO = new QNm("urn:2", "m", "p");
  private static final QNm ATTRIBUTE_ONE = new QNm("urn:1", "m", "x");
  private static final QNm ATTRIBUTE_TWO = new QNm("urn:2", "m", "y");

  /**
   * What a script leaves on the element {@code <m:p xmlns:m="urn:1" m:x="v" z="w"/>}, or beside it,
   * that no XML document can hold. Every script starts on that element.
   */
  private enum Contradiction {
    ELEMENT_AGAINST_ITS_DECLARATION(writer -> writer.setName(ELEMENT_TWO)),

    DECLARATION_AGAINST_ITS_ELEMENT(writer -> {
      writer.moveToNamespace(0);
      writer.setName(DECLARED_TWO);
    }),

    PREFIX_DECLARED_TWICE(writer -> {
      writer.insertNamespace(new QNm("urn:1", "n", ""));
      writer.setName(DECLARED_ONE);
    }),

    ATTRIBUTE_AGAINST_ITS_DECLARATION(writer -> {
      writer.moveToAttribute(0);
      writer.setName(ATTRIBUTE_TWO);
    }),

    ATTRIBUTE_TWICE(writer -> {
      writer.moveToAttribute(1);
      writer.setName(ATTRIBUTE_ONE);
    }),

    NEW_ATTRIBUTE_AGAINST_ITS_DECLARATION(writer -> writer.insertAttribute(ATTRIBUTE_TWO, "v")),

    NEW_ELEMENT_AGAINST_ITS_DECLARATION(writer -> {
      writer.insertElementAsFirstChild(ELEMENT_TWO);
      writer.insertNamespace(DECLARED_ONE);
    }),

    NEW_ELEMENT_AGAINST_ITS_ATTRIBUTE(writer -> {
      writer.insertElementAsFirstChild(ELEMENT_ONE);
      writer.insertAttribute(ATTRIBUTE_TWO, "v");
    }),

    NEW_DEFAULT_NAMESPACE_OF_AN_ELEMENT_WITHOUT_ONE(writer -> {
      writer.insertElementAsFirstChild(ROOT);
      writer.insertNamespace(new QNm("urn:1", "", ""));
    }),

    TWO_ATTRIBUTES_OF_A_NEW_ELEMENT(writer -> {
      writer.insertElementAsFirstChild(ROOT);
      writer.insertAttribute(ATTRIBUTE_ONE, "v", Movement.TOPARENT);
      writer.insertAttribute(ATTRIBUTE_TWO, "v");
    });

    private final Consumer<XmlNodeTrx> script;

    Contradiction(final Consumer<XmlNodeTrx> script) {
      this.script = script;
    }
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

  @ParameterizedTest
  @EnumSource(Contradiction.class)
  void aScriptThatLeavesAContradictionFailsAndStoresNothing(final Contradiction contradiction) {
    store(STORED, XmlNamesOfAnImportTest::writeBoundElement);
    try (final XmlResourceSession session = database.beginResourceSession(STORED);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      final List<String> before = describe(writer, 0L);

      assertThrows(XmlNameConflictException.class, () -> ((InternalXmlNodeTrx) writer).applyEditScript(() -> {
        moveToBoundElement(writer);
        contradiction.script.accept(writer);
      }));
      assertThrows(SirixUsageException.class, writer::commit);
      writer.rollback();

      assertEquals(before, describe(writer, 0L));
      assertEquals(1, session.getMostRecentRevisionNumber());
    }
  }

  /** The states in between are allowed, and an element that is gone at the end is not asked. */
  @Test
  void aScriptMayPassThroughContradictions() {
    store(STORED, XmlNamesOfAnImportTest::writeBoundElement);
    store(GIVEN, writer -> {
      writer.insertElementAsFirstChild(ROOT);
      writer.insertElementAsFirstChild(ELEMENT_TWO);
      writer.insertNamespace(DECLARED_TWO, Movement.TOPARENT);
      writer.insertAttribute(ATTRIBUTE_TWO, "v", Movement.TOPARENT);
      writer.insertAttribute(new QNm("z"), "w", Movement.TOPARENT);
    });
    try (final XmlResourceSession session = database.beginResourceSession(STORED);
        final XmlResourceSession given = database.beginResourceSession(GIVEN);
        final XmlNodeReadOnlyTrx expected = given.beginNodeReadOnlyTrx();
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      ((InternalXmlNodeTrx) writer).applyEditScript(() -> {
        moveToBoundElement(writer);
        final long element = writer.getNodeKey();
        writer.insertElementAsFirstChild(ROOT);
        writer.insertNamespace(new QNm("urn:1", "", ""), Movement.TOPARENT);
        writer.remove();

        writer.moveTo(element);
        writer.setName(ELEMENT_TWO);
        writer.moveToNamespace(0);
        writer.setName(DECLARED_TWO);
        writer.moveTo(element);
        writer.moveToAttribute(0);
        writer.setName(ATTRIBUTE_TWO);
      });
      writer.commit();

      assertEquals(describe(expected, 0L), describe(writer, 0L));
    }
  }

  /**
   * Only the names on one element have to agree: an element may bind the prefix of its parent anew.
   */
  @Test
  void aScriptMayBindThePrefixOfTheParentAnew() {
    store(STORED, XmlNamesOfAnImportTest::writeBoundElement);
    try (final XmlResourceSession session = database.beginResourceSession(STORED);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      ((InternalXmlNodeTrx) writer).applyEditScript(() -> {
        moveToBoundElement(writer);
        writer.insertElementAsFirstChild(ELEMENT_TWO);
        writer.insertNamespace(DECLARED_TWO, Movement.TOPARENT);
        writer.insertAttribute(ATTRIBUTE_TWO, "v");
      });
      writer.commit();

      moveToBoundElement(writer);
      assertEquals(ELEMENT_ONE, writer.getName());
      writer.moveToFirstChild();
      assertEquals(ELEMENT_TWO, writer.getName());
      assertEquals(1, writer.getNamespaceCount());
      writer.moveToAttribute(0);
      assertEquals(ATTRIBUTE_TWO, writer.getName());
    }
  }

  /**
   * What a parser accepts, an import takes: {@code xmlns=""} agrees with a name without a namespace.
   */
  @ParameterizedTest
  @ValueSource(strings = {"<r><a xmlns=''/></r>", "<r xmlns=''/>", "<r xmlns='urn:1'><a xmlns='' x='1'><b/></a></r>",
      "<r xmlns:m='urn:1'><m:a xmlns='' m:x='1' x='2'/></r>", "<r xmlns:m='urn:1'><m:a xmlns:m='urn:2'/></r>",
      "<m:r xmlns:m='urn:1' xmlns='urn:1' x='1' m:y='2'/>"})
  void anImportTakesEveryNameOfADocument(final String document) throws IOException {
    store(STORED, XmlNamesOfAnImportTest::writeBoundElement);
    store(GIVEN,
        writer -> writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No));
    try (final XmlResourceSession session = database.beginResourceSession(STORED);
        final XmlResourceSession given = database.beginResourceSession(GIVEN);
        final XmlNodeReadOnlyTrx expected = given.beginNodeReadOnlyTrx()) {
      assertEquals(2, new FMSEImport().importNewVersion(session, XmlShredder.createStringReader(document), null));
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        assertEquals(describe(expected, 0L), describe(reader, 0L));
      }
    }
  }

  /** The source of an import need not come from a parser: it can be written name by name. */
  @Test
  void anImportOfAContradictionFailsAndStoresNothing() {
    store(STORED, XmlNamesOfAnImportTest::writeBoundElement);
    store(GIVEN, writer -> {
      writer.insertElementAsFirstChild(ROOT);
      writer.insertElementAsFirstChild(ELEMENT_TWO);
      writer.insertNamespace(DECLARED_ONE);
    });
    try (final XmlResourceSession session = database.beginResourceSession(STORED);
        final XmlResourceSession given = database.beginResourceSession(GIVEN);
        final XmlNodeReadOnlyTrx source = given.beginNodeReadOnlyTrx();
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      assertThrows(XmlNameConflictException.class, () -> {
        try (final FMSE difference = FMSE.createInstance()) {
          difference.diff(writer, source);
        }
      });
      assertEquals(1, session.getMostRecentRevisionNumber());

      // The import has rolled the writer back, so it takes the next change.
      moveToBoundElement(writer);
      writer.setName(new QNm("urn:1", "m", "q"));
      writer.commit();
      assertEquals(2, session.getMostRecentRevisionNumber());
    }
  }

  private static void writeBoundElement(final XmlNodeTrx writer) {
    writer.insertElementAsFirstChild(ROOT);
    writer.insertElementAsFirstChild(ELEMENT_ONE);
    writer.insertNamespace(DECLARED_ONE, Movement.TOPARENT);
    writer.insertAttribute(ATTRIBUTE_ONE, "v", Movement.TOPARENT);
    writer.insertAttribute(new QNm("z"), "w", Movement.TOPARENT);
  }

  private static void moveToBoundElement(final XmlNodeTrx writer) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    writer.moveToFirstChild();
  }

  private void store(final String resource, final Consumer<XmlNodeTrx> content) {
    database.createResource(ResourceConfiguration.newBuilder(resource).buildPathSummary(true).build());
    try (final XmlResourceSession session = database.beginResourceSession(resource);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      content.accept(writer);
      writer.commit();
    }
  }
}
