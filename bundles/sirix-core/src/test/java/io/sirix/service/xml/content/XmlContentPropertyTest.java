package io.sirix.service.xml.content;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.counts.CountOracle;
import io.sirix.diff.service.FMSEImport;
import io.sirix.exception.SirixException;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.service.xml.content.RandomXml.Document;
import io.sirix.service.xml.serialize.StAXSerializer;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.IntRange;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.function.Executable;
import org.xml.sax.Attributes;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;
import org.xml.sax.helpers.DefaultHandler;

import javax.xml.parsers.ParserConfigurationException;
import javax.xml.parsers.SAXParserFactory;
import javax.xml.stream.XMLEventReader;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamException;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static io.sirix.access.trx.node.RollingHashOracle.assertStoredHashesEqualFullRehash;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JAPI-318 and JAPI-319 for random documents: what is loaded, committed, copied, imported and
 * written out has the items of {@link RandomXml}, a model that uses no parser.
 */
class XmlContentPropertyTest {

  private static final String RESOURCE = "document";

  @Provide
  Arbitrary<Document> documents() {
    return RandomXml.documents();
  }

  /** More documents than a page keeps fragments for. */
  @Provide
  Arbitrary<List<Document>> histories() {
    return RandomXml.documents().list().ofMinSize(4).ofMaxSize(7);
  }

  /** The model itself: an independent parser finds the same items in the text. */
  @Property(tries = 300)
  void theModelIsTheContentOfTheText(@ForAll("documents") final Document document) {
    assertEquals(XmlContent.of(document.text()), document.content());
  }

  @Property(tries = 200)
  @Verifies("JAPI-318")
  @Verifies("JAPI-319")
  void aDocumentComesBackWithItsContent(@ForAll("documents") final Document document,
      @ForAll final VersioningType versioning) {
    withDatabase(versioning, database -> {
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        load(session, XmlShredder.createStringReader(document.text()));
        assertEquals(document.content(), XmlContent.of(session));
        assertDerivedValues(session);
        assertEquals(document.content(), XmlContent.of(written(session, 1)));
        assertEquals(document.content(), staged(session));
      }
    });
  }

  /**
   * Every revision keeps its own documents, also those whose pages are put together from fragments.
   */
  @Property(tries = 60)
  @Verifies("JAPI-318")
  @Verifies("JAPI-319")
  void everyRevisionKeepsItsContent(@ForAll("histories") final List<Document> documents,
      @ForAll final VersioningType versioning) {
    withDatabase(versioning, database -> {
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        load(session, XmlShredder.createStringReader("<r/>"));
        final List<List<String>> expected = new ArrayList<>();
        expected.add(List.of("element r {} [] []", "end"));
        for (final Document document : documents) {
          try (final XmlNodeTrx writer = session.beginNodeTrx()) {
            writer.moveToDocumentRoot();
            writer.moveToFirstChild();
            writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document.text()));
          }
          final List<String> items = new ArrayList<>(expected.getLast());
          items.addAll(1, document.content());
          expected.add(items);
        }
        for (int revision = 1; revision <= expected.size(); revision++) {
          assertEquals(expected.get(revision - 1), XmlContent.of(session, revision));
          assertEquals(expected.get(revision - 1), XmlContent.of(written(session, revision)));
        }
        assertDerivedValues(session);
      }
    });
  }

  @Property(tries = 150)
  @Verifies("JAPI-318")
  void thePiecesOfTheInputDoNotMatter(@ForAll("documents") final Document document,
      @ForAll @IntRange(min = 1, max = 9) final int piece) {
    withDatabase(VersioningType.SLIDING_SNAPSHOT, database -> {
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        load(session, inPieces(document.text(), piece));
        assertEquals(document.content(), XmlContent.of(session));
      }
    });
  }

  @Property(tries = 150)
  @Verifies("JAPI-318")
  void theOptionLeavesOutTheTextOfWhiteSpaceOnly(@ForAll("documents") final Document document) {
    withDatabase(VersioningType.FULL, database -> {
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        load(session, XmlShredder.dropWhitespaceOnlyText(XmlShredder.createStringReader(document.text())));
        assertEquals(document.content(true), XmlContent.of(session));
        assertDerivedValues(session);
      }
    });
  }

  @Property(tries = 100)
  @Verifies("JAPI-303")
  void aCopyHasTheContentOfItsSource(@ForAll("documents") final Document document,
      @ForAll("documents") final Document later, @ForAll final VersioningType versioning) {
    withDatabase(versioning, database -> {
      database.createResource(configuration("copy", versioning));
      try (final XmlResourceSession source = database.beginResourceSession(RESOURCE);
          final XmlResourceSession target = database.beginResourceSession("copy")) {
        load(source, XmlShredder.createStringReader(document.text()));
        try (final XmlNodeTrx writer = source.beginNodeTrx()) {
          clear(writer);
          writer.moveToDocumentRoot();
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(later.text()));
        }
        for (final int revision : new int[] {1, 2}) {
          try (final XmlNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx(revision);
              final XmlNodeTrx writer = target.beginNodeTrx()) {
            reader.moveToDocumentRoot();
            clear(writer);
            writer.moveToDocumentRoot();
            writer.copySubtreeAsFirstChild(reader);
            writer.commit();
          }
          assertEquals((revision == 1
              ? document
              : later).content(), XmlContent.of(target));
          assertDerivedValues(target);
        }
      }
    });
  }

  @Property(tries = 60)
  @Verifies("JAPI-318")
  void anImportStagesWhatALoadStores(@ForAll("documents") final Document document) {
    final Path directory = temporaryDirectory();
    try {
      final Path staged = directory.resolve("staged");
      new FMSEImport().shredder(XmlShredder.createStringReader(document.text()), staged);
      try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(staged);
          final XmlResourceSession session = database.beginResourceSession("shredded")) {
        assertEquals(document.content(), XmlContent.of(session));
      }
    } finally {
      remove(directory);
    }
  }

  /** An import of any document over any other one ends with what a load of the same text stores. */
  @Property(tries = 100)
  @Verifies("JAPI-310")
  @Verifies("JAPI-318")
  void anImportHoldsWhatALoadStores(@ForAll("histories") final List<Document> documents,
      @ForAll final VersioningType versioning, @ForAll final boolean drop) {
    withDatabase(versioning, database -> {
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        load(session, XmlShredder.createStringReader(documents.getFirst().text()));
        for (int i = 1; i < documents.size(); i++) {
          final XMLEventReader reader = XmlShredder.createStringReader(documents.get(i).text());
          assertEquals(i + 1, new FMSEImport().importNewVersion(session, drop
              ? XmlShredder.dropWhitespaceOnlyText(reader)
              : reader, null));
        }
        assertEquals(documents.getFirst().content(), XmlContent.of(session, 1));
        for (int i = 1; i < documents.size(); i++) {
          assertEquals(documents.get(i).content(drop), XmlContent.of(session, i + 1), "revision " + (i + 1));
        }
        assertDerivedValues(session);
      } catch (final IOException failure) {
        throw new UncheckedIOException(failure);
      }
    });
  }

  /** A damaged document is loaded with its content or refused whole, as any XML parser decides. */
  @Property(tries = 300)
  @Verifies("JAPI-318")
  void aDamagedDocumentStoresAllOrNothing(@ForAll("documents") final Document document,
      @ForAll @IntRange(min = 0, max = 999) final int place, @ForAll final boolean cut) {
    final String text = document.text();
    final int position = (int) ((long) text.length() * place / 1000);
    final String damaged = cut
        ? text.substring(0, position)
        : text.substring(0, position) + text.substring(position + 1);
    withDatabase(VersioningType.INCREMENTAL, database -> {
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        load(session, XmlShredder.createStringReader("<r> before </r>"));
        final Class<? extends RuntimeException> refusal = refusal(damaged);
        if (refusal == null) {
          try (final XmlNodeTrx writer = session.beginNodeTrx()) {
            clear(writer);
            writer.moveToDocumentRoot();
            writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(damaged));
          }
          assertEquals(XmlContent.of(damaged), XmlContent.of(session));
        } else {
          try (final XmlNodeTrx writer = session.beginNodeTrx()) {
            clear(writer);
            writer.moveToDocumentRoot();
            assertRefused(refusal, () -> writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(damaged)),
                damaged);
            writer.rollback();
          }
          assertEquals(1, session.getMostRecentRevisionNumber());
          assertEquals(XmlContent.of("<r> before </r>"), XmlContent.of(session));
        }
      }
    });
  }

  /** A fault before the root element is found when the document is opened. */
  private static void assertRefused(final Class<? extends RuntimeException> refusal, final Executable load,
      final String document) {
    final RuntimeException failure = assertThrows(RuntimeException.class, load, document);
    if (!(failure instanceof SirixException && refusal == SirixIOException.class)) {
      assertEquals(refusal, failure.getClass(), document);
    }
  }

  /** How a load refuses the text: null for a document that is well-formed, its names included. */
  private static @Nullable Class<? extends RuntimeException> refusal(final String text) {
    final AtomicBoolean names = new AtomicBoolean(true);
    try {
      final SAXParserFactory factory = SAXParserFactory.newInstance();
      factory.setNamespaceAware(true);
      factory.newSAXParser().parse(new InputSource(new StringReader(text)), new DefaultHandler() {
        @Override
        public void startElement(final String uri, final String local, final String name, final Attributes values) {
          // The parser takes <:a/> and :x="", which Namespaces in XML 1.0 forbids; the store does not.
          boolean valid = !name.startsWith(":");
          for (int i = 0; i < values.getLength(); i++) {
            valid &= !values.getQName(i).startsWith(":");
          }
          if (!valid) {
            names.set(false);
          }
        }
      });
    } catch (final SAXException _) {
      // Of two faults the first one counts, as in the load.
      return names.get()
          ? SirixIOException.class
          : IllegalArgumentException.class;
    } catch (final IOException | ParserConfigurationException failure) {
      throw new AssertionError(failure);
    }
    return names.get()
        ? null
        : IllegalArgumentException.class;
  }

  private static void load(final XmlResourceSession session, final XMLEventReader reader) {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(reader);
    }
  }

  private static void clear(final XmlNodeTrx writer) {
    writer.moveToDocumentRoot();
    while (writer.moveToFirstChild()) {
      writer.remove();
      writer.moveToDocumentRoot();
    }
  }

  private static String written(final XmlResourceSession session, final int revision) {
    final ByteArrayOutputStream text = new ByteArrayOutputStream();
    new XmlSerializer.XmlSerializerBuilder(session, text, revision).build().call();
    return text.toString(StandardCharsets.UTF_8);
  }

  /** The items of the head, read through the StAX events of the store into a second resource. */
  private static List<String> staged(final XmlResourceSession session) {
    final Path directory = temporaryDirectory();
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      reader.moveToDocumentRoot();
      final Path target = directory.resolve("staged");
      new FMSEImport().shredder(new StAXSerializer(reader), target);
      try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(target);
          final XmlResourceSession second = database.beginResourceSession("shredded")) {
        return XmlContent.of(second);
      }
    } finally {
      remove(directory);
    }
  }

  private static void assertDerivedValues(final XmlResourceSession session) {
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertStoredHashesEqualFullRehash(key -> reader.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1),
          "stored document");
      CountOracle.assertExact(reader, "stored document");
    }
  }

  private static XMLEventReader inPieces(final String document, final int piece) {
    final InputStream source = new ByteArrayInputStream(document.getBytes(StandardCharsets.UTF_8)) {
      @Override
      public synchronized int read(final byte[] target, final int offset, final int length) {
        return super.read(target, offset, Math.min(length, piece));
      }
    };
    final XMLInputFactory factory = XMLInputFactory.newInstance();
    factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
    try {
      return factory.createXMLEventReader(source, "UTF-8");
    } catch (final XMLStreamException failure) {
      throw new AssertionError(failure);
    }
  }

  @FunctionalInterface
  private interface DatabaseTest {
    void run(Database<XmlResourceSession> database);
  }

  private static ResourceConfiguration configuration(final String resource, final VersioningType versioning) {
    return ResourceConfiguration.newBuilder(resource)
                                .hashType(HashType.ROLLING)
                                .versioningApproach(versioning)
                                .maxNumberOfRevisionsToRestore(3)
                                .build();
  }

  private static void withDatabase(final VersioningType versioning, final DatabaseTest test) {
    final Path directory = temporaryDirectory();
    final Path path = directory.resolve("database");
    try {
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
      try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
        database.createResource(configuration(RESOURCE, versioning));
        test.run(database);
      }
    } finally {
      remove(directory);
    }
  }

  private static Path temporaryDirectory() {
    try {
      return Files.createTempDirectory("xml-content");
    } catch (final IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }

  private static void remove(final Path directory) {
    try (final Stream<Path> files = Files.walk(directory)) {
      for (final Path file : files.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(file);
      }
    } catch (final IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }
}
