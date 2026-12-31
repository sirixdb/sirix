package io.sirix.service.xml.content;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.xml.shredder.XmlLoadOptions;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.AfterFailureMode;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.EdgeCasesMode;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.statistics.Statistics;
import org.jspecify.annotations.Nullable;

import javax.xml.stream.XMLEventReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * JAPI-320 for random declarations: a load stores what an independent parser reports of the same
 * text, whatever form the text has, and refuses what that parser refuses. The SAX parser of the JDK
 * applies the declarations itself, in code that the load does not use for the content.
 */
final class XmlDocumentTypePropertyTest {

  @Provide
  Arbitrary<String> documents() {
    return RandomDeclarations.documents();
  }

  @Property(tries = 1_500, edgeCases = EdgeCasesMode.NONE, afterFailure = AfterFailureMode.SAMPLE_FIRST)
  @Verifies("JAPI-320")
  void theContentIsWhatAnIndependentParserReports(@ForAll("documents") final String document,
      @ForAll final VersioningType versioning) throws IOException {
    final List<String> expected = XmlContent.orNull(document);
    Statistics.label("outcome")
              .collect(expected == null
                  ? "refused"
                  : "loaded")
              .coverage(outcomes -> {
                outcomes.check("refused").percentage(share -> share > 20);
                outcomes.check("loaded").percentage(share -> share > 20);
              });
    final Path path = Files.createTempDirectory("declarations").resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
      try (final XmlResourceSession session = database.beginResourceSession("r");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        assertEquals(expected, loaded(writer, () -> XmlShredder.createStringReader(document)), document);
        for (final Charset encoding : List.of(StandardCharsets.UTF_8, StandardCharsets.UTF_16)) {
          final byte[] bytes = document.getBytes(encoding);
          assertEquals(expected, loaded(writer, () -> XmlShredder.createStreamReader(new ByteArrayInputStream(bytes))),
              encoding + " " + document);
        }
      }
    } finally {
      Databases.removeDatabase(path);
      Files.delete(path.getParent());
    }
  }

  /**
   * With the option a document is read as if what it names outside itself were empty: the same
   * document that names nothing there, read by an independent parser, has the same content.
   */
  @Property(tries = 1_000, edgeCases = EdgeCasesMode.NONE, afterFailure = AfterFailureMode.SAMPLE_FIRST)
  @Verifies("JAPI-320")
  void externalDefinitionsAreReadAsEmpty(@ForAll("documents") final String document,
      @ForAll("identifiers") final String identifier) throws IOException {
    final String declaration = "<!ENTITY % ex SYSTEM 'file:///no'>";
    final String naming = document.replace("<!DOCTYPE p [", "<!DOCTYPE p " + identifier + " [")
                                  .replace(declaration, declaration + "%ex;");
    final List<String> expected = XmlContent.orNull(document);
    final XmlLoadOptions options = XmlLoadOptions.DEFAULT.withIgnoreExternalDefinitions(true);
    final Path path = Files.createTempDirectory("definitions").resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final XmlResourceSession session = database.beginResourceSession("r");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        assertEquals(expected, loaded(writer, () -> XmlShredder.createStringReader(naming, options)), naming);
        for (final Charset encoding : List.of(StandardCharsets.UTF_8, StandardCharsets.UTF_16)) {
          final byte[] bytes = naming.getBytes(encoding);
          assertEquals(expected,
              loaded(writer, () -> XmlShredder.createStreamReader(new ByteArrayInputStream(bytes), options)),
              encoding + " " + naming);
        }
      }
    } finally {
      Databases.removeDatabase(path);
      Files.delete(path.getParent());
    }
  }

  @Provide
  Arbitrary<String> identifiers() {
    return Arbitraries.of("SYSTEM 'file:///no'", "SYSTEM \"it's ]>\"", "PUBLIC '-//p//EN' 'no.dtd'",
        "PUBLIC \"-//p'//EN\"\n\t\"<!DOCTYPE p SYSTEM 'x' [\"");
  }

  @FunctionalInterface
  private interface Source {
    XMLEventReader open();
  }

  /** The items of a load that is taken back, or null if the document is refused. */
  private static @Nullable List<String> loaded(final XmlNodeTrx writer, final Source source) {
    try {
      writer.moveToDocumentRoot();
      writer.insertSubtreeAsFirstChild(source.open(), XmlNodeTrx.Commit.No);
      writer.moveToDocumentRoot();
      return XmlContent.childrenOf(writer);
    } catch (final RuntimeException _) {
      return null;
    } finally {
      writer.rollback();
    }
  }
}
