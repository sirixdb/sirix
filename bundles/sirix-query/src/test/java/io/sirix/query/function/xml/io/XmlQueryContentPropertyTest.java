package io.sirix.query.function.xml.io;

import io.brackit.query.Query;
import io.sirix.access.Databases;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixStringSerializer;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.service.xml.content.RandomXml;
import io.sirix.service.xml.content.RandomXml.Document;
import io.sirix.service.xml.content.RandomXml.Element;
import io.sirix.service.xml.content.RandomXml.Node;
import io.sirix.service.xml.content.RandomXml.Text;
import io.sirix.service.xml.content.XmlContent;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** JAPI-318 and JAPI-319 for random documents that go through the query functions. */
class XmlQueryContentPropertyTest {

  @Provide
  Arbitrary<Document> documents() {
    return RandomXml.documents();
  }

  @Property(tries = 60)
  @Verifies("JAPI-318")
  @Verifies("JAPI-319")
  void aDocumentKeepsItsContentOnEveryWay(@ForAll("documents") final Document document,
      @ForAll("documents") final Document other) {
    final Path directory = temporaryDirectory();
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory.resolve("stores")).build()) {
      final String source = source(directory.resolve("given.xml"), document);
      final String second = source(directory.resolve("other.xml"), other);
      run(store, "xn:load('db','r','" + source + "')");
      run(store, "xn:load('db','added','" + second + "')");
      run(store, "xn:load('db','dropped','" + source + "',{'dropWhitespaceOnlyText':true()})");
      run(store, "xn:store('db','copy',xn:doc('db','r'))");
      assertEquals(document.content(), XmlContent.of(run(store, "xn:doc('db','r')")));
      assertEquals(document.content(), stored(directory, "r"));
      assertEquals(other.content(), stored(directory, "added"));
      assertEquals(document.content(true), stored(directory, "dropped"));
      assertEquals(document.content(), stored(directory, "copy"));

      run(store, "xn:replace-resource-from('db','added','" + source + "')");
      run(store, "xn:replace-resource('db','copy',xn:doc('db','dropped'))");
      assertEquals(document.content(), stored(directory, "added"));
      assertEquals(document.content(true), stored(directory, "copy"));
    } finally {
      remove(directory);
    }
  }

  /**
   * Documents of elements and texts: an import does not yet insert a comment or an instruction behind
   * another child, whatever the white space (docs/XML_FIDELITY.md).
   */
  @Provide
  Arbitrary<Document> importable() {
    return RandomXml.documents()
                    .map(any -> new Document(List.of(), elementsAndTexts(any.root()), List.of(), any.space()));
  }

  private static Element elementsAndTexts(final Element element) {
    final List<Node> children = new ArrayList<>();
    for (final Node child : element.children()) {
      if (child instanceof final Element inner) {
        children.add(elementsAndTexts(inner));
      } else if (child instanceof Text) {
        children.add(child);
      }
    }
    return new Element(element.prefix(), element.local(), element.bindings(), element.attributes(), element.space(),
        children, false);
  }

  /**
   * An import of a document over the same one without its indentation ends where a load of it does.
   */
  @Property(tries = 100)
  @Verifies("JAPI-318")
  void anImportBringsTheWhiteSpaceThatALoadKeeps(@ForAll("importable") final Document document) {
    final Path directory = temporaryDirectory();
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory.resolve("stores")).build()) {
      final Path given = directory.resolve("given.xml");
      run(store, "xn:load('db','r','" + source(given, document) + "',{'dropWhitespaceOnlyText':true()})");
      assertEquals(document.content(true), stored(directory, "r"));
      run(store, "xn:import('db','r','" + given + "')");
      assertEquals(document.content(), stored(directory, "r"));
    } finally {
      remove(directory);
    }
  }

  private static String source(final Path file, final Document document) {
    try {
      return Files.write(file, document.text().getBytes(StandardCharsets.UTF_8)).toUri().toString();
    } catch (final IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }

  private static List<String> stored(final Path directory, final String resource) {
    try (final var database = Databases.openXmlDatabase(directory.resolve("stores").resolve("db"));
        final XmlResourceSession session = database.beginResourceSession(resource)) {
      return XmlContent.of(session);
    }
  }

  private static String run(final BasicXmlDBStore store, final String query) {
    try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      final StringWriter text = new StringWriter();
      new SirixStringSerializer(new PrintWriter(text)).serialize(new Query(chain, query).evaluate(context));
      return text.toString();
    }
  }

  private static Path temporaryDirectory() {
    try {
      return Files.createTempDirectory("xml-query-content");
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
