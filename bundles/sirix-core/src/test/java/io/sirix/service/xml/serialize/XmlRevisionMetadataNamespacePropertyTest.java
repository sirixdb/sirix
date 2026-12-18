package io.sirix.service.xml.serialize;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.service.xml.shredder.XmlShredder;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.GenerationMode;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.w3c.dom.Element;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;

import static io.sirix.service.xml.serialize.XmlSerializationAssertions.ENCODED_VALUES;
import static io.sirix.service.xml.serialize.XmlSerializationAssertions.assertElement;
import static io.sirix.service.xml.serialize.XmlSerializationAssertions.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** REST-222. Only an exact expanded name conflicts with generated XML metadata. */
final class XmlRevisionMetadataNamespacePropertyTest {
  private static final String URI = "https://sirix.io/rest";

  @Provide
  Arbitrary<String> localNames() {
    return Arbitraries.of("id", "lastModifiedRevision", "previousRevision");
  }

  @Provide
  Arbitrary<String> prefixes() {
    return Arbitraries.of("rest", "sdb", "rest1", "p");
  }

  @Provide
  Arbitrary<String> documents() {
    final var names = localNames().list().uniqueElements().ofMinSize(1).ofMaxSize(3);
    return Combinators.combine(prefixes(), names, Arbitraries.of(ENCODED_VALUES)).as(this::document);
  }

  private String document(final String prefix, final List<String> names, final String value) {
    final var attributes = new StringBuilder();
    for (final String local : names) {
      attributes.append(' ').append(local).append("=\"plain-").append(local).append("\" ");
      attributes.append(prefix).append(':').append(local).append("=\"").append(value).append('"');
    }
    // Shadow the user prefix with the metadata URI, then reuse the inherited user binding.
    return "<root xmlns:" + prefix + "=\"urn:user\"" + attributes + "><child xmlns:" + prefix + "=\"" + URI + "\" "
        + prefix + ":label=\"stored\"/><sibling" + attributes + "/></root>";
  }

  @Property(tries = 24)
  void otherExpandedNamesRoundTrip(@ForAll("documents") final String input) throws Exception {
    final var expected = parse(input).getDocumentElement();
    checkAllModes(input, (serializer, output, copies) -> {
      serializer.call();
      final var roots = parse(output.toString(StandardCharsets.UTF_8)).getElementsByTagName("root");
      assertEquals(copies, roots.getLength());
      for (int i = 0; i < copies; i++) {
        final var root = (Element) roots.item(i);
        assertElement(expected, root, 3);
        assertMetadata(root);
      }
    });
  }

  private static void assertMetadata(final Element element) {
    assertTrue(Long.parseLong(element.getAttributeNS(URI, "id")) > 0);
    assertEquals("1", element.getAttributeNS(URI, "lastModifiedRevision"));
    assertEquals("-1", element.getAttributeNS(URI, "previousRevision"));
    for (var child = element.getFirstChild(); child != null; child = child.getNextSibling()) {
      if (child instanceof Element nested) {
        assertMetadata(nested);
      }
    }
  }

  @Property(tries = 24, generation = GenerationMode.EXHAUSTIVE)
  void exactCollisionsFailBeforeTheStartTag(@ForAll("localNames") final String local,
      @ForAll("prefixes") final String prefix, @ForAll final boolean inherited) throws Exception {
    final String binding = " xmlns:" + prefix + "=\"" + URI + "\"";
    final String attributes = " " + local + "=\"safe\" " + prefix + ":" + local + "=\"conflict\"";
    final String input = inherited
        ? "<root" + binding + "><conflict" + attributes + "/></root>"
        : "<conflict" + binding + attributes + "/>";
    checkAllModes(input, (serializer, output, copies) -> {
      final var error = assertThrows(IllegalStateException.class, serializer::call);
      assertEquals("Stored attribute conflicts with generated REST metadata: " + local, error.getMessage());
      assertFalse(output.toString(StandardCharsets.UTF_8).contains("<conflict"));
    });
  }

  @FunctionalInterface
  private interface Check {
    void verify(XmlSerializer serializer, ByteArrayOutputStream output, int copies) throws Exception;
  }

  private enum Mode {
    SINGLE, REST, MULTI
  }

  private static void checkAllModes(final String input, final Check check) throws Exception {
    final var base = Files.createTempDirectory("xml-metadata");
    final var path = base.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(input));
          writer.commit();
        }
        for (final var mode : Mode.values()) {
          final var output = new ByteArrayOutputStream();
          final var builder = switch (mode) {
            case SINGLE -> XmlSerializer.newBuilder(session, output, 1);
            case REST -> XmlSerializer.newBuilder(session, output, 1).emitRESTful().emitRESTSequence();
            case MULTI -> XmlSerializer.newBuilder(session, output, 1, 2);
          };
          check.verify(builder.emitMetaData().build(), output, mode == Mode.MULTI
              ? 2
              : 1);
        }
      }
    } finally {
      Databases.removeDatabase(path);
      Files.delete(base);
    }
  }
}
