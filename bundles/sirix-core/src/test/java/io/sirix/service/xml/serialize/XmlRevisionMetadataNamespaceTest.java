package io.sirix.service.xml.serialize;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.xml.ForwardingXmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.w3c.dom.Element;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static io.sirix.service.xml.serialize.XmlSerializationAssertions.assertElement;
import static io.sirix.service.xml.serialize.XmlSerializationAssertions.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

final class XmlRevisionMetadataNamespaceTest {
  private static final String URI = "https://sirix.io/rest";
  @TempDir
  Path directory;

  @ParameterizedTest
  @ValueSource(strings = {
      "<r previousRevision=\"external\" lastModifiedRevision=\"domain\" id=\"user\"/>",
      "<r xmlns:rest=\"urn:user\"><rest:c xmlns:rest1=\"urn:other\"><d xmlns:rest=\"https://sirix.io/rest\"/></rest:c></r>",
      "<r xmlns:rest=\"https://sirix.io/rest\"><c xmlns:rest=\"urn:user\"><d/></c><e/></r>",
      "<r xmlns:sdb=\"urn:user\"><c/></r>"})
  void fullMetadataPreservesStoredNamesAndBindings(final String input) throws Exception {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(input));
          writer.commit();
          writer.commit();
        }
        for (int mode = 0; mode < 3; mode++) {
          final var output = new ByteArrayOutputStream();
          final var builder = XmlSerializer.newBuilder(session, output, mode == 2 ? new int[] {1, 2} : new int[] {1});
          if (mode == 1) {
            builder.emitRESTful().emitRESTSequence();
          }
          builder.emitMetaData().build().call();
          final var document = parse(output.toString(StandardCharsets.UTF_8));
          final var roots = document.getElementsByTagName("r");
          assertEquals(mode == 2 ? 2 : 1, roots.getLength());
          for (int i = 0; i < roots.getLength(); i++) {
            final Element root = (Element) roots.item(i);
            assertElement(parse(input).getDocumentElement(), root, 3);
            assertMetadata(root);
          }
        }
        try (final var reader = session.beginNodeReadOnlyTrx(1)) {
          reader.moveToFirstChild();
          if (reader.hasFirstChild()) {
            reader.moveToFirstChild();
            final long key = reader.getNodeKey();
            final String plain = serialize(session, key, false);
            final String full = serialize(session, key, true);
            assertElement(parse(plain).getDocumentElement(), parse(full).getDocumentElement(), 3);
            assertMetadata(parse(full).getDocumentElement());
            assertEquals(key, reader.getNodeKey());
          }
        }
        final Element plain = parse(serialize(session, 0, false)).getDocumentElement();
        assertElement(parse(input).getDocumentElement(), plain, 0);
      }
    }
  }

  private static void assertMetadata(final Element element) {
    assertTrue(element.hasAttributeNS(URI, "id"));
    assertEquals("1", element.getAttributeNS(URI, "lastModifiedRevision"));
    assertEquals("-1", element.getAttributeNS(URI, "previousRevision"));
    for (var child = element.getFirstChild(); child != null; child = child.getNextSibling()) {
      if (child instanceof Element nested) {
        assertMetadata(nested);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"id", "lastModifiedRevision", "previousRevision"})
  void expandedNameConflictsAreRejectedInEveryEnvelope(final String local) throws Exception {
    final String input = "<r xmlns:p=\"" + URI + "\" p:" + local + "=\"stored\"/>";
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(input));
          writer.commit();
          writer.commit();
        }
        final String before = serialize(session, 0, false);
        for (int mode = 0; mode < 3; mode++) {
          final var builder = XmlSerializer.newBuilder(session, new ByteArrayOutputStream(),
              mode == 2 ? new int[] {1, 2} : new int[] {1});
          if (mode == 1) {
            builder.emitRESTful().emitRESTSequence();
          }
          final var serializer = builder.emitMetaData().build();
          final var error = assertThrows(IllegalStateException.class, serializer::call);
          assertTrue(error.getMessage().contains("conflicts with generated REST metadata"));
        }
        assertEquals(before, serialize(session, 0, false));
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"-2147483648,-2147483648", "-12,-12", "-2,-2", "-1,-1", "0,0", "1,1", "2147483647,2147483647"})
  void signedDecimalMetadataUsesExactXmlValues(final int value, final String expected) throws Exception {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r/>"));
          writer.commit();
        }
        try (final var reader = session.beginNodeReadOnlyTrx(1)) {
          final XmlNodeReadOnlyTrx values = new ForwardingXmlNodeReadOnlyTrx() {
            @Override
            public XmlNodeReadOnlyTrx nodeReadOnlyTrxDelegate() {
              return reader;
            }
            @Override
            public int getLastModifiedRevisionNumber() {
              return value;
            }
            @Override
            public int getPreviousRevisionNumber() {
              return value;
            }
            @Override
            public void close() {}
          };
          final var source = mock(XmlResourceSession.class);
          when(source.getMostRecentRevisionNumber()).thenReturn(1);
          when(source.beginNodeReadOnlyTrx(1)).thenReturn(values);
          final Element element = parse(serialize(source, 0, true)).getDocumentElement();
          assertEquals(expected, element.getAttributeNS(URI, "lastModifiedRevision"));
          assertEquals(expected, element.getAttributeNS(URI, "previousRevision"));
        }
      }
    }
  }

  private static String serialize(final XmlResourceSession session, final long key, final boolean metadata) {
    final var output = new ByteArrayOutputStream();
    final var builder = XmlSerializer.newBuilder(session, output, 1).startNodeKey(key);
    if (metadata) {
      builder.emitMetaData();
    }
    builder.build().call();
    return output.toString(StandardCharsets.UTF_8);
  }
}
