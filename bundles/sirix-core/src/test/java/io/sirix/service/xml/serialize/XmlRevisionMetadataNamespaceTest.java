package io.sirix.service.xml.serialize;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.xml.ForwardingXmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.w3c.dom.Element;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static io.sirix.service.xml.serialize.XmlSerializationAssertions.METADATA_URI;
import static io.sirix.service.xml.serialize.XmlSerializationAssertions.assertElement;
import static io.sirix.service.xml.serialize.XmlSerializationAssertions.assertMetadata;
import static io.sirix.service.xml.serialize.XmlSerializationAssertions.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

final class XmlRevisionMetadataNamespaceTest {
  @TempDir
  Path directory;

  @ParameterizedTest
  @ValueSource(strings = {"<r previousRevision=\"external\" lastModifiedRevision=\"domain\" id=\"user\"/>",
      "<r xmlns:rest=\"urn:user\"><rest:c xmlns:rest1=\"urn:other\"><d xmlns:rest=\"https://sirix.io/rest\"/></rest:c></r>",
      "<r xmlns:rest=\"https://sirix.io/rest\"><c xmlns:rest=\"urn:user\"><d/></c><e/></r>",
      "<r xmlns:sdb=\"urn:user\"><c/></r>",
      // "sFst" has the hash of "rest" and "tEb" the one of "sdb": the later of two such names owns
      // another key.
      "<r xmlns:sFst=\"https://sirix.io/rest\"><c xmlns:rest=\"urn:user\"><rest:d/></c></r>",
      "<r xmlns:sFst=\"https://sirix.io/rest\" xmlns:rest=\"urn:user\"><rest:c><d/></rest:c></r>",
      "<r xmlns:tEb=\"https://sirix.io/rest\" xmlns:sdb=\"urn:user\"><sdb:c><d/></sdb:c></r>",
      "<r xmlns:p=\"https://sirix.io/rest\" p:jE=\"user\"/>"})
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
          final var builder = XmlSerializer.newBuilder(session, output, mode == 2
              ? new int[] {1, 2}
              : new int[] {1});
          if (mode == 1) {
            builder.emitRESTful().emitRESTSequence();
          }
          builder.emitMetaData().build().call();
          final var document = parse(output.toString(StandardCharsets.UTF_8));
          final var roots = document.getElementsByTagName("r");
          assertEquals(mode == 2
              ? 2
              : 1, roots.getLength());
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

  @ParameterizedTest
  @ValueSource(strings = {"id", "lastModifiedRevision", "previousRevision"})
  void expandedNameConflictsAreRejectedInEveryEnvelope(final String local) throws Exception {
    final String input = "<r xmlns:p=\"" + METADATA_URI + "\" p:" + local + "=\"stored\"/>";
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
          final var builder = XmlSerializer.newBuilder(session, new ByteArrayOutputStream(), mode == 2
              ? new int[] {1, 2}
              : new int[] {1});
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

  /** "jE" has the hash of "id"; stored first, it owns the key that is the hash. */
  @Test
  @Verifies("TXN-921")
  void aConflictIsFoundBesideANameWithTheSameHash() {
    assertEquals("id".hashCode(), "jE".hashCode());
    final String input = "<r xmlns:p=\"" + METADATA_URI + "\" p:jE=\"first\" p:id=\"stored\"/>";
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(input));
          writer.commit();
        }
        final var serializer = XmlSerializer.newBuilder(session, new ByteArrayOutputStream(), 1).emitMetaData().build();
        assertThrows(IllegalStateException.class, serializer::call);
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"-2147483648,-2147483648", "-12,-12", "-2,-2", "-1,-1", "0,0", "1,1", "9,9", "10,10", "11,11", "-10,-10",
      "2147483647,2147483647"})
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
          assertEquals(expected, element.getAttributeNS(METADATA_URI, "lastModifiedRevision"));
          assertEquals(expected, element.getAttributeNS(METADATA_URI, "previousRevision"));
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {128, 256, 512})
  void namespaceFreeChainsUseLinearParentTraversal(final int depth) throws Exception {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          for (int i = 0; i < depth; i++) {
            writer.insertElementAsFirstChild(new QNm("n"));
          }
          writer.commit();
          writer.commit();
        }
        for (final int selectedRoot : new int[] {0, depth / 2}) {
          final int emittedDepth = selectedRoot == 0
              ? depth
              : depth - selectedRoot + 1;
          for (int mode = 0; mode < 4; mode++) {
            final long[] parents = {0};
            final long[] namespaceMoves = {0};
            final long[] attributeMoves = {0};
            final var source = mock(XmlResourceSession.class);
            when(source.getMostRecentRevisionNumber()).thenReturn(2);
            when(source.beginNodeReadOnlyTrx(anyInt())).thenAnswer(invocation -> {
              final int revision = invocation.getArgument(0);
              final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision);
              return new ForwardingXmlNodeReadOnlyTrx() {
                @Override
                public XmlNodeReadOnlyTrx nodeReadOnlyTrxDelegate() {
                  return reader;
                }

                @Override
                public boolean moveToNamespace(final int index) {
                  namespaceMoves[0]++;
                  return reader.moveToNamespace(index);
                }

                @Override
                public boolean moveToAttribute(final int index) {
                  attributeMoves[0]++;
                  return reader.moveToAttribute(index);
                }

                @Override
                public boolean moveToParent() {
                  parents[0]++;
                  return reader.moveToParent();
                }
              };
            });
            final var output = new ByteArrayOutputStream();
            final var builder = XmlSerializer.newBuilder(source, output, mode == 3
                ? new int[] {-1}
                : mode == 2
                    ? new int[] {1, 2}
                    : new int[] {1});
            builder.startNodeKey(selectedRoot);
            if (mode == 1) {
              builder.emitRESTful().emitRESTSequence();
            }
            builder.emitMetaData().build().call();
            final var factory = DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(true);
            factory.setAttribute("jdk.xml.maxElementDepth", Integer.toString(depth + 8));
            final var document = factory.newDocumentBuilder().parse(new ByteArrayInputStream(output.toByteArray()));
            final var nodes = document.getElementsByTagName("n");
            final int copies = mode == 3
                ? session.getMostRecentRevisionNumber()
                : mode == 2
                    ? 2
                    : 1;
            assertEquals(emittedDepth * copies, nodes.getLength());
            for (int i = 0; i < nodes.getLength(); i++) {
              final Element element = (Element) nodes.item(i);
              assertEquals(Integer.toString(i % emittedDepth + (selectedRoot == 0
                  ? 1
                  : selectedRoot)), element.getAttributeNS(METADATA_URI, "id"));
              assertEquals("1", element.getAttributeNS(METADATA_URI, "lastModifiedRevision"));
              assertEquals("-1", element.getAttributeNS(METADATA_URI, "previousRevision"));
              final String expectedPrefix = mode >= 2
                  ? "sdb"
                  : "rest";
              assertEquals(expectedPrefix, element.getAttributeNodeNS(METADATA_URI, "id").getPrefix());
              assertEquals(mode == 0 && i == 0, element.hasAttribute("xmlns:" + expectedPrefix),
                  "REST-222: descendants reuse the generated ancestor binding");
            }
            assertEquals(0, namespaceMoves[0], "No stored namespaces require namespace visits");
            assertEquals(0, attributeMoves[0], "No stored attributes require attribute visits");
            assertTrue(parents[0] <= (4L * depth + 16) * copies,
                "REST-222: entering/exiting a namespace-free chain traverses each edge a bounded number of times: "
                    + parents[0]);
          }
        }
      }
    }
  }

  @Test
  void truncatedAndSelfClosingElementsRestoreSiblingScope() throws Exception {
    final String input = "<r><a xmlns:rest=\"urn:a\"><hidden/></a>" + "<b xmlns:rest=\"urn:b\"><hidden/></b><c/></r>";
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(input));
          writer.commit();
        }
        for (final int limit : new int[] {3, 4}) {
          final var output = new ByteArrayOutputStream();
          XmlSerializer.newBuilder(session, output, 1).startNodeKey(1).maxLevel(limit).emitMetaData().build().call();
          final Element root = parse(output.toString(StandardCharsets.UTF_8)).getDocumentElement();
          assertMetadata(root);
          assertEquals("urn:a", ((Element) root.getElementsByTagName("a").item(0)).lookupNamespaceURI("rest"));
          assertEquals("urn:b", ((Element) root.getElementsByTagName("b").item(0)).lookupNamespaceURI("rest"));
          assertEquals(METADATA_URI, ((Element) root.getElementsByTagName("c").item(0)).lookupNamespaceURI("rest"));
          assertFalse(((Element) root.getElementsByTagName("c").item(0)).hasAttribute("xmlns:rest"),
              "REST-222: leaving a shadowing sibling must restore the generated parent binding");
        }
      }
    }
  }

  // REST-222 preserves the existing ID-only wire modes without adding revision attributes.
  @Test
  void idOnlyOutputKeepsItsLegacyEnvelopeAndNamespace() throws Exception {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><c/></r>"));
          writer.commit();
          writer.commit();
        }
        for (int mode = 0; mode < 3; mode++) {
          final var output = new ByteArrayOutputStream();
          final var builder = XmlSerializer.newBuilder(session, output, mode == 2
              ? new int[] {1, 2}
              : new int[] {1}).emitIDs();
          if (mode == 1) {
            builder.emitRESTful().emitRESTSequence();
          }
          builder.build().call();
          final var roots = parse(output.toString(StandardCharsets.UTF_8)).getElementsByTagName("r");
          assertEquals(mode == 2
              ? 2
              : 1, roots.getLength());
          for (int i = 0; i < roots.getLength(); i++) {
            final Element root = (Element) roots.item(i);
            final Element child = (Element) root.getElementsByTagName("c").item(0);
            for (final Element element : new Element[] {root, child}) {
              assertEquals(element == root
                  ? "1"
                  : "2",
                  element.getAttributeNS(mode == 0
                      ? null
                      : METADATA_URI, "id"));
              assertEquals(1, element.getAttributes().getLength());
            }
          }
        }
      }
    }
  }

  // REST-222: inherited scope belongs to the selected revision, not the previous serialization.
  @Test
  void inheritedBindingsAreResetBetweenRevisions() throws Exception {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        final long child;
        final int before;
        final int after;
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r xmlns:sdb=\"urn:user\"><c/></r>"));
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          final long root = writer.getNodeKey();
          writer.moveToFirstChild();
          child = writer.getNodeKey();
          before = writer.getRevisionNumber();
          writer.commit();
          writer.moveTo(root);
          writer.moveToNamespace(0);
          writer.setName(new QNm(METADATA_URI, "sdb", ""));
          after = writer.getRevisionNumber();
          writer.commit();
        }
        final var output = new ByteArrayOutputStream();
        XmlSerializer.newBuilder(session, output, before, after).startNodeKey(child).emitMetaData().build().call();
        final var children = parse(output.toString(StandardCharsets.UTF_8)).getElementsByTagName("c");
        assertEquals(2, children.getLength());
        assertEquals("rest1", ((Element) children.item(0)).getAttributeNodeNS(METADATA_URI, "id").getPrefix());
        assertEquals("sdb", ((Element) children.item(1)).getAttributeNodeNS(METADATA_URI, "id").getPrefix());
      }
    }
  }

  // REST-222: every addressed non-element carries its stored pair on the item envelope.
  @Test
  void addressedLeavesCarryMetadataWithAndWithoutSequence() throws Exception {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(
              XmlShredder.createStringReader("<r xmlns:p=\"urn:user\" a=\"value\">text<!--comment--><?pi data?></r>"));
          writer.commit();
          writer.commit();
        }
        final long[] keys = new long[5];
        try (final var reader = session.beginNodeReadOnlyTrx(1)) {
          reader.moveToFirstChild();
          final long root = reader.getNodeKey();
          reader.moveToAttribute(0);
          keys[0] = reader.getNodeKey();
          reader.moveTo(root);
          reader.moveToNamespace(0);
          keys[1] = reader.getNodeKey();
          reader.moveTo(root);
          reader.moveToFirstChild();
          for (int i = 2; i < keys.length; i++) {
            keys[i] = reader.getNodeKey();
            reader.moveToRightSibling();
          }
        }
        for (final long key : keys) {
          for (final boolean sequence : new boolean[] {false, true}) {
            for (final int[] revisions : new int[][] {{1}, {1, 2}, {-1}}) {
              final var output = new ByteArrayOutputStream();
              final var builder =
                  XmlSerializer.newBuilder(session, output, revisions).startNodeKey(key).emitRESTful().emitMetaData();
              if (sequence) {
                builder.emitRESTSequence();
              }
              builder.build().call();
              // Multiple sibling items require the sequence wrapper to form a document.
              final String xml = output.toString(StandardCharsets.UTF_8);
              final var document = parse(sequence
                  ? xml
                  : "<wrapper>" + xml + "</wrapper>");
              final var items = document.getElementsByTagNameNS(METADATA_URI, "item");
              assertEquals(revisions[0] == -1
                  ? session.getMostRecentRevisionNumber()
                  : revisions.length, items.getLength());
              for (int i = 0; i < items.getLength(); i++) {
                final Element item = (Element) items.item(i);
                assertEquals("1", item.getAttributeNS(METADATA_URI, "lastModifiedRevision"));
                assertEquals("-1", item.getAttributeNS(METADATA_URI, "previousRevision"));
              }
            }
          }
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
