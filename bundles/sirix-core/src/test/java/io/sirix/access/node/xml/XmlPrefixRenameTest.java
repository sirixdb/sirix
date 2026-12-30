package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Movement;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.index.IndexType;
import io.sirix.index.path.summary.PathSummaryOracle;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;

import static io.sirix.access.trx.node.RollingHashOracle.assertStoredHashesEqualFullRehash;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-310: a name that differs in its prefix alone is another name, and a rename stores it. */
@Verifies("JAPI-310")
final class XmlPrefixRenameTest {

  private static final String RESOURCE = "resource";

  @TempDir
  private Path directory;

  private enum Named {
    ELEMENT, ATTRIBUTE, NAMESPACE
  }

  @ParameterizedTest
  @EnumSource(Named.class)
  void aRenameOfThePrefixAloneIsStored(final Named named) {
    final Path file = directory.resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    try (final var database = Databases.openXmlDatabase(file)) {
      database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).hashType(HashType.ROLLING).buildPathSummary(true).build());
      try (final var session = database.beginResourceSession(RESOURCE); final var writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("root"));
        final long element = insertElement(writer, true);
        writer.moveTo(element);
        insertElement(writer, false);
        writer.commit();

        final long key = moveTo(writer, element, named);
        final QNm old = writer.getName();
        writer.setName(new QNm(old.getNamespaceURI(), "q", old.getLocalName()));
        assertEquals("q", writer.getName().getPrefix());
        writer.commit();

        assertPrefix(session.beginNodeReadOnlyTrx(1), key, "p");
        assertPrefix(session.beginNodeReadOnlyTrx(2), key, "q");
        try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(2);
            final PathSummaryReader summary = session.openPathSummary(2)) {
          PathSummaryOracle.assertConsistent(reader, summary, session.getResourceConfig().storeChildCount(),
              "after the rename");
          assertStoredHashesEqualFullRehash(
              nodeKey -> reader.getStorageEngineReader().getRecord(nodeKey, IndexType.DOCUMENT, -1),
              "after the rename");
        }
      }
    }
  }

  private static long insertElement(final XmlNodeTrx writer, final boolean first) {
    final QNm name = new QNm("urn:a", "p", "a");
    if (first) {
      writer.insertElementAsFirstChild(name);
    } else {
      writer.insertElementAsRightSibling(name);
    }
    writer.insertNamespace(new QNm("urn:a", "p", ""), Movement.TOPARENT);
    writer.insertAttribute(new QNm("urn:a", "p", "x"), "1", Movement.TOPARENT);
    return writer.getNodeKey();
  }

  private static long moveTo(final XmlNodeTrx writer, final long element, final Named named) {
    assertTrue(writer.moveTo(element));
    switch (named) {
      case ELEMENT -> {
        // The writer is on the element already.
      }
      case ATTRIBUTE -> assertTrue(writer.moveToAttribute(0));
      case NAMESPACE -> assertTrue(writer.moveToNamespace(0));
    }
    return writer.getNodeKey();
  }

  private static void assertPrefix(final XmlNodeReadOnlyTrx reader, final long key, final String prefix) {
    try (reader) {
      assertTrue(reader.moveTo(key));
      assertEquals(prefix, reader.getName().getPrefix(), "revision " + reader.getRevisionNumber());
    }
  }
}
