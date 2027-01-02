/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.name;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A renamed node counts for its new name and for its old one no longer (FMT-502). */
@Verifies("FMT-502")
final class RenamedNameCountsTest {

  @TempDir
  Path directory;

  private static List<Long> counts(final XmlResourceSession session, final int revision, final List<String> names) {
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      assertTrue(reader.moveToFirstChild());
      return names.stream()
                  .map(name -> reader.getNameCount(name, name.startsWith("urn:")
                      ? NodeKind.NAMESPACE
                      : NodeKind.ELEMENT))
                  .toList();
    }
  }

  @Test
  void eachPartOfAnXmlNameIsCounted() {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final XmlResourceSession session = database.beginResourceSession("data")) {
        try (final XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(
              XmlShredder.createStringReader("<r xmlns:p=\"urn:1\" xmlns:q=\"urn:2\"><p:a/><p:a/></r>"),
              XmlNodeTrx.Commit.No);
          writer.commit();
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.moveToFirstChild();
          writer.setName(new QNm("urn:2", "q", "b"));
          writer.commit();
          assertTrue(writer.moveToRightSibling());
          writer.setName(new QNm("urn:2", "q", "b"));
          writer.commit();
        }
        // The declarations use the namespaces once each.
        final List<String> names = List.of("a", "p", "urn:1", "b", "q", "urn:2");
        assertEquals(List.of(2L, 2L, 3L, 0L, 0L, 1L), counts(session, 1, names));
        assertEquals(List.of(1L, 1L, 2L, 1L, 1L, 2L), counts(session, 2, names));
        assertEquals(List.of(0L, 0L, 1L, 2L, 2L, 3L), counts(session, 3, names));
      }
    }
  }

  private static List<Long> counts(final JsonResourceSession session, final int revision) {
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      final StorageEngineReader names = reader.getStorageEngineReader();
      final NodeKind fields = NodeKind.OBJECT_NAMED_OBJECT;
      return List.of(names.getNameCount(names.keyForName("a", fields), fields),
          names.getNameCount(names.keyForName("b", fields), fields));
    }
  }

  @Test
  void aFieldNameIsCounted() {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data").build());
      try (final JsonResourceSession session = database.beginResourceSession("data")) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"a\":1},{\"a\":2}]"),
              JsonNodeTrx.Commit.NO);
          writer.commit();
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.moveToFirstChild();
          final long first = writer.getNodeKey();
          writer.moveToFirstChild();
          writer.setObjectKeyName("b");
          writer.commit();
          writer.moveTo(first);
          assertTrue(writer.moveToRightSibling());
          writer.moveToFirstChild();
          writer.setObjectKeyName("b");
          writer.commit();
        }
        assertEquals(List.of(2L, 0L), counts(session, 1));
        assertEquals(List.of(1L, 1L), counts(session, 2));
        assertEquals(List.of(0L, 2L), counts(session, 3));
      }
    }
  }
}
