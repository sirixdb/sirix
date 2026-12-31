/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.EnumSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * The setters of a node bound to page memory ask its owner for room and do not check that it has
 * one. So whatever a writer hands out for a change is unbound or knows its owner, for every node
 * kind, on a page that is new, complete or put together from fragments.
 */
final class WriterNodeOwnerTest {

  private static final String RESOURCE = "r";

  @TempDir
  Path directory;

  private static void assertOwned(final DataRecord record) {
    final FlyweightNode node = (FlyweightNode) record;
    if (node.isBound()) {
      assertNotNull(node.getOwnerPage(), record.getKind() + " " + record.getNodeKey());
    }
  }

  /** Asks twice in both ways: the first call may copy the record, the second finds the copy. */
  private static Set<NodeKind> prepareAll(final StorageEngineWriter writer, final long lastKey,
      final boolean backwards) {
    final Set<NodeKind> kinds = EnumSet.noneOf(NodeKind.class);
    for (int round = 0; round < 2; round++) {
      for (long i = 0; i <= lastKey; i++) {
        final long key = backwards
            ? lastKey - i
            : i;
        final DataRecord record = writer.prepareRecordForModification(key, IndexType.DOCUMENT, -1);
        assertEquals(key, record.getNodeKey());
        assertOwned(record);
        kinds.add((NodeKind) record.getKind());
        assertOwned(writer.prepareRecordForModificationDocument(key));
      }
    }
    return kinds;
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("every JSON node a writer changes knows its page")
  void jsonNodesHaveAnOwner(final VersioningType versioning) {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(
            "[{\"o\":{},\"a\":[],\"s\":\"t\",\"n\":1,\"b\":true,\"z\":null},[2,\"u\",false,null,{}]]"));
        final long last = wtx.getMaxNodeKey();
        for (int revision = 0; revision < 5; revision++) {
          // A change of one record leaves the others in the older fragments of the page.
          wtx.moveTo(1);
          wtx.insertNumberValueAsFirstChild(revision);
          for (long key = 1; key <= last; key++) {
            wtx.moveTo(key);
          }
          assertEquals(
              EnumSet.of(NodeKind.JSON_DOCUMENT, NodeKind.OBJECT, NodeKind.ARRAY, NodeKind.NUMBER_VALUE,
                  NodeKind.STRING_VALUE, NodeKind.BOOLEAN_VALUE, NodeKind.NULL_VALUE, NodeKind.OBJECT_NAMED_OBJECT,
                  NodeKind.OBJECT_NAMED_ARRAY, NodeKind.OBJECT_NAMED_STRING, NodeKind.OBJECT_NAMED_NUMBER,
                  NodeKind.OBJECT_NAMED_BOOLEAN, NodeKind.OBJECT_NAMED_NULL),
              prepareAll(wtx.getStorageEngineWriter(), last, revision % 2 == 1));
          wtx.commit();
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("every XML node a writer changes knows its page")
  void xmlNodesHaveAnOwner(final VersioningType versioning) {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).build());
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE);
          XmlNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(
            XmlShredder.createStringReader("<p:r xmlns:p='urn:p' i='1'>t<!--c--><?pi d?><e/></p:r>"));
        final long last = wtx.getMaxNodeKey();
        for (int revision = 0; revision < 5; revision++) {
          wtx.moveTo(1);
          wtx.insertCommentAsFirstChild("c" + revision);
          for (long key = 1; key <= last; key++) {
            wtx.moveTo(key);
          }
          assertEquals(
              EnumSet.of(NodeKind.XML_DOCUMENT, NodeKind.ELEMENT, NodeKind.ATTRIBUTE, NodeKind.NAMESPACE, NodeKind.TEXT,
                  NodeKind.COMMENT, NodeKind.PROCESSING_INSTRUCTION),
              prepareAll(wtx.getStorageEngineWriter(), last, revision % 2 == 1));
          wtx.commit();
        }
      }
    }
  }
}
