/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.io.StorageType;
import io.sirix.page.PageReference;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * A routing node of an index is read from the file once for each reference, however many descents
 * pass it.
 */
final class HOTIndirectPageReuseTest {

  private static final String RESOURCE = "r";
  private static final int NAMES = 2_000;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  @DisplayName("a second descent finds the routing nodes of the first one")
  void aRoutingNodeIsReadOnce() {
    final Path path = directory.resolve("database");
    final IndexDef names = IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON);
    final StringBuilder json = new StringBuilder("{");
    for (int i = 0; i < NAMES; i++) {
      json.append(i == 0
          ? "\"name "
          : ",\"name ").append(i).append("\":").append(i);
    }
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append('}').toString()),
            JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(names), writer);
        writer.commit();
      }
      Databases.clearGlobalCaches();
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
        final StorageEngineReader reader = transaction.getStorageEngineReader();
        final PageReference root = HOTInvariantValidator.resolveRootRef(reader, IndexType.NAME, names.getID());
        final HOTIndirectPage node = assertInstanceOf(HOTIndirectPage.class, reader.loadHOTPage(root));
        assertSame(node, reader.loadHOTPage(root));
      }
    }
  }
}
