/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.name;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.hot.HOTInvariantValidator;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.io.StorageType;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The common prefix of the names decides nothing, so the routing nodes of a name index depend on
 * what follows it and not on how long it is (FMT-305).
 */
@Verifies("FMT-305")
class NameIndexPrefixLengthShapeTest {

  private static final int SECTIONS = 40;
  private static final int PER_SECTION = 250;

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest(name = "index created first: {0}")
  @ValueSource(booleans = {false, true})
  void aLongCommonPrefixAddsNoRoutingLevel(final boolean indexFirst) {
    final long shortPrefix = shape(40, indexFirst);
    final long longPrefix = shape(400, indexFirst);
    // Leaves hold the prefix once, so a long one can add a leaf and with it a node, but no level.
    assertEquals(shortPrefix >>> 32, longPrefix >>> 32, "levels of the tree");
    assertTrue((int) longPrefix <= 2 * (int) shortPrefix,
        "routing nodes: " + (int) longPrefix + " behind a long prefix, " + (int) shortPrefix + " behind a short one");
  }

  private long shape(final int prefix, final boolean indexFirst) {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < SECTIONS * PER_SECTION; i++) {
      json.append(i == 0
          ? "{\""
          : ",{\"")
          .append("p".repeat(prefix))
          .append((char) ('0' + i % SECTIONS / 10))
          .append((char) ('0' + i % SECTIONS % 10))
          .append("-the-constant-middle-part-of-each-name-")
          .append(Integer.toHexString(0x1000000 + i * 7919 % 0x1000000))
          .append("\":0}");
    }
    json.append(']');
    final IndexDef definition = IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON);
    final Path path = directory.resolve("prefix-" + prefix);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").storageType(StorageType.FILE_CHANNEL).build());
      try (final JsonResourceSession session = database.beginResourceSession("r");
          final JsonNodeTrx trx = session.beginNodeTrx()) {
        if (indexFirst) {
          session.getWtxIndexController(trx.getRevisionNumber()).createIndexes(Set.of(definition), trx);
        }
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
        if (!indexFirst) {
          trx.moveToDocumentRoot();
          session.getWtxIndexController(trx.getRevisionNumber()).createIndexes(Set.of(definition), trx);
        }
        final StorageEngineReader reader = trx.getStorageEngineReader();
        final long shape =
            walk(reader, HOTInvariantValidator.resolveRootRef(reader, IndexType.NAME, definition.getID()));
        assertTrue(shape >>> 32 > 0, "fixture: the index has routing nodes");
        trx.commit();
        return shape;
      }
    }
  }

  /** Levels of routing nodes in the upper half, their number in the lower half. */
  private static long walk(final StorageEngineReader reader, final PageReference reference) {
    final Page page = reader.loadHOTPage(reference);
    if (!(page instanceof HOTIndirectPage node)) {
      return 0;
    }
    long levels = 0;
    long nodes = 1;
    for (int child = 0; child < node.getNumChildren(); child++) {
      final long below = walk(reader, node.getChildReference(child));
      levels = Math.max(levels, below >>> 32);
      nodes += (int) below;
    }
    return levels + 1 << 32 | nodes;
  }
}
