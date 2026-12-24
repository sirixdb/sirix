/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.brackit.query.atomic.Int32;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-303 for the indirect pages of HOT tries. A cached index root keeps them alive through its
 * swizzled references, so they are cached pages of their own and are charged, not hidden behind it.
 */
final class HOTIndirectPageCacheTest {

  private static final int NUMBERS = 40_000;
  private static final int REVISIONS = 6;

  @TempDir
  java.nio.file.Path directory;

  @BeforeEach
  void startWithoutCachedPages() {
    Databases.getGlobalBufferManager().clearAllCaches();
  }

  @AfterEach
  void leaveNoCachedPages() {
    Databases.getGlobalBufferManager().clearAllCaches();
  }

  @Test
  @Verifies("MEM-303")
  void everyParentPageACachedPageKeepsAliveIsACachedPageItself() {
    final java.nio.file.Path database = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (Database<JsonResourceSession> open = Databases.openJsonDatabase(database)) {
      open.createResource(ResourceConfiguration.newBuilder("numbers").build());
      try (JsonResourceSession session = open.beginResourceSession("numbers");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        indexNumbers(session, writer);
        Databases.getGlobalBufferManager().clearAllCaches();
        final int last = session.getMostRecentRevisionNumber();
        for (int revision = last - REVISIONS + 1; revision <= last; revision++) {
          assertEquals(16, lookups(session, revision), "point lookups that found their number");
        }
        final PageCache cache = (PageCache) Databases.getGlobalBufferManager().getPageCache();
        final Set<Page> cached = Collections.newSetFromMap(new IdentityHashMap<>());
        cached.addAll(cache.asMap().values());
        final Set<HOTIndirectPage> reachable = reachableIndirectPages(cached);
        assertFalse(reachable.isEmpty(), "the lookups must pass an indirect page of the index");
        assertTrue(cached.containsAll(reachable),
            () -> reachable.stream().filter(page -> !cached.contains(page)).count() + " of " + reachable.size()
                + " indirect pages are kept alive without being cached pages");
      }
    }
  }

  private static void indexNumbers(final JsonResourceSession session, final JsonNodeTrx writer) {
    final StringBuilder json = new StringBuilder("[0");
    for (int i = 1; i < NUMBERS; i++) {
      json.append(',').append(i);
    }
    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
        JsonNodeTrx.Commit.NO);
    final IndexDef definition = IndexDefs.createCASIdxDef(false, Type.INR,
        Set.of(Path.parse("/[]", PathParser.Type.JSON)), 0, IndexDef.DbType.JSON);
    session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(definition), writer);
    writer.commit();
    for (int i = 0; i < REVISIONS; i++) {
      assertTrue(writer.moveTo(NUMBERS / 2 + i * 1500L));
      writer.setNumberValue(NUMBERS + i);
      writer.commit();
    }
  }

  private static int lookups(final JsonResourceSession session, final int revision) {
    int found = 0;
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      final var controller = session.getRtxIndexController(revision);
      final IndexDef definition = controller.getIndexes().getIndexDef(0, IndexType.CAS);
      for (int i = 0; i < 16; i++) {
        final var matches =
            controller.openCASIndex(reader.getStorageEngineReader(), definition, controller.createCASFilter(
                Set.of("/[]"), new Int32(i * (NUMBERS / 40) + 3), SearchMode.EQUAL, new JsonPCRCollector(reader)));
        while (matches.hasNext()) {
          found += Math.toIntExact(matches.next().getNodeKeys().getLongCardinality());
        }
      }
    }
    return found;
  }

  private static Set<HOTIndirectPage> reachableIndirectPages(final Set<Page> cached) {
    final Set<HOTIndirectPage> reachable = Collections.newSetFromMap(new IdentityHashMap<>());
    final ArrayDeque<Page> pending = new ArrayDeque<>(cached);
    while (!pending.isEmpty()) {
      for (final PageReference reference : pending.poll().getReferences()) {
        if (reference != null && reference.getPage() instanceof HOTIndirectPage indirect && reachable.add(indirect)) {
          pending.add(indirect);
        }
      }
    }
    return reachable;
  }
}
