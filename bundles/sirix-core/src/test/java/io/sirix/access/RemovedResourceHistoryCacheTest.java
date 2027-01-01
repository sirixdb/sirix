/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.InterceptingProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The process keeps who wrote each revision and when, so that a history is read from the files
 * once. What it keeps of a removed resource goes; what it keeps of the resources beside it stays.
 */
@Isolated("counts the storage reads of the process")
final class RemovedResourceHistoryCacheTest {

  private static final int REVISIONS = 3;

  private final AtomicInteger reads = new AtomicInteger();

  @AfterEach
  void tearDown() throws ReflectiveOperationException {
    InterceptingProvider.uninstall(StorageType.FILE_CHANNEL);
    Databases.clearGlobalCaches();
  }

  @Test
  void onlyTheHistoryOfTheRemovedResourceIsForgotten(@TempDir final Path root) throws Exception {
    InterceptingProvider.install(StorageType.FILE_CHANNEL, (method, _, result) -> {
      if (method.getName().startsWith("read")) {
        reads.incrementAndGet();
      }
      return result;
    }, (_, _, result) -> result);
    final Path store = root.toRealPath().resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final var database = Databases.openJsonDatabase(store)) {
      for (final String name : List.of("removed", "kept")) {
        database.createResource(ResourceConfiguration.newBuilder(name).storageType(StorageType.FILE_CHANNEL).build());
      }
      try (final var removed = database.beginResourceSession("removed");
          final var kept = database.beginResourceSession("kept")) {
        commitRevisions(removed);
        commitRevisions(kept);
        assertTrue(readsForHistory(removed) > 0);
        assertTrue(readsForHistory(kept) > 0);
        assertEquals(0, readsForHistory(removed));
        assertEquals(0, readsForHistory(kept));

        final ResourceConfiguration gone = removed.getResourceConfig();
        AbstractResourceSession.invalidateRevisionInfoCache(gone.getDatabaseId(), gone.getCacheIdentity());

        assertEquals(0, readsForHistory(kept), "a neighbour does not read its history again");
        assertTrue(readsForHistory(removed) > 0, "nothing of the removed resource is left");
      }
    }
  }

  private static void commitRevisions(final JsonResourceSession session) {
    try (final var writer = session.beginNodeTrx()) {
      writer.insertArrayAsFirstChild();
      writer.commit();
      for (int revision = 2; revision <= REVISIONS; revision++) {
        FaultedStore.insert(writer, revision);
        writer.commit();
      }
    }
  }

  private int readsForHistory(final JsonResourceSession session) {
    // Without the pages in memory, only the remembered history needs no file.
    Databases.getGlobalBufferManager().clearAllCaches();
    reads.set(0);
    assertEquals(REVISIONS, session.getHistory().size());
    return reads.get();
  }
}
