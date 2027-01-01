/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.InternalNodeTrx;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.redblacktree.keyvalue.CASValue;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-711: a new index is handed to the transaction in parts, and a build that fails leaves
 * nothing.
 */
@Isolated("counts the frames of the whole process")
@Verifies("TXN-711")
final class BulkBuildInPartsTest {

  private static final int ENTRIES = 40_000;
  private static final int BOUND = 16;

  /** Children of nodes that are not complete: 32 for each of the index's levels. */
  private static final int OPEN_NODES = 2 * 32;

  @TempDir
  Path directory;

  private int parts;
  private long mostFrameBytes;

  @AfterEach
  void reset() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
    Databases.clearGlobalCaches();
  }

  private interface Work {
    void on(JsonNodeTrx wtx);
  }

  private void write(final Work work) {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r"); final var wtx = session.beginNodeTrx()) {
        work.on(wtx);
      }
    }
  }

  private static HOTIndexWriter<CASValue> index(final JsonNodeTrx wtx) {
    return HOTIndexWriter.create(wtx.getStorageEngineWriter(), CASKeySerializer.INSTANCE, IndexType.CAS, 0);
  }

  private static CASValue key(final int entry) {
    return new CASValue(new Str("value-" + entry), Type.STR, 1);
  }

  private static HOTBulkIndexLoader<CASValue> filledLoader(final JsonNodeTrx wtx) {
    final HOTBulkIndexLoader<CASValue> loader = index(wtx).createBulkLoader();
    for (int entry = 0; entry < ENTRIES; entry++) {
      loader.add(key(entry), entry);
    }
    return loader;
  }

  private static void assertHasEveryEntry(final JsonNodeTrx wtx) {
    final HOTIndexWriter<CASValue> index = index(wtx);
    for (int entry = 0; entry < ENTRIES; entry += 7) {
      final var nodes = index.get(key(entry), SearchMode.EQUAL);
      assertNotNull(nodes, "entry " + entry);
      assertArrayEquals(new long[] {entry}, nodes.toSortedArray());
    }
  }

  @Test
  @DisplayName("the build asks after each part, and never holds more leaves than the bound and the open nodes")
  void theLeavesAreHandedOverWhileTheIndexIsBuilt() {
    StorageEpochTestSupport.setPlainTransactionBound(BOUND);
    write(wtx -> {
      final HOTBulkIndexLoader<CASValue> loader = filledLoader(wtx);
      final long before = FrameSlotAllocator.getInstance().getActiveMemoryBytes();
      loader.flush(() -> {
        parts++;
        mostFrameBytes = Math.max(mostFrameBytes, FrameSlotAllocator.getInstance().getActiveMemoryBytes() - before);
        ((InternalNodeTrx<?>) wtx).flushChangedPagesInOperationIfDue();
      });

      final long leaves = mostFrameBytes / HOTLeafPage.DEFAULT_SIZE;
      assertTrue(parts > 4, "the index has several nodes: " + parts);
      assertTrue(leaves <= BOUND + OPEN_NODES, "leaves in memory: " + leaves);
      assertHasEveryEntry(wtx);
      wtx.commit();
      assertHasEveryEntry(wtx);
    });
  }

  @Test
  @DisplayName("a build that fails between two parts cannot be committed, and works after a rollback")
  void aBuildThatFailsInTheMiddleCannotBeCommitted() {
    write(wtx -> {
      final HOTBulkIndexLoader<CASValue> loader = filledLoader(wtx);
      final long before = FrameSlotAllocator.getInstance().getActiveMemoryBytes();
      final IllegalStateException failure = new IllegalStateException("in the middle");
      assertEquals(failure, assertThrows(IllegalStateException.class, () -> loader.flush(() -> {
        if (++parts == 3) {
          throw failure;
        }
      })));

      assertThrows(RuntimeException.class, wtx::commit, "half an index cannot be committed");
      wtx.rollback();
      assertTrue(FrameSlotAllocator.getInstance().getActiveMemoryBytes() <= before, "every leaf is given back");
      filledLoader(wtx).flush();
      assertHasEveryEntry(wtx);
      wtx.commit();
      assertHasEveryEntry(wtx);
    });
  }
}
