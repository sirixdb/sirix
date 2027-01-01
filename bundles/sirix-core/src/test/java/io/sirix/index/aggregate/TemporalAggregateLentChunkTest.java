/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.aggregate;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Change;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Lane;
import io.sirix.spec.Verifies;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

/**
 * FMT-605: the page store lends the first chunk of a part where its leaf holds it, and says
 * afterwards whether the leaf still held it. A lent chunk is one chunk read, like a copied one.
 */
@Isolated("clears the page caches of the process and reads a counter of it")
final class TemporalAggregateLentChunkTest {
  @TempDir
  Path directory;

  @Test
  @Verifies("FMT-605")
  void aChunkIsLentUntilItsLeafIsGone() {
    final List<Lane> lanes = List.of(new Lane(true, true));
    final byte[] part =
        TemporalAggregatePartImage.of(8, lanes, List.of(new Change(10, 20, List.of(7L), 1)), true).encode();
    final Path path = directory.resolve("lent");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("index").build());
      try (final JsonResourceSession session = database.beginResourceSession("index")) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          try (final TemporalAggregateStorage storage =
              new TemporalAggregateStorage(writer.getStorageEngineWriter(), 0)) {
            storage.putPart(5, part);
          }
          writer.commit();
        }
        try (final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx();
            final var storage = new TemporalAggregateStorage.Reader(transaction.getStorageEngineReader(), 0)) {
          final var chunks = assertInstanceOf(TemporalAggregateParts.LendingStore.class, storage.parts());
          final long read = storage.nodesRead();
          final long counted = TemporalAggregateStorage.partChunksRead();
          assertLends(chunks, part);
          assertEquals(read + 1, storage.nodesRead());
          assertArrayEquals(part, chunks.read(5, 0));
          assertEquals(read + 2, storage.nodesRead());
          assertEquals(TemporalAggregateStorage.workDiagnosticsEnabled()
              ? 2
              : 0, TemporalAggregateStorage.partChunksRead() - counted);
          assertNull(chunks.lend(6), "no such part");

          assertLends(chunks, part);
          Databases.getGlobalBufferManager().clearAllCaches();
          assertFalse(chunks.lentIsStored(), "the leaf was given back while its chunk was read");
          assertLends(chunks, part);
        }
      }
    }
  }

  private static void assertLends(final TemporalAggregateParts.LendingStore chunks, final byte[] part) {
    final MemorySegment lent = chunks.lend(5);
    assertNotNull(lent);
    assertArrayEquals(part, lent.toArray(ValueLayout.JAVA_BYTE));
    assertTrue(chunks.lentIsStored());
  }
}
