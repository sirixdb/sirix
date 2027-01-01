/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.AbstractForwardingStorageEngineReader;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.aggregate.AggregateSummary;
import io.sirix.index.aggregate.TemporalAggregateParts;
import io.sirix.index.aggregate.TemporalAggregateSpec;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.aggregate.TemporalAggregateStorage.GroupHead;
import io.sirix.io.StorageType;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.TemporalAggregateIndexPage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Work budget for the root of an aggregate tree: a reader of a committed revision resolves it once.
 *
 * <p>
 * Every read of an aggregate looks up a group head and then one slot for each chunk of each part it
 * opens. The way from the revision root over the page of the aggregate indexes to the root of one
 * tree is the same for all of them in a committed revision, whose pages no commit replaces. Walking
 * it again for every lookup gives the same answers and costs 110 to 190 instructions each time, two
 * or more times for every point read (counted on 2026-12-30). So only the number of resolutions
 * tells the routes apart: 1 for a reader of a committed revision, against one for every lookup and
 * every listing before.
 *
 * <p>
 * A reader over a write transaction must not remember the root: the first change of a revision
 * replaces the pages on that way. It resolves the root for every read, and the second test reads
 * through one reader what the revision before committed and then what the transaction stored since.
 */
@Isolated
final class TemporalAggregateRootResolutionWorkBudgetTest {
  private static final byte[][] GROUPS = {{1, 0}, {1, 0x40}, {1, 0x41, 9}};

  @TempDir
  Path directory;

  @Test
  void aReaderOfACommittedRevisionResolvesTheRootOnce() {
    try (Database<JsonResourceSession> database = database();
        JsonResourceSession session = database.beginResourceSession("index")) {
      try (JsonNodeTrx writer = session.beginNodeTrx()) {
        for (int group = 0; group < GROUPS.length; group++) {
          put(writer, GROUPS[group], head(group + 1));
        }
        writer.commit();
      }
      try (StorageEngineReader snapshot = session.beginStorageEngineReader(session.getMostRecentRevisionNumber())) {
        final CountingReader counting = new CountingReader(snapshot);
        final List<byte[]> listed = new ArrayList<>();
        int lookups = 0;
        try (TemporalAggregateStorage.Reader reader = new TemporalAggregateStorage.Reader(counting, 0)) {
          for (int round = 0; round < 4; round++) {
            for (int group = 0; group < GROUPS.length; group++) {
              assertArrayEquals(head(group + 1), reader.get(GROUPS[group]));
              lookups++;
            }
          }
          assertTrue(reader.groups(Long.MAX_VALUE, (key, head) -> listed.add(key)));
        }
        assertEquals(GROUPS.length, listed.size());
        for (int group = 0; group < GROUPS.length; group++) {
          assertArrayEquals(GROUPS[group], listed.get(group));
        }
        assertEquals(12, lookups);
        assertEquals(1, counting.rootResolutions,
            "A committed revision has one root for all of its lookups and listings");
      }
    }
  }

  @Test
  void aReaderOverAWriteTransactionResolvesTheRootForEveryRead() {
    try (Database<JsonResourceSession> database = database();
        JsonResourceSession session = database.beginResourceSession("index");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      put(writer, GROUPS[0], head(1));
      writer.commit();
      // The next revision has begun and has changed nothing yet: its pages are still those of the commit.
      final CountingReader counting = new CountingReader(writer.getStorageEngineWriter());
      try (TemporalAggregateStorage.Reader reader = new TemporalAggregateStorage.Reader(counting, 0)) {
        assertArrayEquals(head(1), reader.get(GROUPS[0]));
        put(writer, GROUPS[0], head(2));
        put(writer, GROUPS[1], head(4));
        assertArrayEquals(head(2), reader.get(GROUPS[0]), "A change of this transaction");
        assertArrayEquals(head(4), reader.get(GROUPS[1]), "A group that this transaction adds");
      }
      assertEquals(3, counting.rootResolutions, "A write transaction replaces the pages on the way to the root");
    }
  }

  /**
   * A read of totals borrows the first chunk of each part from its leaf, every other read takes a
   * copy. Both are the read of one chunk, and both are counted as one: the budgets of reads and of
   * maintenance add up these counters.
   */
  @Test
  void aBorrowedChunkIsCountedLikeACopiedOne() {
    final TemporalAggregateParts parts = new TemporalAggregateParts(
        new TemporalAggregateSpec(0, List.of(0), List.of(new TemporalAggregateSpec.Lane(1))), 8);
    try (Database<JsonResourceSession> database = database();
        JsonResourceSession session = database.beginResourceSession("index")) {
      try (JsonNodeTrx writer = session.beginNodeTrx()) {
        try (TemporalAggregateStorage storage = new TemporalAggregateStorage(writer.getStorageEngineWriter(), 0)) {
          for (long id = 1; id <= 3; id++) {
            final TemporalAggregateParts.Builder builder = parts.builder();
            builder.add(10, 20, new long[] {id}, 1, 1);
            storage.putPart(id, builder.encode(id == 1));
          }
        }
        writer.commit();
      }
      try (StorageEngineReader snapshot = session.beginStorageEngineReader(session.getMostRecentRevisionNumber());
          TemporalAggregateStorage.Reader reader = new TemporalAggregateStorage.Reader(snapshot, 0)) {
        final long[] ids = {1, 2, 3};
        final long all = TemporalAggregateParts.ALL_LANES;
        final long counted = TemporalAggregateStorage.workDiagnosticsEnabled()
            ? ids.length
            : 0;
        final TemporalAggregateParts.PointReader points = parts.reader(reader.parts());

        long read = reader.nodesRead();
        long chunks = TemporalAggregateStorage.partChunksRead();
        final AggregateSummary totals = points.point(ids, 15, null, all, all, 0);
        assertEquals(3, totals.count());
        assertEquals(6, totals.sumLongExact(0));
        assertEquals(ids.length, reader.nodesRead() - read, "One borrowed chunk for each part");
        assertEquals(counted, TemporalAggregateStorage.partChunksRead() - chunks, "One borrowed chunk for each part");

        read = reader.nodesRead();
        chunks = TemporalAggregateStorage.partChunksRead();
        final AggregateSummary extrema = points.point(ids, 15);
        assertEquals(1, extrema.min(0));
        assertEquals(3, extrema.max(0));
        assertEquals(ids.length, reader.nodesRead() - read, "One copied chunk for each part");
        assertEquals(counted, TemporalAggregateStorage.partChunksRead() - chunks, "One copied chunk for each part");
      }
    }
  }

  private Database<JsonResourceSession> database() {
    final Path path = directory.resolve("aggregates");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder("index").storageType(StorageType.FILE_CHANNEL).build());
    return database;
  }

  private static void put(final JsonNodeTrx writer, final byte[] key, final byte[] value) {
    try (TemporalAggregateStorage storage = new TemporalAggregateStorage(writer.getStorageEngineWriter(), 0)) {
      storage.put(key, value);
    }
  }

  /** A head of one part, which a listing can decode; the number of rows tells the heads apart. */
  private static byte[] head(final int rows) {
    return new GroupHead(rows, 3, new long[] {100L * rows}, new byte[] {3}).encode();
  }

  /** Counts how often the page of the aggregate indexes is asked for: once for each resolution. */
  private static final class CountingReader extends AbstractForwardingStorageEngineReader {
    private final StorageEngineReader delegate;
    private int rootResolutions;

    private CountingReader(final StorageEngineReader delegate) {
      this.delegate = delegate;
    }

    @Override
    public TemporalAggregateIndexPage getTemporalAggregateIndexPage(final RevisionRootPage revisionRoot) {
      rootResolutions++;
      return delegate.getTemporalAggregateIndexPage(revisionRoot);
    }

    @Override
    protected StorageEngineReader delegate() {
      return delegate;
    }
  }
}
