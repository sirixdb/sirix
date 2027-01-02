package io.sirix.index.aggregate;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.AbstractForwardingStorageEngineReader;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Change;
import io.sirix.index.aggregate.TemporalAggregatePartImage.Lane;
import io.sirix.index.aggregate.TemporalAggregateStorage.GroupHead;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.SplittableRandom;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Heads and multi-chunk parts in the real page store: every revision keeps its answers under every
 * versioning strategy, after a revert and after the database is opened again.
 */
final class TemporalAggregateStorageStrategyTest {
  private static final List<Lane> LANES = List.of(new Lane(true, true), new Lane(true, false));
  private static final int HEIGHT = 49;
  private static final byte[][] GROUPS = {{1, 0}, {1, 0x40}, {1, 0x41, 9}};
  /** FMT-604: the most bytes that the slots of a leaf with several slots take, five full chunks. */
  private static final int LEAF_LIMIT = 10_320;

  @TempDir
  File directory;

  private final TemporalAggregateParts parts = TemporalAggregatePartFormatConformanceTest.parts(HEIGHT, LANES);
  private final SplittableRandom random = new SplittableRandom(604);
  private long nextPart = 1;

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-604")
  @Verifies("FMT-605")
  void everyRevisionKeepsItsAnswers(final VersioningType versioning) {
    final var path = directory.toPath().resolve("aggregates");
    final List<List<List<Change>>> history = new ArrayList<>();
    history.add(List.of(List.of(), List.of(), List.of()));
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("index")
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("index");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        final int base = writer.getRevisionNumber();
        assertEquals(1, base);
        for (int revision = 1; revision <= 9; revision++) {
          history.add(commit(writer, history.getLast(), revision));
        }
        writer.revertTo(4);
        final List<List<Change>> reverted = commit(writer, history.get(4), 10);
        history.add(reverted);
        history.add(commit(writer, reverted, 11));
        verify(session, history);
      }
    }
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("index")) {
      verify(session, history);
    }
  }

  /**
   * What is read from a borrowed chunk counts only while its leaf still holds it. A leaf that is
   * taken away after the chunk was lent is reported, and the next borrow has the stored bytes again.
   */
  @Test
  @Verifies("FMT-605")
  void aChunkBorrowedFromALeafThatWasTakenAwayIsNotStored() {
    final var path = directory.toPath().resolve("lent");
    final TemporalAggregateParts.Builder builder = parts.builder();
    builder.add(10, 20, new long[] {7, 9}, 3, 1);
    final byte[] part = builder.encode(true);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("index").build());
      try (JsonResourceSession session = database.beginResourceSession("index")) {
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          try (TemporalAggregateStorage storage = new TemporalAggregateStorage(writer.getStorageEngineWriter(), 0)) {
            storage.putPart(1, part);
          }
          writer.commit();
        }
        try (StorageEngineReader snapshot = session.beginStorageEngineReader(session.getMostRecentRevisionNumber())) {
          final LeafKeeper keeper = new LeafKeeper(snapshot);
          try (TemporalAggregateStorage.Reader reader = new TemporalAggregateStorage.Reader(keeper, 0)) {
            final TemporalAggregateParts.LendingStore store = (TemporalAggregateParts.LendingStore) reader.parts();
            final byte[] stored = TemporalAggregateParts.chunk(part, 0);
            assertArrayEquals(stored, Objects.requireNonNull(store.lend(1)).toArray(ValueLayout.JAVA_BYTE));
            assertTrue(store.lentIsStored(), "nothing happened to the leaf");

            assertNotNull(store.lend(1));
            Objects.requireNonNull(keeper.leaf).close();
            assertFalse(store.lentIsStored(), "the leaf was taken away while its chunk was borrowed");

            assertArrayEquals(stored, Objects.requireNonNull(store.lend(1)).toArray(ValueLayout.JAVA_BYTE));
            assertTrue(store.lentIsStored(), "the leaf was read again");
          }
        }
      }
    }
  }

  /** Remembers the leaf that was loaded last, which is the one a chunk is borrowed from. */
  private static final class LeafKeeper extends AbstractForwardingStorageEngineReader {
    private final StorageEngineReader delegate;
    private @Nullable HOTLeafPage leaf;

    private LeafKeeper(final StorageEngineReader delegate) {
      this.delegate = delegate;
    }

    @Override
    public @Nullable Page loadHOTPage(final PageReference reference) {
      return kept(delegate.loadHOTPage(reference));
    }

    @Override
    public @Nullable Page loadHOTPageAndGuard(final PageReference reference) {
      return kept(delegate.loadHOTPageAndGuard(reference));
    }

    private @Nullable Page kept(final @Nullable Page page) {
      if (page instanceof final HOTLeafPage loaded) {
        leaf = loaded;
      }
      return page;
    }

    @Override
    protected StorageEngineReader delegate() {
      return delegate;
    }
  }

  private List<List<Change>> commit(final JsonNodeTrx writer, final List<List<Change>> before, final int revision) {
    final List<List<Change>> after = new ArrayList<>();
    try (TemporalAggregateStorage storage = new TemporalAggregateStorage(writer.getStorageEngineWriter(), 0)) {
      for (int group = 0; group < GROUPS.length; group++) {
        final List<Change> live = new ArrayList<>(before.get(group));
        if (revision % (group + 1) == 0 || live.isEmpty()) {
          write(storage, GROUPS[group], live, revision);
        }
        after.add(live);
      }
    }
    writer.commit();
    return after;
  }

  private void write(final TemporalAggregateStorage storage, final byte[] key, final List<Change> live,
      final int revision) {
    final byte[] stored = storage.reader().get(key);
    final GroupHead head = stored == null
        ? null
        : GroupHead.decode(stored);
    final TemporalAggregateParts.Builder builder = parts.builder();
    // Revision 6 removes every record, so a folded part without content is stored as well.
    final int removals = revision == 6
        ? live.size()
        : Math.min(live.size(), random.nextInt(20));
    for (int removal = 0; removal < removals; removal++) {
      add(builder, live.remove(random.nextInt(live.size())), -1);
    }
    for (int added = revision == 6
        ? 0
        : head == null
            ? 150
            : random.nextInt(60); added > 0; added--) {
      final long from = random.nextLong(1L << HEIGHT - 1);
      final Change change = new Change(from, from + 1 + random.nextLong(1L << 40), Arrays.asList(random.nextInt(5) == 0
          ? null
          : random.nextLong() >> random.nextInt(64), random.nextLong()), 1);
      live.add(change);
      add(builder, change, 1);
    }
    final boolean fold = head == null || revision % 3 == 0;
    if (head != null && fold) {
      for (final long part : head.parts()) {
        builder.merge(storage.reader().parts(), part);
      }
    }
    final byte[] part = builder.encode(fold);
    final long id = nextPart++ * 100;
    storage.putPart(id, part);
    if (fold) {
      storage.put(key, new GroupHead(live.size(), 3, new long[] {id}, new byte[] {3}, builder.weight(), 0).encode());
    } else {
      final long[] ids = Arrays.copyOf(head.parts(), head.parts().length + 1);
      final byte[] tiers = Arrays.copyOf(head.tiers(), ids.length);
      ids[ids.length - 1] = id;
      storage.put(key, new GroupHead(live.size(), 3, ids, tiers, head.checkpointWeight(), builder.weight()).encode());
    }
  }

  private static void add(final TemporalAggregateParts.Builder builder, final Change change, final int sign) {
    final Long first = change.values().getFirst();
    builder.add(change.from(), change.to(), new long[] {first == null
        ? 0
        : first, change.values().getLast()}, first == null
            ? 2
            : 3,
        sign);
  }

  private void verify(final JsonResourceSession session, final List<List<List<Change>>> history) {
    boolean severalChunks = false;
    int largestLeaf = 0;
    for (int revision = 1; revision < history.size(); revision++) {
      try (StorageEngineReader reader = session.beginStorageEngineReader(revision);
          TemporalAggregateStorage.Reader storage = new TemporalAggregateStorage.Reader(reader, 0)) {
        largestLeaf = Math.max(largestLeaf, largestLeaf(reader));
        for (int group = 0; group < GROUPS.length; group++) {
          final List<Change> live = history.get(revision).get(group);
          final GroupHead head = GroupHead.decode(Objects.requireNonNull(storage.get(GROUPS[group])));
          assertEquals(live.size(), head.rows());
          severalChunks |= storage.parts().read(head.parts()[0], 3) != null;
          for (final long point : Stream.concat(live.stream().limit(12).map(Change::from),
              live.stream().limit(12).map(Change::to)).toList()) {
            final AggregateSummary answer = parts.point(storage.parts(), head.parts(), point);
            final long[] expected = new long[5];
            expected[2] = Long.MAX_VALUE;
            expected[3] = Long.MIN_VALUE;
            for (final Change change : live) {
              final Long value = change.values().getFirst();
              if (change.from() <= point && point < change.to()) {
                expected[0]++;
                expected[4] += change.values().getLast();
                if (value != null) {
                  expected[1]++;
                  expected[2] = Math.min(expected[2], value);
                  expected[3] = Math.max(expected[3], value);
                }
              }
            }
            assertEquals(expected[0], answer.count(), "revision " + revision);
            assertEquals(expected[1], answer.present(0));
            assertEquals(expected[2], answer.min(0));
            assertEquals(expected[3], answer.max(0));
            assertEquals(expected[4], answer.sum(1).longValue());
            // The totals alone are read where the chunk of a part is stored, in the leaf of the page store.
            final AggregateSummary totals = parts.point(storage.parts(), head.parts(), point, null,
                TemporalAggregateParts.ALL_LANES, TemporalAggregateParts.ALL_LANES, 0);
            assertEquals(expected[0], totals.count(), "revision " + revision);
            assertEquals(expected[1], totals.present(0));
            assertEquals(expected[4], totals.sum(1).longValue());
          }
        }
      }
    }
    assertTrue(severalChunks, "The history must contain parts of several chunks");
    // FMT-604, size of a leaf: the parts of this history take many times the limit.
    assertTrue(largestLeaf <= LEAF_LIMIT, largestLeaf + " bytes in one leaf");
    assertTrue(largestLeaf > LEAF_LIMIT / 2, largestLeaf + " bytes in the largest leaf");
  }

  /**
   * The most bytes that the slots of one leaf of the aggregate tree take, of the leaves with several
   * slots.
   */
  private static int largestLeaf(final StorageEngineReader reader) {
    final PageReference root = Objects.requireNonNull(
        reader.getTemporalAggregateIndexPage(reader.getActualRevisionRootPage()).getIndexReference(0));
    int largest = 0;
    try (HOTTrieReader trie = new HOTTrieReader(reader)) {
      for (HOTLeafPage leaf = trie.navigateToLeftmostLeaf(root); leaf != null; leaf = trie.advanceToNextLeaf()) {
        if (leaf.getEntryCount() > 1) {
          largest = Math.max(largest, leaf.getUsedSlotsSize());
        }
      }
    }
    return largest;
  }
}
