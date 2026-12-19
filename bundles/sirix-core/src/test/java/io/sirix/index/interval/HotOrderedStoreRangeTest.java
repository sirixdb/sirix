package io.sirix.index.interval;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.index.hot.HOTIndexReader;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.settings.VersioningType;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

final class HotOrderedStoreRangeTest {
  @TempDir
  Path directory;

  private static final long ORIGIN = 1L << 42;

  @Test
  void failedKeyDecodeFallsBackOnlyWhenEvictionInvalidatedTheProbe() {
    final HOTTrieReader walker = mock(HOTTrieReader.class);
    final HOTLeafPage leaf = mock(HOTLeafPage.class);
    when(leaf.readKeyIntBE(1, 0)).thenThrow(new IndexOutOfBoundsException("truncated fork key"));
    when(walker.validateCurrentLeaf()).thenReturn(false, true);
    assertEquals(0, HotOrderedStore.validatedForkRadius(walker, leaf, 1, 23));
    assertThrows(IndexOutOfBoundsException.class, () -> HotOrderedStore.validatedForkRadius(walker, leaf, 1, 23));
  }

  @Test
  void sparseForkProbesRespectTheSelectedRevisionAndTies() {
    final IntervalDomain domain = new IntervalDomain();
    final Path path = directory.resolve("sparse-forks");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("rows").build());
      try (var session = db.beginResourceSession("rows"); var trx = session.beginNodeTrx()) {
        final var first = ValidTimeIntervalIndexFactory.createWriterTree(trx.getStorageEngineWriter(), 0, domain);
        first.insert(1, ORIGIN + 9, ORIGIN + 21);
        first.insert(2, ORIGIN + 32, ORIGIN + 58);
        first.insert(3, ORIGIN + 50, ORIGIN + 54);
        first.insert(4, ORIGIN + 64, ORIGIN + 100);
        trx.commit();
        final var next = ValidTimeIntervalIndexFactory.createWriterTree(trx.getStorageEngineWriter(), 0, domain);
        next.insert(5, ORIGIN + 23, ORIGIN + 23);
        assertPoints(next, true);
        trx.commit();
      }
    }
    try (var db = Databases.openJsonDatabase(path); var session = db.beginResourceSession("rows")) {
      for (int revision = 2; revision >= 1; revision--) {
        try (var trx = session.beginNodeReadOnlyTrx(revision)) {
          final var storage = trx.getStorageEngineReader();
          final var reader = HOTIndexReader.create(storage, ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, 0);
          final var lower = new HotOrderedStore(ValidTimeKey.STORE_LOWER, null, reader);
          final var upper = new HotOrderedStore(ValidTimeKey.STORE_UPPER, null, reader);
          // The nearest forks at revision 1 are 16 and 32. Revision 2 fills the gap at 23.
          assertEquals(revision == 1
              ? 7
              : 0, lower.emptyForkRadius(ORIGIN + 23));
          assertEquals(0, lower.emptyForkRadius(ORIGIN + 1));
          assertEquals(0, lower.emptyForkRadius(ORIGIN + 101));
          assertEquals(0, lower.emptyForkRadius(ORIGIN + 32));
          assertEquals(1, lower.emptyForkRadius(ORIGIN + 31));
          assertPoints(new RelationalIntervalTree(domain.height(), lower, upper), revision == 2);
        }
      }
    }
  }

  private static void assertPoints(final RelationalIntervalTree tree, final boolean updated) {
    final int[] starts = {9, 32, 50, 64, 23};
    final int[] ends = {21, 58, 54, 100, 23};
    for (int point = 1; point <= 101; point++) {
      final LongOpenHashSet expected = new LongOpenHashSet();
      final LongOpenHashSet ties = new LongOpenHashSet();
      final int count = updated
          ? 5
          : 4;
      for (int i = 0; i < count; i++) {
        if (starts[i] <= point && point < ends[i]) {
          expected.add(i + 1);
        } else if (ends[i] == point) {
          ties.add(i + 1);
        }
      }
      final LongOpenHashSet found = new LongOpenHashSet();
      final LongOpenHashSet verify = new LongOpenHashSet();
      final PostingChunkConsumer collect = (base, refs, verifyOnly) -> {
        final var keys = refs.getNodeKeys().getLongIterator();
        while (keys.hasNext()) {
          assertTrue((verifyOnly
              ? verify
              : found).add(base | keys.next()));
        }
      };
      tree.stabHalfOpenChunks(ORIGIN + point, collect);
      assertEquals(expected, found);
      assertTrue(verify.isEmpty());
      found.clear();
      tree.stabChunks(ORIGIN + point, true, collect);
      assertEquals(expected, found);
      assertEquals(ties, verify);
      found.clear();
      verify.clear();
      tree.stabChunks(ORIGIN + point, false, collect);
      expected.addAll(ties);
      assertEquals(expected, found);
      assertTrue(verify.isEmpty());
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void normalizedChunksPreserveUnsignedChunkIdsAndHistoricalReferences(final VersioningType versioning) {
    final long[] refs = {0, 65535, 65536, (1L << 47) + 3, (1L << 48) - 1};
    final IntervalDomain domain = new IntervalDomain(8, 0);
    final Path path = directory.resolve("chunks");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("rows").versioningApproach(versioning).build());
      try (JsonResourceSession session = db.beginResourceSession("rows"); JsonNodeTrx wtx = session.beginNodeTrx()) {
        final RelationalIntervalTree tree =
            ValidTimeIntervalIndexFactory.createWriterTree(wtx.getStorageEngineWriter(), 0, domain);
        for (final long ref : refs) {
          tree.insert(ref, 10, 20);
        }
        tree.insert(42, 30, 40);
        assertRange(tree, refs);
        wtx.commit();
        final RelationalIntervalTree changed =
            ValidTimeIntervalIndexFactory.createWriterTree(wtx.getStorageEngineWriter(), 0, domain);
        changed.delete(refs[3], 10, 20);
        wtx.commit();
      }
    }
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(path);
        JsonResourceSession session = db.beginResourceSession("rows")) {
      try (var reader = session.beginNodeReadOnlyTrx(1)) {
        assertRange(ValidTimeIntervalIndexFactory.createReaderTree(reader.getStorageEngineReader(), 0, domain), refs);
      }
      try (var reader = session.beginNodeReadOnlyTrx(2)) {
        final LongOpenHashSet actual = new LongOpenHashSet();
        ValidTimeIntervalIndexFactory.createReaderTree(reader.getStorageEngineReader(), 0, domain)
                                     .intersect(15, 25, actual::add);
        final LongOpenHashSet expected = new LongOpenHashSet(refs);
        expected.remove(refs[3]);
        assertEquals(expected, actual);
      }
    }
  }

  private static void assertRange(final RelationalIntervalTree tree, final long[] refs) {
    final LongArrayList actual = new LongArrayList();
    tree.intersect(15, 25, actual::add);
    assertEquals(new LongOpenHashSet(refs), new LongOpenHashSet(actual));
    assertEquals(refs.length, actual.size(), "each registration is streamed once");
    actual.clear();
    tree.stabHalfOpen(15, actual::add);
    assertEquals(new LongOpenHashSet(refs), new LongOpenHashSet(actual));
    actual.clear();
    tree.endingAt(20, actual::add);
    assertEquals(new LongOpenHashSet(refs), new LongOpenHashSet(actual));
  }
}
