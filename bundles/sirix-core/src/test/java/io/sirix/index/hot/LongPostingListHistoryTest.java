/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.interval.HotOrderedStore;
import io.sirix.index.interval.ValidTimeKey;
import io.sirix.index.interval.ValidTimeKeySerializer;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.TreeSet;
import java.util.function.IntFunction;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-269 through the engine: lists that grow above and shrink below the limit of a plain posting, over random
 * histories of changes, commits, rollbacks, reverts and cold reopens. A sorted set for each key and revision, which
 * knows nothing of a stored form, is the oracle.
 */
@Verifies("FMT-269")
@DisplayName("Long posting lists over histories")
final class LongPostingListHistoryTest {

  private static final String RESOURCE = "long-lists";
  /** Behind the numbers that a JSON resource keeps for its dictionaries. */
  private static final int INDEX = 9;
  private static final int LISTS = 4;
  private static final int STEPS = 24;

  @TempDir
  Path temporary;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /** The lists of a revision, by the number of their key. */
  private static final class Lists {
    private final List<TreeSet<Long>> lists = new ArrayList<>();

    Lists() {
      for (int list = 0; list < LISTS; list++) {
        lists.add(new TreeSet<>());
      }
    }

    Lists(final Lists other) {
      other.lists.forEach(list -> lists.add(new TreeSet<>(list)));
    }

    TreeSet<Long> of(final int list) {
      return lists.get(list);
    }
  }

  @ParameterizedTest(name = "{0}, seed {1}")
  @CsvSource({"FULL, 1", "FULL, 2", "DIFFERENTIAL, 3", "DIFFERENTIAL, 4", "INCREMENTAL, 5", "INCREMENTAL, 6",
      "SLIDING_SNAPSHOT, 7", "SLIDING_SNAPSHOT, 8"})
  @DisplayName("an index with posting deltas")
  void validTime(final VersioningType versioning, final long seed) {
    // Keys that follow one another, so that a scan of a range meets several lists.
    history(versioning, seed, IndexType.VALIDTIME, ValidTimeKeySerializer.INSTANCE, LongPostingListHistoryTest::timeKey);
  }

  @ParameterizedTest(name = "{0}, seed {1}")
  @CsvSource({"FULL, 11", "DIFFERENTIAL, 12", "INCREMENTAL, 13", "SLIDING_SNAPSHOT, 14", "SLIDING_SNAPSHOT, 15"})
  @DisplayName("an index whose lists are changed in place")
  void names(final VersioningType versioning, final long seed) {
    history(versioning, seed, IndexType.NAME, NameKeySerializer.INSTANCE, list -> new QNm("name" + list));
  }

  @ParameterizedTest(name = "{0} and at most {1} node keys")
  @CsvSource({"VALIDTIME, 1", "VALIDTIME, 64", "VALIDTIME, 65", "VALIDTIME, 128", "VALIDTIME, 200", "VALIDTIME, 9000",
      "NAME, 65", "NAME, 9000"})
  @DisplayName("an index that one load makes of lists of every length")
  void oneLoad(final IndexType type, final int longest) {
    if (type == IndexType.VALIDTIME) {
      load(type, longest, ValidTimeKeySerializer.INSTANCE, LongPostingListHistoryTest::timeKey);
    } else {
      load(type, longest, NameKeySerializer.INSTANCE, list -> new QNm("name" + list));
    }
  }

  private <K extends Comparable<? super K>> void load(final IndexType type, final int longest,
      final HOTKeySerializer<K> serializer, final IntFunction<K> keys) {
    final int[] lengths = {64, longest, 65, 63};
    final Lists lists = new Lists();
    final Path path = temporary.resolve("db");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storeDiffs(false).build()));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx transaction = session.beginNodeTrx()) {
        final HOTBulkIndexLoader<K> loader =
            HOTIndexWriter.create(transaction.getStorageEngineWriter(), serializer, type, INDEX).createBulkLoader();
        for (int list = 0; list < LISTS; list++) {
          final int length = Math.min(longest, lengths[list]);
          for (int key = 1; key <= length; key++) {
            final long nodeKey = (long) key * (3 + list);
            loader.add(keys.apply(list), nodeKey);
            // The same pair twice is one posting.
            loader.add(keys.apply(list), nodeKey);
            lists.of(list).add(nodeKey);
          }
        }
        loader.flush();
        assertLists(transaction.getStorageEngineWriter(), serializer, type, keys, lists);
        transaction.commit();
        try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          assertLists(reader.getStorageEngineReader(), serializer, type, keys, lists);
        }
      }
    }
  }

  private static ValidTimeKey timeKey(final int list) {
    return new ValidTimeKey(ValidTimeKey.STORE_LOWER, 16, 10 + list);
  }

  private <K extends Comparable<? super K>> void history(final VersioningType versioning, final long seed,
      final IndexType type, final HOTKeySerializer<K> serializer, final IntFunction<K> keys) {
    final SplittableRandom random = new SplittableRandom(seed);
    final Path path = temporary.resolve("db");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    final List<Lists> revisions = new ArrayList<>();
    revisions.add(new Lists());
    revisions.add(new Lists());
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).storeDiffs(false).build()));
    }
    for (int step = 0; step < STEPS;) {
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        try (JsonNodeTrx transaction = session.beginNodeTrx()) {
          if (step == 0) {
            transaction.commit();
          }
          for (final int until = step + 6; step < until; step++) {
            final Lists lists;
            if (revisions.size() > 3 && random.nextInt(5) == 0) {
              final int revision = 2 + random.nextInt(revisions.size() - 2);
              transaction.revertTo(revision);
              lists = new Lists(revisions.get(revision));
            } else {
              lists = new Lists(revisions.getLast());
            }
            final HOTIndexWriter<K> writer =
                HOTIndexWriter.create(transaction.getStorageEngineWriter(), serializer, type, INDEX);
            final int changes = 1 + random.nextInt(4);
            for (int change = 0; change < changes; change++) {
              final int list = random.nextInt(LISTS);
              change(random, writer, keys.apply(list), lists.of(list));
            }
            assertLists(transaction.getStorageEngineWriter(), serializer, type, keys, lists);
            if (random.nextInt(8) == 0) {
              transaction.rollback();
            } else {
              transaction.commit();
              revisions.add(lists);
              assertEquals(revisions.size() - 1, session.getMostRecentRevisionNumber());
            }
          }
        }
      }
      // What is in no cache: every revision from the file.
      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        for (int revision = 2; revision < revisions.size(); revision++) {
          try (JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx(revision)) {
            assertLists(transaction.getStorageEngineReader(), serializer, type, keys, revisions.get(revision));
          }
        }
      }
    }
  }

  /** One kind of change of a list: a dense or spread run of new keys, single keys, and the removal of a few or of most. */
  private static <K extends Comparable<? super K>> void change(final SplittableRandom random,
      final HOTIndexWriter<K> writer, final K key, final TreeSet<Long> list) {
    final long start = list.isEmpty() || random.nextBoolean()
        ? random.nextLong(200_000)
        : list.last();
    switch (random.nextInt(6)) {
      case 0 -> {
        final int count = 1 + random.nextInt(900);
        for (long added = 0; added < count; added++) {
          add(writer, key, list, start + added);
        }
      }
      case 1 -> {
        final int spread = 2 + random.nextInt(random.nextBoolean()
            ? 12
            : 900);
        final int count = 1 + random.nextInt(700);
        for (long added = 0, at = start; added < count; added++) {
          at += 1 + random.nextInt(spread);
          add(writer, key, list, at);
        }
      }
      case 2 -> {
        for (int added = random.nextInt(40); added >= 0; added--) {
          add(writer, key, list, random.nextLong(200_000));
        }
      }
      case 3 -> {
        // Both ends of a chunk, and a key beyond 2^32.
        add(writer, key, list, (start >>> 16) + 1 << 16);
        add(writer, key, list, ((start >>> 16) + 1 << 16) - 1);
        add(writer, key, list, (1L << 40) + random.nextInt(3));
      }
      case 4 -> {
        for (final Long removed : List.copyOf(list)) {
          if (random.nextInt(12) != 0) {
            remove(writer, key, list, removed);
          }
        }
      }
      default -> {
        for (int removed = random.nextInt(60); removed >= 0; removed--) {
          final Long present = list.ceiling(random.nextLong(200_000));
          remove(writer, key, list, present == null || random.nextInt(6) == 0
              ? random.nextLong(200_000)
              : present);
        }
      }
    }
  }

  private static <K extends Comparable<? super K>> void add(final HOTIndexWriter<K> writer, final K key,
      final TreeSet<Long> list, final long nodeKey) {
    writer.indexNodeKey(key, nodeKey);
    list.add(nodeKey);
  }

  private static <K extends Comparable<? super K>> void remove(final HOTIndexWriter<K> writer, final K key,
      final TreeSet<Long> list, final long nodeKey) {
    assertEquals(list.remove(nodeKey), writer.remove(key, nodeKey), () -> "removal of " + nodeKey);
  }

  private static <K extends Comparable<? super K>> void assertLists(final StorageEngineReader storage,
      final HOTKeySerializer<K> serializer, final IndexType type, final IntFunction<K> keys, final Lists lists) {
    final HOTIndexReader<K> reader = HOTIndexReader.create(storage, serializer, type, INDEX);
    final List<Long> all = new ArrayList<>();
    for (int list = 0; list < LISTS; list++) {
      final NodeReferences stored = reader.get(keys.apply(list), SearchMode.EQUAL);
      final TreeSet<Long> expected = lists.of(list);
      all.addAll(expected);
      if (expected.isEmpty()) {
        if (stored != null) {
          assertEquals(0, stored.cardinality());
        }
        continue;
      }
      assertArrayEquals(array(expected), stored.toSortedArray(), "list " + list);
    }
    if (type == IndexType.VALIDTIME) {
      assertOrderedStore(HOTIndexReader.create(storage, ValidTimeKeySerializer.INSTANCE, type, INDEX), lists, all);
    }
  }

  private static void assertOrderedStore(final HOTIndexReader<ValidTimeKey> reader, final Lists lists,
      final List<Long> all) {
    final HotOrderedStore store = new HotOrderedStore(ValidTimeKey.STORE_LOWER, null, reader);
    final HotOrderedStore second = new HotOrderedStore(ValidTimeKey.STORE_LOWER, null, reader);
    final List<Long> scanned = new ArrayList<>();
    store.scan(16, 10, 10 + LISTS - 1, scanned::add);
    assertEquals(all, scanned, "a scan over all lists");
    for (int list = 0; list < LISTS; list++) {
      assertEquals(lists.of(list).size(), store.cardinality(16, 10 + list), "the size of list " + list);
      for (int other = 0; other < LISTS; other++) {
        final TreeSet<Long> common = new TreeSet<>(lists.of(list));
        common.retainAll(lists.of(other));
        assertEquals(!common.isEmpty(), store.intersects(16, 10 + list, second, 16, 10 + other),
            "lists " + list + " and " + other);
      }
    }
  }

  private static long[] array(final TreeSet<Long> keys) {
    return keys.stream().mapToLong(Long::longValue).toArray();
  }
}
