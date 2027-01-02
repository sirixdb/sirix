/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.interval.ValidTimeKey;
import io.sirix.index.interval.ValidTimeKeySerializer;
import io.sirix.index.redblacktree.keyvalue.CASValue;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.TreeSet;
import java.util.function.IntFunction;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-290 over leaf pages that split and join: many lists grow until their pages split, shrink, take
 * a few inserts, with which PATH and NAME join their pages again, and do the same once more. Every revision is read after every commit with
 * empty caches and compared with sets outside the store.
 */
@Verifies("FMT-290")
@Isolated
@ExtendWith(ExhaustiveStructuralChecks.class)
@DisplayName("Long posting lists while pages split and join")
final class LongListPagesTest {

  private static final String RESOURCE = "pages";
  private static final int INDEX = 9;
  private static final int LISTS = 40;
  private static final int LONGEST = 5_000;

  @TempDir
  Path temporary;

  /** Pages are joined every 16 inserts instead of after thousands. */
  @BeforeEach
  void joinSoon() {
    AbstractHOTIndexWriter.setConsolidationIntervalForTesting(16);
  }

  @AfterEach
  void clearCaches() {
    AbstractHOTIndexWriter.setConsolidationIntervalForTesting(0);
    Databases.clearGlobalCaches();
  }

  /** Each index type with each window, and each versioning type with each of them. */
  static Stream<Arguments> stores() {
    final List<Arguments> stores = new ArrayList<>();
    final IndexType[] types = {IndexType.PATH, IndexType.CAS, IndexType.NAME, IndexType.VALIDTIME};
    final int[] windows = {1, 2, 3, 8};
    for (final VersioningType versioning : VersioningType.values()) {
      for (int window = 0; window < windows.length; window++) {
        stores.add(Arguments.of(types[(versioning.ordinal() + window) % types.length], versioning, windows[window]));
      }
    }
    return stores.stream();
  }

  @ParameterizedTest(name = "{0}, {1}, {2} revisions to restore")
  @MethodSource("stores")
  void everyRevisionWhilePagesSplitAndJoin(final IndexType type, final VersioningType versioning, final int window) {
    final Index index = switch (type) {
      case PATH -> new Paths();
      case CAS -> new Keys<>(type, CASKeySerializer.INSTANCE,
          list -> new CASValue(new Str("value" + list), Type.STR, 1));
      case NAME -> new Keys<>(type, NameKeySerializer.INSTANCE, list -> new QNm("name" + list));
      default -> new Keys<>(type, ValidTimeKeySerializer.INSTANCE,
          list -> new ValidTimeKey(ValidTimeKey.STORE_LOWER, 16, 10 + list));
    };
    history(type, versioning, window, index);
  }

  /** One list of an index, by its number. */
  private interface Writer {
    void add(int list, long nodeKey);

    boolean remove(int list, long nodeKey);
  }

  private interface Index {
    Writer writer(StorageEngineWriter storage);

    IntFunction<NodeReferences> reader(StorageEngineReader storage);
  }

  /** The writer of the PATH index, whose keys are longs. */
  private static final class Paths implements Index {
    @Override
    public Writer writer(final StorageEngineWriter storage) {
      final HOTLongIndexWriter writer =
          HOTLongIndexWriter.create(storage, IndexType.PATH, INDEX);
      return new Writer() {
        @Override
        public void add(final int list, final long nodeKey) {
          writer.indexNodeKey(list, nodeKey);
        }

        @Override
        public boolean remove(final int list, final long nodeKey) {
          return writer.remove(list, nodeKey);
        }
      };
    }

    @Override
    public IntFunction<NodeReferences> reader(final StorageEngineReader storage) {
      final HOTLongIndexReader reader =
          HOTLongIndexReader.create(storage, IndexType.PATH, INDEX);
      return list -> reader.get(list, SearchMode.EQUAL);
    }
  }

  private record Keys<K extends Comparable<? super K>>(IndexType type, HOTKeySerializer<K> serializer,
      IntFunction<K> keys) implements Index {
    @Override
    public Writer writer(final StorageEngineWriter storage) {
      final HOTIndexWriter<K> writer = HOTIndexWriter.create(storage, serializer, type, INDEX);
      return new Writer() {
        @Override
        public void add(final int list, final long nodeKey) {
          writer.indexNodeKey(keys.apply(list), nodeKey);
        }

        @Override
        public boolean remove(final int list, final long nodeKey) {
          return writer.remove(keys.apply(list), nodeKey);
        }
      };
    }

    @Override
    public IntFunction<NodeReferences> reader(final StorageEngineReader storage) {
      final HOTIndexReader<K> reader = HOTIndexReader.create(storage, serializer, type, INDEX);
      return list -> reader.get(keys.apply(list), SearchMode.EQUAL);
    }
  }

  private void history(final IndexType type, final VersioningType versioning, final int window, final Index index) {
    final SplittableRandom random = new SplittableRandom(31L * versioning.ordinal() + window);
    final Path path = temporary.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(window)
                                                   .storeDiffs(false)
                                                   .build());
    }
    final List<List<TreeSet<Long>>> revisions = new ArrayList<>();
    revisions.add(empty());
    final List<Integer> leaves = new ArrayList<>();
    for (int step = 0; step < 6; step++) {
      final List<TreeSet<Long>> lists = copy(revisions.getLast());
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx transaction = session.beginNodeTrx()) {
        final Writer writer = index.writer(transaction.getStorageEngineWriter());
        for (int list = 0; list < LISTS; list++) {
          final TreeSet<Long> expected = lists.get(list);
          if (step % 3 == 1) {
            shrink(random, writer, list, expected);
          } else {
            grow(random, writer, list, expected, step % 3 == 0
                ? LONGEST / 2 + random.nextInt(LONGEST / 2)
                : 1 + random.nextInt(3));
          }
        }
        transaction.commit();
      }
      revisions.add(lists);
      leaves.add(everyRevision(path, type, index, revisions));
    }
    final String pages = type + ", leaf pages after each commit: " + leaves;
    System.out.println("LONG-LISTS " + versioning + " window " + window + " " + pages);
    if (type == IndexType.CAS || type == IndexType.VALIDTIME) {
      // The leaves of these two refer to pages of their own for long lists, and such leaves are never joined.
      assertTrue(leaves.getLast() > leaves.getFirst() && leaves.getFirst() > 1, pages);
      return;
    }
    assertTrue(leaves.get(0) >= 3, pages);
    assertTrue(leaves.get(2) < leaves.get(0), "small inserts join the pages of short lists: " + pages);
    assertTrue(leaves.get(3) > leaves.get(2), "the pages split again: " + pages);
    assertTrue(leaves.get(5) < leaves.get(3), "and join again: " + pages);
  }

  private static void grow(final SplittableRandom random, final Writer writer, final int list,
      final TreeSet<Long> expected, final int count) {
    for (int added = 0; added < count; added++) {
      final long nodeKey = random.nextLong(65_536);
      writer.add(list, nodeKey);
      expected.add(nodeKey);
    }
  }

  /** All but a few keys, above or below the limit of a plain posting, or all of them. */
  private static void shrink(final SplittableRandom random, final Writer writer, final int list,
      final TreeSet<Long> expected) {
    final int kept = random.nextInt(140);
    final List<Long> all = new ArrayList<>(expected);
    for (int removed = all.size(); removed > kept; removed--) {
      final int at = random.nextInt(removed);
      final Long nodeKey = all.set(at, all.get(removed - 1));
      assertTrue(writer.remove(list, nodeKey), () -> "removal of " + nodeKey);
      expected.remove(nodeKey);
    }
  }

  /** @return how many leaf pages the newest revision has */
  private static int everyRevision(final Path path, final IndexType type, final Index index,
      final List<List<TreeSet<Long>>> revisions) {
    Databases.clearGlobalCaches();
    int leaves = 0;
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision < revisions.size(); revision++) {
        try (JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx(revision)) {
          final StorageEngineReader storage = transaction.getStorageEngineReader();
          final IntFunction<NodeReferences> reader = index.reader(storage);
          for (int list = 0; list < LISTS; list++) {
            final NodeReferences stored = reader.apply(list);
            final String where = "revision " + revision + " of " + (revisions.size() - 1) + ", list " + list;
            assertArrayEquals(
                revisions.get(revision).get(list).stream().mapToLong(Long::longValue).toArray(), stored == null
                    ? new long[0]
                    : stored.toSortedArray(),
                where);
          }
          leaves = leafPages(storage, HOTInvariantValidator.resolveRootRef(storage, type, INDEX));
        }
      }
    }
    return leaves;
  }

  static int leafPages(final StorageEngineReader storage, final PageReference reference) {
    if (!(storage.loadHOTPage(reference) instanceof HOTIndirectPage node)) {
      return 1;
    }
    int leaves = 0;
    for (int child = 0; child < node.getNumChildren(); child++) {
      leaves += leafPages(storage, node.getChildReference(child));
    }
    return leaves;
  }

  private static List<TreeSet<Long>> empty() {
    final List<TreeSet<Long>> lists = new ArrayList<>(LISTS);
    for (int list = 0; list < LISTS; list++) {
      lists.add(new TreeSet<>());
    }
    return lists;
  }

  private static List<TreeSet<Long>> copy(final List<TreeSet<Long>> lists) {
    final List<TreeSet<Long>> copy = new ArrayList<>(LISTS);
    lists.forEach(list -> copy.add(new TreeSet<>(list)));
    return copy;
  }
}
