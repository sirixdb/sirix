package io.sirix.index.hot;

import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.interval.ValidTimeKey;
import io.sirix.index.interval.ValidTimeKeySerializer;
import io.sirix.index.redblacktree.keyvalue.CASValue;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.index.hot.page.HOTLeafPage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class PostingDeltaRollbackTest {
  private static final ValidTimeKey LIST = new ValidTimeKey((byte) 0, 1, 2);

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void rollbackRestoresTheBaseAndLiveDeltasAcrossAFold(final VersioningType versioningType) {
    exercise(versioningType, IndexType.CAS, CASKeySerializer.INSTANCE, new CASValue(new Str("hot\0"), Type.STR, 1));
    exercise(versioningType, IndexType.VALIDTIME, ValidTimeKeySerializer.INSTANCE, new ValidTimeKey((byte) 0, 1, 2));
  }

  private <K extends Comparable<? super K>> void exercise(final VersioningType versioningType, final IndexType type,
      final HOTKeySerializer<K> serializer, final K key) {
    final Path path = directory.resolve(type.name());
    final TreeSet<Long> expected = new TreeSet<>();
    final List<long[]> snapshots = new ArrayList<>();
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    final long foldsBefore = HOTIndexWriter.postingDeltaFolds();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .versioningApproach(versioningType)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .storeDiffs(false)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        try (JsonNodeTrx trx = session.beginNodeTrx()) {
          final HOTBulkIndexLoader<K> loader =
              HOTIndexWriter.create(trx.getStorageEngineWriter(), serializer, type, 0).createBulkLoader();
          for (int i = 0; i < 400; i++) {
            loader.add(key, posting(i));
            expected.add(posting(i));
          }
          loader.flush();
          trx.commit();
          snapshots.add(keys(expected));
        }
        try (JsonNodeTrx trx = session.beginNodeTrx()) {
          final HOTIndexWriter<K> writer = HOTIndexWriter.create(trx.getStorageEngineWriter(), serializer, type, 0);
          for (int i = 0; i < PostingDeltas.FOLD_BOUND - 1; i++) {
            writer.indexNodeKey(key, posting(400 + i));
            expected.add(posting(400 + i));
          }
          trx.commit();
          snapshots.add(keys(expected));
        }
        try (JsonNodeTrx trx = session.beginNodeTrx()) {
          final HOTIndexWriter<K> writer = HOTIndexWriter.create(trx.getStorageEngineWriter(), serializer, type, 0);
          writer.indexNodeKey(key, posting(450)); // folds the committed live deltas
          assertEquals(foldsBefore + 1, HOTIndexWriter.postingDeltaFolds());
          assertTrue(writer.remove(key, 0));
          final TreeSet<Long> uncommitted = new TreeSet<>(expected);
          uncommitted.add(posting(450));
          uncommitted.remove(0L);
          assertArrayEquals(keys(uncommitted), requireNonNull(writer.get(key, SearchMode.EQUAL)).toSortedArray());
          trx.rollback();
        }
        assertRevisions(session, serializer, type, key, snapshots);
        try (JsonNodeTrx trx = session.beginNodeTrx()) {
          final HOTIndexWriter<K> writer = HOTIndexWriter.create(trx.getStorageEngineWriter(), serializer, type, 0);
          assertArrayEquals(keys(expected), requireNonNull(writer.get(key, SearchMode.EQUAL)).toSortedArray());
          writer.indexNodeKey(key, posting(451)); // folds the restored live deltas again
          expected.add(posting(451));
          trx.commit();
          snapshots.add(keys(expected));
        }
        assertRevisions(session, serializer, type, key, snapshots);
        // Shrink through the hot threshold, empty the chunk, then reuse its tombstoned slots.
        try (JsonNodeTrx trx = session.beginNodeTrx()) {
          final HOTIndexWriter<K> writer = HOTIndexWriter.create(trx.getStorageEngineWriter(), serializer, type, 0);
          for (final long nodeKey : keys(expected)) {
            assertTrue(writer.remove(key, nodeKey));
          }
          expected.clear();
          trx.commit();
          snapshots.add(keys(expected));
        }
        assertRevisions(session, serializer, type, key, snapshots);
        try (JsonNodeTrx trx = session.beginNodeTrx()) {
          final HOTIndexWriter<K> writer = HOTIndexWriter.create(trx.getStorageEngineWriter(), serializer, type, 0);
          for (int i = 0; i < 450; i++) {
            writer.indexNodeKey(key, posting(i));
            expected.add(posting(i));
          }
          trx.commit();
          snapshots.add(keys(expected));
        }
        assertRevisions(session, serializer, type, key, snapshots);
      }
    }
    assertTrue(HOTIndexWriter.postingDeltaFolds() - foldsBefore >= 2, "both transactions must cross the fold");
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("resource")) {
      assertRevisions(session, serializer, type, key, snapshots);
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void anotherWriterCannotLeaveTheDecodedBaseStale(final VersioningType versioningType) {
    final ValidTimeKey key = new ValidTimeKey((byte) 0, 1, 2);
    final ValidTimeKeySerializer serializer = ValidTimeKeySerializer.INSTANCE;
    final Path path = directory.resolve("aliases");
    final TreeSet<Long> expected = new TreeSet<>();
    final List<long[]> snapshots = new ArrayList<>();
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .versioningApproach(versioningType)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .storeDiffs(false)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        try (JsonNodeTrx trx = session.beginNodeTrx()) {
          final HOTBulkIndexLoader<ValidTimeKey> loader =
              HOTIndexWriter.create(trx.getStorageEngineWriter(), serializer, IndexType.VALIDTIME, 0)
                            .createBulkLoader();
          for (int i = 0; i < 400; i++) {
            loader.add(key, posting(i));
            expected.add(posting(i));
          }
          loader.flush();
          trx.commit();
          snapshots.add(keys(expected));
        }
        try (JsonNodeTrx trx = session.beginNodeTrx()) {
          final HOTIndexWriter<ValidTimeKey> first =
              HOTIndexWriter.create(trx.getStorageEngineWriter(), serializer, IndexType.VALIDTIME, 0);
          final HOTIndexWriter<ValidTimeKey> second =
              HOTIndexWriter.create(trx.getStorageEngineWriter(), serializer, IndexType.VALIDTIME, 0);
          first.indexNodeKey(key, posting(400)); // decode the original base
          expected.add(posting(400));
          for (int i = 401; i < 400 + PostingDeltas.FOLD_BOUND; i++) {
            second.indexNodeKey(key, posting(i)); // replace the base through the other writer
            expected.add(posting(i));
          }
          assertTrue(first.remove(key, posting(402)), "the first writer must observe the newly folded base");
          assertTrue(first.remove(key, posting(401)));
          expected.remove(posting(402));
          expected.remove(posting(401));
          final byte[] beforeMarker = baseMarker(first, key);
          // The next fold keeps both cardinality and serialized size unchanged.
          final int replaced = PostingDeltas.FOLD_BOUND / 2 - 2;
          for (int i = 1; i <= replaced; i++) {
            assertTrue(second.remove(key, posting(i)));
            expected.remove(posting(i));
          }
          for (int i = 1; i <= replaced + 2; i++) {
            final long next = posting(i <= replaced
                ? i
                : 400 + i - replaced) + 1;
            second.indexNodeKey(key, next);
            expected.add(next);
          }
          final byte[] afterMarker = baseMarker(second, key);
          assertEquals(NodeReferencesSerializer.referencedKey(beforeMarker, 0),
              NodeReferencesSerializer.referencedKey(afterMarker, 0), "same side-map reference key");
          assertEquals(NodeReferencesSerializer.referencedPayloadLength(beforeMarker, 0),
              NodeReferencesSerializer.referencedPayloadLength(afterMarker, 0), "same serialized payload length");
          assertNotEquals(NodeReferencesSerializer.referencedPayloadHash(beforeMarker, 0),
              NodeReferencesSerializer.referencedPayloadHash(afterMarker, 0), "different side-page contents");
          assertTrue(first.remove(key, posting(1) + 1), "decoded-base reuse must compare the resolved payload");
          expected.remove(posting(1) + 1);
          assertArrayEquals(keys(expected), requireNonNull(first.get(key, SearchMode.EQUAL)).toSortedArray());
          assertArrayEquals(keys(expected), requireNonNull(second.get(key, SearchMode.EQUAL)).toSortedArray());
          trx.commit();
          snapshots.add(keys(expected));
        }
        assertRevisions(session, serializer, IndexType.VALIDTIME, key, snapshots);
      }
    }
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("resource")) {
      assertRevisions(session, serializer, IndexType.VALIDTIME, key, snapshots);
    }
  }

  /**
   * A long list counts two bytes for each key and 59 more, whatever it takes. With the bound of 256 bytes, one of 98 keys
   * is changed where it lies; of one with 99 keys the changes are deltas, and the fold puts it on a side page.
   */
  @ParameterizedTest
  @ValueSource(ints = {1, 15, 440})
  @Verifies("FMT-269")
  void aListGetsDeltasAndASidePageByTheNumberOfItsKeys(final int gap) {
    final ValidTimeKey key = new ValidTimeKey((byte) 0, 1, 2);
    final int cold = (PostingDeltas.HOT_CHUNK_BYTES - 60) / 2;
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(directory)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").storeDiffs(false).build());
      try (JsonResourceSession session = database.beginResourceSession("resource");
          JsonNodeTrx trx = session.beginNodeTrx()) {
        final HOTIndexWriter<ValidTimeKey> writer = HOTIndexWriter.create(trx.getStorageEngineWriter(),
            ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, 0);
        final HOTBulkIndexLoader<ValidTimeKey> loader = writer.createBulkLoader();
        final TreeSet<Long> expected = new TreeSet<>();
        for (long posting = 0; posting < cold * (long) gap; posting += gap) {
          loader.add(key, posting);
          expected.add(posting);
        }
        loader.flush();

        add(writer, key, expected, cold * (long) gap);
        assertInline(writer, key, cold + 1, "changed where it lies");
        for (int i = 1; i < PostingDeltas.FOLD_BOUND; i++) {
          add(writer, key, expected, (cold + i) * (long) gap);
          assertInline(writer, key, cold + 1, "delta " + i);
        }
        add(writer, key, expected, (cold + PostingDeltas.FOLD_BOUND) * (long) gap);
        baseMarker(writer, key);
        assertArrayEquals(keys(expected), requireNonNull(writer.get(key, SearchMode.EQUAL)).toSortedArray());
      }
    }
  }

  @FunctionalInterface
  private interface ListTest {
    void run(HOTIndexWriter<ValidTimeKey> writer, Set<Long> expected, JsonNodeTrx trx);
  }

  /** One store with one writer, whose bound for deltas counts {@code hotChunkBytes}, and one list. */
  private void withList(final int hotChunkBytes, final int count, final int gap,
      final ListTest test) {
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(directory)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").storeDiffs(false).build());
      try (JsonResourceSession session = database.beginResourceSession("resource");
          JsonNodeTrx trx = session.beginNodeTrx()) {
        final HOTIndexWriter<ValidTimeKey> writer = HOTIndexWriter.create(trx.getStorageEngineWriter(),
            ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, 0, hotChunkBytes, PostingDeltas.FOLD_BOUND);
        final HOTBulkIndexLoader<ValidTimeKey> loader = writer.createBulkLoader();
        final Set<Long> expected = new TreeSet<>();
        for (long posting = 0; posting < count * (long) gap; posting += gap) {
          loader.add(LIST, posting);
          expected.add(posting);
        }
        loader.flush();
        test.run(writer, expected, trx);
      }
    }
  }

  @Test
  @Verifies("FMT-269")
  void aListThatCountsTheBoundIsHotAndIsFoldedToASidePage() {
    withList(59 + 2 * 99, 99, 15, (writer, expected, trx) -> {
      for (int i = 0; i < PostingDeltas.FOLD_BOUND / 2; i++) {
        add(writer, LIST, expected, 15L * i + 1);
        assertInline(writer, LIST, 99, "a delta");
        assertTrue(writer.remove(LIST, 15L * i));
        expected.remove(15L * i);
      }
      assertEquals(99, expected.size());
      baseMarker(writer, LIST);
      assertArrayEquals(keys(expected), requireNonNull(writer.get(LIST, SearchMode.EQUAL)).toSortedArray());
    });
  }

  /**
   * The bound is that of the writer, not of the store: a list on a side page may be below the bound of the next writer. It
   * is changed on its page until it reaches that bound, and deltas that wait for it still count.
   */
  @Test
  @Verifies("FMT-269")
  void aListOnASidePageBelowTheBoundGetsDeltasOnceItReachesIt() {
    withList(200, 80, 15, (writer, expected, trx) -> {
      for (int i = 0; i < PostingDeltas.FOLD_BOUND; i++) {
        add(writer, LIST, expected, 15L * i + 1);
      }
      baseMarker(writer, LIST);
      final HOTIndexWriter<ValidTimeKey> next = HOTIndexWriter.create(trx.getStorageEngineWriter(),
          ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, 0);
      final long deltas = HOTIndexWriter.postingDeltaWrites();
      for (int i = 0; i < 3; i++) {
        add(next, LIST, expected, 15L * i + 2);
        add(next, LIST, expected, 15L * i + 1);
      }
      assertEquals(99, expected.size());
      assertEquals(deltas, HOTIndexWriter.postingDeltaWrites(), "changes of the page");
      add(next, LIST, expected, 2_000);
      assertEquals(deltas + 1, HOTIndexWriter.postingDeltaWrites(), "a delta beside the page");
      assertArrayEquals(keys(expected), requireNonNull(next.get(LIST, SearchMode.EQUAL)).toSortedArray());
    });
  }

  @Test
  @Verifies("FMT-269")
  void deltasBesideAListBelowTheBoundStillCount() {
    withList(200, 80, 15, (writer, expected, trx) -> {
      for (int i = 0; i < PostingDeltas.FOLD_BOUND; i++) {
        add(writer, LIST, expected, 15L * i + 1);
      }
      baseMarker(writer, LIST);
      add(writer, LIST, expected, 2_000);
      final HOTIndexWriter<ValidTimeKey> next = HOTIndexWriter.create(trx.getStorageEngineWriter(),
          ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, 0);
      final long deltas = HOTIndexWriter.postingDeltaWrites();
      add(next, LIST, expected, 2_000);
      assertEquals(deltas, HOTIndexWriter.postingDeltaWrites(), "it is there");
      assertTrue(next.remove(LIST, 2_000));
      expected.remove(2_000L);
      assertEquals(deltas + 1, HOTIndexWriter.postingDeltaWrites());
      assertArrayEquals(keys(expected), requireNonNull(next.get(LIST, SearchMode.EQUAL)).toSortedArray());
    });
  }

  @Test
  void aKeyAboveAllOthersIsFoundAgainAfterItCame() {
    withList(PostingDeltas.HOT_CHUNK_BYTES, 200, 15, (writer, expected, trx) -> {
      add(writer, LIST, expected, 5_000);
      add(writer, LIST, expected, 5_000);
      assertInline(writer, LIST, 200, "deltas");
      assertTrue(writer.remove(LIST, 5_000));
      expected.remove(5_000L);
      assertArrayEquals(keys(expected), requireNonNull(writer.get(LIST, SearchMode.EQUAL)).toSortedArray());
    });
  }

  @ParameterizedTest(name = "a damaged list of {0} keys gets no deltas")
  @ValueSource(ints = {40, 400})
  @Verifies("FMT-269")
  void aDamagedListGetsNoDeltas(final int count) {
    withList(PostingDeltas.HOT_CHUNK_BYTES, count, 15, (writer, expected, trx) -> {
      final byte[] composite = new byte[ValidTimeKeySerializer.KEY_BYTES + Integer.BYTES];
      ValidTimeKeySerializer.INSTANCE.serialize(LIST, composite, 0);
      final HOTLeafPage leaf = requireNonNull(writer.acquireLeafForRead(composite, composite.length));
      try {
        final int index = leaf.findEntry(composite);
        final byte[] damaged = leaf.copyStoredValue(index);
        // The second key twice, or the second block where the first one begins. The last key stays as it is.
        System.arraycopy(damaged, count == 40
            ? 10
            : 5, damaged, count == 40
                ? 18
                : 9, count == 40
                    ? 8
                    : 2);
        assertTrue(leaf.updateValue(index, damaged));
      } finally {
        writer.releaseLeafReadGuard(leaf, null);
      }
      assertThrows(IllegalArgumentException.class, () -> writer.indexNodeKey(LIST, 15L * count));
    });
  }

  private static void add(final HOTIndexWriter<ValidTimeKey> writer, final ValidTimeKey key, final Set<Long> expected,
      final long posting) {
    writer.indexNodeKey(key, posting);
    expected.add(posting);
  }

  private static void assertInline(final HOTIndexWriter<ValidTimeKey> writer, final ValidTimeKey key, final int count,
      final String when) {
    final byte[] base = base(writer, key);
    assertEquals(count, NodeReferencesSerializer.chunkCount(base, 0, base.length), when);
  }

  /** Gaps of 150 and 100: a posting that moves by one changes no width and no length of the stored list. */
  private static long posting(final int index) {
    return 125L * index + (index % 2 == 0
        ? 0
        : 25);
  }

  private static byte[] baseMarker(final HOTIndexWriter<ValidTimeKey> writer, final ValidTimeKey key) {
    final byte[] marker = base(writer, key);
    assertTrue(NodeReferencesSerializer.isReferenced(marker, 0, marker.length));
    return marker;
  }

  private static byte[] base(final HOTIndexWriter<ValidTimeKey> writer, final ValidTimeKey key) {
    final byte[] composite = new byte[ValidTimeKeySerializer.KEY_BYTES + Integer.BYTES];
    ValidTimeKeySerializer.INSTANCE.serialize(key, composite, 0);
    final HOTLeafPage leaf = requireNonNull(writer.acquireLeafForRead(composite, composite.length));
    try {
      return leaf.copyStoredValue(leaf.findEntry(composite));
    } finally {
      writer.releaseLeafReadGuard(leaf, null);
    }
  }

  private static long[] keys(final Set<Long> keys) {
    return keys.stream().mapToLong(Long::longValue).toArray();
  }

  private static <K extends Comparable<? super K>> void assertRevisions(final JsonResourceSession session,
      final HOTKeySerializer<K> serializer, final IndexType type, final K key, final List<long[]> snapshots) {
    for (int i = 0; i < snapshots.size(); i++) {
      try (JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(i + 1)) {
        final HOTIndexReader<K> reader = HOTIndexReader.create(trx.getStorageEngineReader(), serializer, type, 0);
        final NodeReferences references = reader.get(key, SearchMode.EQUAL);
        assertArrayEquals(snapshots.get(i), references == null
            ? new long[0]
            : references.toSortedArray());
      }
    }
  }
}
