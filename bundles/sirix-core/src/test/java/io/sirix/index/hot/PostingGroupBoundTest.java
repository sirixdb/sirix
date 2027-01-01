package io.sirix.index.hot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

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
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.interval.ValidTimeKey;
import io.sirix.index.interval.ValidTimeKeySerializer;
import io.sirix.index.redblacktree.keyvalue.CASValue;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Range reads of a value index and of a valid-time index whose keys own several chunks and change
 * slots, against a sorted map.
 */
final class PostingGroupBoundTest {
  private static final String[] VALUES = {"a", "ab", "b", "bb", "c"};
  private static final int CHUNK = 1 << 16;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-235")
  void anExcludedValueIsLeftOutWithAllItsChunksAndChanges(final VersioningType versioning) {
    assertBoundsOfEveryRevision(versioning, IndexType.CAS, CASKeySerializer.INSTANCE,
        value -> new CASValue(new Str(value), Type.STR, 1), key -> key.getAtomicValue().stringValue());
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-235")
  void anExcludedTimeIsLeftOutWithAllItsChunksAndChanges(final VersioningType versioning) {
    // The text's bytes as a number of three digits to the base 256 keep the order of the texts.
    assertBoundsOfEveryRevision(versioning, IndexType.VALIDTIME, ValidTimeKeySerializer.INSTANCE,
        value -> new ValidTimeKey(ValidTimeKey.STORE_LOWER, 5, (long) value.charAt(0) << Byte.SIZE | (value.length() > 1
            ? value.charAt(1)
            : 0)),
        key -> (char) (key.endpoint() >>> Byte.SIZE) + ((key.endpoint() & 0xff) == 0
            ? ""
            : String.valueOf((char) (key.endpoint() & 0xff))));
  }

  /** A stored key of nothing but a chunk number has no value to report, and what follows it has. */
  @Test
  @Verifies("FMT-235")
  void aChunkWithoutAKeyIsLeftOutOfAScan() {
    final HOTKeySerializer<String> texts = new HOTKeySerializer<>() {
      @Override
      public int serialize(final String key, final byte[] dest, final int offset) {
        for (int i = 0; i < key.length(); i++) {
          dest[offset + i] = (byte) key.charAt(i);
        }
        return key.length();
      }

      @Override
      public int maxSerializedLength(final String key) {
        return key.length();
      }

      @Override
      public String deserialize(final byte[] bytes, final int offset, final int length) {
        return new String(bytes, offset, length, StandardCharsets.ISO_8859_1);
      }
    };
    final Path file = directory.resolve("empty");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(file)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").storeDiffs(false).build());
      try (JsonResourceSession session = database.beginResourceSession("resource");
          JsonNodeTrx trx = session.beginNodeTrx()) {
        final HOTIndexWriter<String> writer =
            HOTIndexWriter.create(trx.getStorageEngineWriter(), texts, IndexType.CAS, 0);
        writer.indexNodeKey("", 5);
        writer.indexNodeKey("aaaa", 7);
        writer.indexNodeKey("bbbb", 9);
        final List<String> found = new ArrayList<>();
        HOTIndexReader.create(trx.getStorageEngineReader(), texts, IndexType.CAS, 0)
                      .iterator()
                      .forEachRemaining(entry -> found.add(entry.getKey() + entry.getValue().getNodeKeys()));
        assertEquals(List.of("aaaa{7}", "bbbb{9}"), found);
      }
    }
  }

  /**
   * Work budget of a scan: the slot a group starts with gives the group its key and is not compared
   * with it, so each key is compared once, with the group in front of it.
   */
  @Test
  @Verifies("FMT-236")
  void aScanComparesEachKeyOnce() {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    final int count = 300;
    final SplittableRandom random = new SplittableRandom(11);
    final Path file = directory.resolve("scan");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(file)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").storeDiffs(false).build());
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        try (JsonNodeTrx trx = session.beginNodeTrx()) {
          final HOTIndexWriter<CASValue> writer =
              HOTIndexWriter.create(trx.getStorageEngineWriter(), CASKeySerializer.INSTANCE, IndexType.CAS, 0);
          for (int i = 0; i < count; i++) {
            // Texts too long for bit columns, which a leaf stores as bytes.
            final StringBuilder text = new StringBuilder();
            for (int c = 0; c < 80; c++) {
              text.append((char) (' ' + random.nextInt(95)));
            }
            writer.indexNodeKey(new CASValue(new Str(text.toString()), Type.STR, 1), i);
          }
          trx.commit();
        }
      }
      // Read the stored leaves, not the slots that the transaction left in the cache.
      Databases.clearGlobalCaches();
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        try (JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx()) {
          final Iterator<Map.Entry<CASValue, NodeReferences>> groups =
              HOTIndexReader.create(trx.getStorageEngineReader(), CASKeySerializer.INSTANCE, IndexType.CAS, 0)
                            .iterator();
          final long before = wordsRead();
          int found = 0;
          for (; groups.hasNext(); found++) {
            groups.next();
          }
          assertEquals(count, found);
          // The first word decides almost every comparison of such texts.
          final long probes = wordsRead() - before;
          assertTrue(probes > count / 2 && probes <= count + count / 10, probes + " words for " + count + " keys");
        }
      }
    }
  }

  /** Key words read by searches and by comparisons of two stored keys, which are counted apart. */
  private static long wordsRead() {
    return HOTLeafPage.suffixProbeReads() + HOTLeafPage.packedComparisonReads();
  }

  private <K extends Comparable<? super K>> void assertBoundsOfEveryRevision(final VersioningType versioning,
      final IndexType type, final HOTKeySerializer<K> serializer, final Function<String, K> key,
      final Function<K, String> text) {
    final Path file = directory.resolve("bounds");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(file)));
    final TreeMap<String, TreeSet<Long>> model = new TreeMap<>();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .storeDiffs(false)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        for (int revision = 1; revision <= 4; revision++) {
          try (JsonNodeTrx trx = session.beginNodeTrx()) {
            final HOTIndexWriter<K> writer = HOTIndexWriter.create(trx.getStorageEngineWriter(), serializer, type, 0);
            if (revision == 1) {
              fill(writer, model, key);
            } else {
              change(writer, model, key, revision);
            }
            trx.commit();
          }
          try (JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(revision)) {
            assertBounds(HOTIndexReader.create(trx.getStorageEngineReader(), serializer, type, 0), model, key, text);
          }
        }
      }
    }
  }

  private static <K extends Comparable<? super K>> void fill(final HOTIndexWriter<K> writer,
      final TreeMap<String, TreeSet<Long>> model, final Function<String, K> key) {
    for (int v = 0; v < VALUES.length; v++) {
      final TreeSet<Long> keys = new TreeSet<>();
      for (final int chunk : new int[] {0, 1, 5}) {
        // More than a plain posting holds in the first chunk, a few in the others.
        for (int i = 0; i < (chunk == 0
            ? 200
            : 3); i++) {
          keys.add((long) chunk * CHUNK + 11 * i + v);
        }
      }
      model.put(VALUES[v], keys);
      for (final long nodeKey : keys) {
        writer.indexNodeKey(key.apply(VALUES[v]), nodeKey);
      }
    }
  }

  private static <K extends Comparable<? super K>> void change(final HOTIndexWriter<K> writer,
      final TreeMap<String, TreeSet<Long>> model, final Function<String, K> key, final int revision) {
    for (int v = 0; v < VALUES.length; v++) {
      final TreeSet<Long> keys = model.get(VALUES[v]);
      final long added = 7_000L + 10 * revision + v;
      writer.indexNodeKey(key.apply(VALUES[v]), added);
      keys.add(added);
      final long removed = keys.first();
      assertTrue(writer.remove(key.apply(VALUES[v]), removed));
      keys.remove(removed);
    }
  }

  private static <K extends Comparable<? super K>> void assertBounds(final HOTIndexReader<K> reader,
      final TreeMap<String, TreeSet<Long>> model, final Function<String, K> key, final Function<K, String> text) {
    for (final String low : List.of("a", "aa", "ab", "b", "c", "d")) {
      for (final boolean lowIncluded : new boolean[] {false, true}) {
        assertGroups(model.tailMap(low, lowIncluded), reader.iteratorFrom(key.apply(low), lowIncluded), text);
        assertGroups(model.headMap(low, lowIncluded), reader.iteratorTo(key.apply(low), lowIncluded), text);
        for (final String high : VALUES) {
          if (low.compareTo(high) < 0) {
            assertGroups(model.subMap(low, lowIncluded, high, !lowIncluded),
                reader.range(key.apply(low), key.apply(high), lowIncluded, !lowIncluded), text);
          }
        }
      }
    }
  }

  private static <K extends Comparable<? super K>> void assertGroups(final Map<String, TreeSet<Long>> expected,
      final Iterator<Map.Entry<K, NodeReferences>> actual, final Function<K, String> text) {
    final List<String> found = new ArrayList<>();
    while (actual.hasNext()) {
      final Map.Entry<K, NodeReferences> group = actual.next();
      found.add(
          text.apply(group.getKey()) + ' ' + new TreeSet<>(group.getValue().getNodeKeys().stream().boxed().toList()));
    }
    assertEquals(expected.entrySet().stream().map(group -> group.getKey() + ' ' + group.getValue()).toList(), found);
  }
}
