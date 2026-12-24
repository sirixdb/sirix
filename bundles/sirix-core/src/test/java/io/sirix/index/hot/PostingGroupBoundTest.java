package io.sirix.index.hot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
import io.sirix.index.redblacktree.keyvalue.CASValue;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Range reads of a value index whose keys own several chunks and change slots, against a sorted
 * map.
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
  @Verifies("FMT-229")
  void anExcludedKeyIsLeftOutWithAllItsChunksAndChanges(final VersioningType versioning) {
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
            final HOTIndexWriter<CASValue> writer =
                HOTIndexWriter.create(trx.getStorageEngineWriter(), CASKeySerializer.INSTANCE, IndexType.CAS, 0);
            if (revision == 1) {
              fill(writer, model);
            } else {
              change(writer, model, revision);
            }
            trx.commit();
          }
          try (JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(revision)) {
            assertBounds(
                HOTIndexReader.create(trx.getStorageEngineReader(), CASKeySerializer.INSTANCE, IndexType.CAS, 0),
                model);
          }
        }
      }
    }
  }

  private static void fill(final HOTIndexWriter<CASValue> writer, final TreeMap<String, TreeSet<Long>> model) {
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
      for (final long key : keys) {
        writer.indexNodeKey(key(VALUES[v]), key);
      }
    }
  }

  private static void change(final HOTIndexWriter<CASValue> writer, final TreeMap<String, TreeSet<Long>> model,
      final int revision) {
    for (int v = 0; v < VALUES.length; v++) {
      final TreeSet<Long> keys = model.get(VALUES[v]);
      final long added = 7_000L + 10 * revision + v;
      writer.indexNodeKey(key(VALUES[v]), added);
      keys.add(added);
      final long removed = keys.first();
      assertTrue(writer.remove(key(VALUES[v]), removed));
      keys.remove(removed);
    }
  }

  private static void assertBounds(final HOTIndexReader<CASValue> reader, final TreeMap<String, TreeSet<Long>> model) {
    for (final String low : List.of("a", "aa", "ab", "b", "c", "d")) {
      for (final boolean lowIncluded : new boolean[] {false, true}) {
        assertGroups(model.tailMap(low, lowIncluded), reader.iteratorFrom(key(low), lowIncluded));
        assertGroups(model.headMap(low, lowIncluded), reader.iteratorTo(key(low), lowIncluded));
        for (final String high : VALUES) {
          if (low.compareTo(high) < 0) {
            assertGroups(model.subMap(low, lowIncluded, high, !lowIncluded),
                reader.range(key(low), key(high), lowIncluded, !lowIncluded));
          }
        }
      }
    }
  }

  private static void assertGroups(final Map<String, TreeSet<Long>> expected,
      final Iterator<Map.Entry<CASValue, NodeReferences>> actual) {
    final List<String> found = new ArrayList<>();
    while (actual.hasNext()) {
      final Map.Entry<CASValue, NodeReferences> group = actual.next();
      found.add(group.getKey().getAtomicValue().stringValue() + ' '
          + new TreeSet<>(group.getValue().getNodeKeys().stream().boxed().toList()));
    }
    assertEquals(expected.entrySet().stream().map(group -> group.getKey() + ' ' + group.getValue()).toList(), found);
  }

  private static CASValue key(final String value) {
    return new CASValue(new Str(value), Type.STR, 1);
  }
}
