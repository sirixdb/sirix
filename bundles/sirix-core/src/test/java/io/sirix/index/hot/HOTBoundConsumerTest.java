package io.sirix.index.hot;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.IndexType;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.index.interval.HotOrderedStore;
import io.sirix.index.interval.ValidTimeKey;
import io.sirix.index.interval.ValidTimeKeySerializer;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

final class HOTBoundConsumerTest {
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void logicalRangesAcrossLeafBoundaries(final boolean xml, @TempDir final Path path) throws Exception {
    final var dbPath = path.resolve("db");
    if (xml) {
      Databases.createXmlDatabase(new DatabaseConfiguration(dbPath));
    } else {
      Databases.createJsonDatabase(new DatabaseConfiguration(dbPath));
    }
    try (var db = xml
        ? Databases.openXmlDatabase(dbPath)
        : Databases.openJsonDatabase(dbPath)) {
      db.createResource(ResourceConfiguration.newBuilder("res").build());
      try (var session = db.beginResourceSession("res")) {
        try (var trx = session.beginNodeTrx()) {
          populate(trx.getStorageEngineWriter());
          trx.commit();
        }
        try (var storage = session.beginStorageEngineReader()) {
          check(storage);
        }
      }
    }
  }

  private static void populate(final StorageEngineWriter storage) {
    final var paths = HOTLongIndexWriter.create(storage, IndexType.PATH, 0);
    final var names = HOTIndexWriter.create(storage, NameKeySerializer.INSTANCE, IndexType.NAME, 6);
    final var valid = HOTIndexWriter.create(storage, ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, 0);
    final var endpoints = new HotOrderedStore(ValidTimeKey.STORE_LOWER, valid, null);
    names.indexNodeKey(new QNm("a"), 1);
    names.indexNodeKey(new QNm("v"), 2);
    paths.indexNodeKey(0x6139, 1);
    paths.indexNodeKey(0x76c4, 2);
    endpoints.insert(0, 0x6139, 1);
    endpoints.insert(0, 0x76c4, 2);
    for (int i = 0; i < 513; i++) {
      names.indexNodeKey(new QNm(Character.toString('P' + i % 11) + i), i + 3);
      paths.indexNodeKey(0x5000 + (i * 977 % 4096), i + 3);
      endpoints.insert(0, 0x5000 + (i * 977 % 4096), i + 3);
    }
    names.indexNodeKey(new QNm("x"), 516);
    paths.indexNodeKey(0x787f, 516);
    endpoints.insert(0, 0x787f, 516);
  }

  private static void check(final StorageEngineReader storage) {
    final var names = HOTIndexReader.create(storage, NameKeySerializer.INSTANCE, IndexType.NAME, 6);
    final var valid = HOTIndexReader.create(storage, ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, 0);
    final var endpoints = new HotOrderedStore(ValidTimeKey.STORE_LOWER, null, valid);
    final List<Long> matches = new ArrayList<>();
    endpoints.scan(0, 0x6800, 0x7700, matches::add);
    // The logical PATH API has equality and iteration. Exercise ordered physical slots directly.
    final var paths = HOTLongIndexReader.create(storage, IndexType.PATH, 0);
    final List<Long> slots = new ArrayList<>();
    try (var trie = new HOTTrieReader(storage);
        var cursor = trie.range(paths.getRootReference(), pathPrefix(0x6800), pathPrefix(0x7700))) {
      while (cursor.hasNext()) {
        slots.add(ByteBuffer.wrap(cursor.next().keyBytes()).getLong() ^ Long.MIN_VALUE);
      }
    }
    assertAll(() -> assertEquals(List.of(0x76c4L), slots, "path slots"),
        () -> assertEquals(List.of(2L), matches, "endpoint range"), () -> checkNameRanges(names));
  }

  private static void checkNameRanges(final HOTIndexReader<QNm> names) {
    final List<String> all = new ArrayList<>();
    names.iterator().forEachRemaining(entry -> all.add(entry.getKey().getLocalName()));
    assertEquals(516, all.size());
    for (final boolean lower : new boolean[] {false, true}) {
      for (final boolean upper : new boolean[] {false, true}) {
        for (final String start : List.of("h", "v", "w")) {
          for (final String end : List.of("v", "w", "x")) {
            final List<String> expected = new ArrayList<>();
            for (final String name : all) {
              if ((name.compareTo(start) > 0 || lower && name.equals(start))
                  && (name.compareTo(end) < 0 || upper && name.equals(end))) {
                expected.add(name);
              }
            }
            final List<String> hits = new ArrayList<>();
            names.range(new QNm(start), new QNm(end), lower, upper)
                 .forEachRemaining(entry -> hits.add(entry.getKey().getLocalName()));
            assertEquals(expected, hits, () -> (lower
                ? "["
                : "(") + start + "," + end
                + (upper
                    ? "]"
                    : ")"));
          }
        }
      }
    }
  }

  private static byte[] pathPrefix(final long pcr) {
    return ByteBuffer.allocate(Long.BYTES).putLong(pcr ^ Long.MIN_VALUE).array();
  }
}
