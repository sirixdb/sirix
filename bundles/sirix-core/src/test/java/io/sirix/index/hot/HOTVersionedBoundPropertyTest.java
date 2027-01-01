package io.sirix.index.hot;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.StorageEngineReader;
import io.sirix.index.IndexType;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.index.hot.reader.HOTTrieReader.LowerBoundResult;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import net.jqwik.api.lifecycle.AddLifecycleHook;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** LB1–LB7 on PATH slots. Deleting the only posting leaves a physical key with an empty value. */
@AddLifecycleHook(ExhaustiveStructuralChecks.class)
final class HOTVersionedBoundPropertyTest {
  @Property(tries = 4)
  void boundsFollowTheSelectedRevision(@ForAll final long seed) throws IOException {
    for (final VersioningType version : VersioningType.values()) {
      exercise(version, new Random(seed));
    }
  }

  private static void exercise(final VersioningType version, final Random random) throws IOException {
    final var directory = Files.createTempDirectory("hot-bounds");
    final var dbPath = directory.resolve("db");
    final List<TreeMap<byte[], Boolean>> snapshots = new ArrayList<>();
    final TreeMap<byte[], Boolean> slots = new TreeMap<>(Arrays::compareUnsigned);
    Databases.createJsonDatabase(new DatabaseConfiguration(dbPath));
    try {
      try (var db = Databases.openJsonDatabase(dbPath)) {
        db.createResource(ResourceConfiguration.newBuilder("res").versioningApproach(version).build());
        try (var session = db.beginResourceSession("res")) {
          for (int revision = 1; revision <= 3; revision++) {
            try (var trx = session.beginNodeTrx()) {
              final var storage = trx.getStorageEngineWriter();
              final var writer = HOTLongIndexWriter.create(storage, IndexType.PATH, 0);
              if (revision == 1) {
                put(writer, slots, 0x6139);
                put(writer, slots, 0x76c4);
                while (slots.size() < 515) {
                  put(writer, slots, 0x5000 + random.nextInt(4096));
                }
                put(writer, slots, 0x787f);
              } else {
                for (int i = 0; i < 80; i++) {
                  final int key = random.nextInt(65536);
                  put(writer, slots, key);
                  if (random.nextBoolean()) {
                    assertTrue(writer.remove(key, key));
                    slots.put(keyBytes(key), false);
                  }
                }
              }
              check(storage, slots, random);
              snapshots.add(new TreeMap<>(slots));
              trx.commit();
            }
          }
        }
      }
      try (var db = Databases.openJsonDatabase(dbPath); var session = db.beginResourceSession("res")) {
        for (int revision = snapshots.size(); revision > 0; revision--) {
          try (var storage = session.beginStorageEngineReader(revision)) {
            check(storage, snapshots.get(revision - 1), random);
          }
        }
      }
    } finally {
      Databases.removeDatabase(dbPath);
      Files.delete(directory);
    }
  }

  private static void put(final HOTLongIndexWriter writer, final TreeMap<byte[], Boolean> slots, final int key) {
    writer.indexNodeKey(key, key);
    slots.put(keyBytes(key), true);
  }

  private static byte[] keyBytes(final int key) {
    return ByteBuffer.allocate(12).putLong(Long.MIN_VALUE ^ key).putInt(0).array();
  }

  private static void check(final StorageEngineReader storage, final TreeMap<byte[], Boolean> slots,
      final Random random) {
    final var index = HOTLongIndexReader.create(storage, IndexType.PATH, 0);
    final PageReference root = index.getRootReference();
    try (var trie = new HOTTrieReader(storage)) {
      checkProbe(trie, root, slots, keyBytes(0x6800));
      assertTrue(trie.getPathDepth() > 0);
      for (final byte[] key : slots.keySet()) {
        checkProbe(trie, root, slots, key);
      }
      for (int i = 0; i < 64; i++) {
        final byte[] from = keyBytes(random.nextInt(65536));
        final byte[] to = keyBytes(random.nextInt(65536));
        checkProbe(trie, root, slots, from);
        checkProbe(trie, root, slots, Arrays.copyOf(from, random.nextInt(from.length)));
        try (var cursor = trie.range(root, from, to)) {
          for (final byte[] key : slots.tailMap(from).keySet()) {
            if (Arrays.compareUnsigned(key, to) > 0) {
              break;
            }
            assertTrue(cursor.hasNext());
            assertArrayEquals(key, cursor.next().keyBytes());
          }
          assertFalse(cursor.hasNext());
        }
      }
    }
    final List<Long> live = new ArrayList<>();
    slots.forEach((key, present) -> {
      if (present) {
        live.add(ByteBuffer.wrap(key).getLong() ^ Long.MIN_VALUE);
      }
    });
    final List<Long> actual = new ArrayList<>();
    index.iterator().forEachRemaining(entry -> actual.add(entry.getKey()));
    assertEquals(live, actual);
  }

  private static void checkProbe(final HOTTrieReader trie, final PageReference root,
      final TreeMap<byte[], Boolean> slots, final byte[] key) {
    final byte[] padded = Arrays.copyOf(key, key.length + 1);
    padded[key.length] = -1;
    assertBound(slots.ceilingKey(key), trie.lowerBound(root, key));
    assertBound(slots.ceilingKey(key), trie.lowerBound(root, padded, key.length));
    assertBound(slots.higherKey(key), trie.upperBound(root, key));
    assertBound(slots.higherKey(key), trie.upperBound(root, padded, key.length));
  }

  private static void assertBound(final byte[] expected, final LowerBoundResult result) {
    assertArrayEquals(expected, result.leaf == null
        ? null
        : result.leaf.getKey(result.indexInLeaf));
  }
}
