package io.sirix.page.pax;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class CoveringLongHistoryTest {
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void coversCompleteHistoriesOnly(StorageType type, @TempDir Path dir) throws Exception {
    Path path = dir.resolve("db"), file = dir.resolve("cover");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path); var index = new CoveringLongHistory(file, 4096, 3, 2)) {
      db.createResource(ResourceConfiguration.newBuilder("items").storageType(type).storeNodeHistory(true).build());
      try (var s = db.beginResourceSession("items"); var w = s.beginNodeTrx()) {
        w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"price\":10}"), JsonNodeTrx.Commit.NO);
        w.commit();
        try (var old = s.beginStorageEngineReader(1)) {
          assertEquals(1, index.refresh(old));
          assertEquals(0, index.refresh(old));
          var prior = index.reader(old, 4096);
          assertTrue(prior.tryRead(2, 1));
          assertEquals(10, prior.value());
          assertEquals(1, prior.blocksRead());
          assertTrue(w.moveTo(2));
          w.setNumberValue(9007199254740993L);
          w.commit();
          try (var pin = s.beginStorageEngineReader(2)) {
            var stale = index.reader(pin, 4096);
            assertTrue(stale.tryRead(2, 2));
            assertEquals(9007199254740993L, stale.value());
            assertEquals(0, stale.blocksRead());
            assertEquals(1, index.refresh(pin));
          }
          assertTrue(prior.tryRead(2, 1));
          assertEquals(10, prior.value());
        }
        assertTrue(w.moveTo(2));
        w.remove();
        w.commit();
        try (var pin = s.beginStorageEngineReader(3)) {
          assertEquals(1, index.refresh(pin));
        }
        w.commit();
        try (var pin = s.beginStorageEngineReader(4)) {
          assertEquals(0, index.refresh(pin));
        }
        assertTrue(w.moveTo(1));
        w.insertObjectRecordAsFirstChild("price", new NumberValue(-23));
        assertEquals(3, w.getNodeKey());
        w.commit();
        try (var pin = s.beginStorageEngineReader(5)) {
          assertEquals(1, index.refresh(pin));
          var reader = index.reader(pin, 4096);
          assertEquals(0, reader.blocksRead());
          assertTrue(reader.tryRead(2, 2));
          assertEquals(9007199254740993L, reader.value());
          assertFalse(reader.tryRead(2, 3));
          assertFalse(reader.tryRead(2, 5));
          assertFalse(reader.tryRead(3, 4));
          assertThrows(IllegalStateException.class, reader::value);
          assertTrue(reader.tryRead(3, 5));
          assertEquals(-23, reader.value());
          assertEquals(1, reader.blocksRead());
          assertEquals(0, reader.fallbacks());
          assertThrows(IllegalArgumentException.class, () -> reader.tryRead(3, 6));
          var small = index.reader(pin, 4095);
          assertTrue(small.tryRead(2, 1));
          assertEquals(10, small.value());
          assertEquals(1, small.fallbacks());
          byte[] bytes = Files.readAllBytes(file);
          bytes[90] ^= 1;
          Files.write(file, bytes);
          var bad = index.reader(pin, 4096);
          assertTrue(bad.tryRead(3, 5));
          assertEquals(-23, bad.value());
          assertEquals(1, bad.fallbacks());
        }
        w.revertTo(1);
        w.commit();
        try (var pin = s.beginStorageEngineReader(6)) {
          assertEquals(0, index.refresh(pin));
          var reader = index.reader(pin, 4096);
          assertTrue(reader.tryRead(2, 6));
          assertEquals(10, reader.value());
          assertTrue(reader.tryRead(3, 5));
          assertEquals(-23, reader.value());
          assertEquals(2, reader.fallbacks());
        }
      }
    }
  }

  @Test
  void validateBeforeCreatingFile(@TempDir Path dir) {
    var file = dir.resolve("cover");
    assertThrows(IllegalArgumentException.class, () -> new CoveringLongHistory(file, 4095, 1));
    assertThrows(IllegalArgumentException.class, () -> new CoveringLongHistory(file, 4096, 1, 1));
    assertThrows(IllegalArgumentException.class, () -> new CoveringLongHistory(file, 4096, -1));
    assertFalse(Files.exists(file));
  }

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void reopenOnlyTheExactHistoryAndKeyOrder(StorageType type, @TempDir Path dir) throws Exception {
    Path path = dir.resolve("db"), file = dir.resolve("sealed");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("items").storageType(type).storeNodeHistory(true).build());
      try (var s = db.beginResourceSession("items");
          var w = s.beginNodeTrx();
          var index = new CoveringLongHistory(file, 8192, 3, 2)) {
        w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":11,\"b\":23}"), JsonNodeTrx.Commit.NO);
        w.commit();
        try (var pin = s.beginStorageEngineReader(1);
            var tight = new CoveringLongHistory(dir.resolve("small"), 4096, 2)) {
          index.refresh(pin);
          tight.refresh(pin);
          assertThrows(IllegalArgumentException.class, () -> tight.seal(pin));
          assertEquals(4096, Files.size(dir.resolve("small")));
          index.seal(pin);
          assertThrows(IllegalStateException.class, () -> index.refresh(pin));
        }
      }
    }
    try (var db = Databases.openJsonDatabase(path);
        var s = db.beginResourceSession("items");
        var w = s.beginNodeTrx();
        var old = s.beginStorageEngineReader(1)) {
      assertThrows(IOException.class, () -> CoveringLongHistory.open(old, file, 8192, 2, 3));
      try (var index = CoveringLongHistory.open(old, file, 8192, 3, 2)) {
        var read = index.reader(old, 4096);
        assertTrue(read.tryRead(2, 1));
        assertEquals(11, read.value());
        assertTrue(read.tryRead(3, 1));
        assertEquals(23, read.value());
        assertEquals(1, read.blocksRead());
        assertEquals(0, read.fallbacks());
        assertThrows(IllegalStateException.class, () -> index.refresh(old));
        assertTrue(w.moveTo(2));
        w.setNumberValue(33);
        w.commit();
        try (var tip = s.beginStorageEngineReader(2)) {
          assertThrows(IOException.class, () -> CoveringLongHistory.open(tip, file, 8192, 3, 2));
          var fallback = index.reader(tip, 4096);
          assertTrue(fallback.tryRead(2, 2));
          assertEquals(33, fallback.value());
          assertEquals(1, fallback.fallbacks());
        }
      }
      byte[] bytes = Files.readAllBytes(file);
      bytes[bytes.length - 1] ^= 1;
      Files.write(file, bytes);
      assertThrows(IOException.class, () -> CoveringLongHistory.open(old, file, 8192, 3, 2));
      Files.write(file, new byte[4096]);
      assertThrows(IOException.class, () -> CoveringLongHistory.open(old, file, 8192, 3, 2));
    }
  }

  @Test
  void partialHistoryCannotCoverAnOlderValueOrDisplaceItsNeighbour(@TempDir Path dir) throws Exception {
    final Path path = dir.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path);
        var index = new CoveringLongHistory(dir.resolve("index"), 4096, 2, 3)) {
      db.createResource(ResourceConfiguration.newBuilder("items").storeNodeHistory(true).build());
      try (var s = db.beginResourceSession("items"); var w = s.beginNodeTrx()) {
        w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":1,\"b\":23}"), JsonNodeTrx.Commit.NO);
        w.commit();
        for (int rev = 2; rev <= 338; rev++) {
          assertTrue(w.moveTo(2));
          w.setNumberValue(rev);
          w.commit();
        }
        try (var pin = s.beginStorageEngineReader(338)) {
          assertEquals(1, index.refresh(pin));
          final var read = index.reader(pin, 4096);
          assertTrue(read.tryRead(2, 337));
          assertEquals(337, read.value());
          assertTrue(read.tryRead(2, 338));
          assertEquals(338, read.value());
          assertEquals(2, read.fallbacks());
          assertTrue(read.tryRead(3, 338));
          assertEquals(23, read.value());
          assertEquals(2, read.fallbacks());
          assertEquals(1, read.blocksRead());
        }
      }
    }
  }

  @Test
  void exactFallbackForTypeChangeAndForeignSession(@TempDir Path dir) throws Exception {
    final Path path = dir.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path);
        var index = new CoveringLongHistory(dir.resolve("index"), 4096, 2)) {
      for (final String name : new String[] {"a", "b"}) {
        db.createResource(ResourceConfiguration.newBuilder(name).storeNodeHistory(true).build());
        try (var s = db.beginResourceSession(name); var w = s.beginNodeTrx()) {
          w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"v\":12}"), JsonNodeTrx.Commit.NO);
          w.commit();
          assertTrue(w.moveTo(2));
          w.setNumberValue(2.5);
          w.commit();
          assertTrue(w.moveTo(2));
          w.setNumberValue(name.equals("a")
              ? Long.MIN_VALUE
              : 33L);
          w.commit();
          try (var pin = s.beginStorageEngineReader(3)) {
            if (name.equals("a")) {
              assertEquals(1, index.refresh(pin));
            } else {
              assertThrows(IllegalArgumentException.class, () -> index.refresh(pin));
            }
            final var reader = index.reader(pin, 4096);
            assertTrue(reader.tryRead(2, 1));
            assertEquals(12, reader.value());
            assertFalse(reader.tryRead(2, 2));
            assertTrue(reader.tryRead(2, 3));
            assertEquals(name.equals("a")
                ? Long.MIN_VALUE
                : 33L, reader.value());
            assertEquals(3, reader.fallbacks());
            assertFalse(reader.tryRead(5, 2));
            assertThrows(IllegalArgumentException.class, () -> reader.tryRead(-1, 1));
            assertThrows(IllegalArgumentException.class, () -> index.reader(pin, -1));
          }
        }
      }
    }
  }

  @Test
  void evictionKeepsTheRightKeyAndRevision(@TempDir Path dir) throws IOException {
    final Path path = dir.resolve("db"), file = dir.resolve("cover");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final long[] keys = new long[1025];
    for (int i = 0; i < keys.length; i++) {
      keys[i] = i + 2;
    }
    try (var db = Databases.openJsonDatabase(path); var index = new CoveringLongHistory(file, 1 << 20, keys)) {
      db.createResource(ResourceConfiguration.newBuilder("items").storeNodeHistory(true).build());
      try (var s = db.beginResourceSession("items"); var w = s.beginNodeTrx()) {
        final StringBuilder json = new StringBuilder("{");
        for (int i = 0; i < keys.length; i++) {
          if (i > 0)
            json.append(',');
          json.append("\"k").append(i).append("\":").append(i + 20);
        }
        w.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append('}').toString()),
            JsonNodeTrx.Commit.NO);
        w.commit();
        try (var pin = s.beginStorageEngineReader(1)) {
          assertEquals(35, index.refresh(pin));
        }
        assertTrue(w.moveTo(1026));
        w.setNumberValue(77);
        w.commit();
        try (var pin = s.beginStorageEngineReader(2)) {
          assertEquals(1, index.refresh(pin));
          final var reader = index.reader(pin, 4096);
          assertTrue(reader.tryRead(2, 2));
          assertEquals(20, reader.value());
          assertTrue(reader.tryRead(1026, 1));
          assertEquals(1044, reader.value());
          assertTrue(reader.tryRead(1026, 2));
          assertEquals(77, reader.value());
          assertTrue(reader.tryRead(2, 1));
          assertEquals(20, reader.value());
          assertEquals(3, reader.blocksRead());
          assertEquals(0, reader.fallbacks());
          index.seal(pin);
          // 34 groups of 30 one-event values plus a partial group fit into three pages.
          final long size = 3 * 4100L + 35 * 2 + 32;
          assertEquals(size, Files.size(file));
          assertThrows(IOException.class, () -> CoveringLongHistory.open(pin, file, size - 1, keys));
          try (var saved = CoveringLongHistory.open(pin, file, size, keys)) {
            var packed = saved.reader(pin, 4096);
            for (int i = 0; i < keys.length; i++) {
              assertTrue(packed.tryRead(keys[i], 1));
              assertEquals(i + 20, packed.value());
            }
            assertEquals(3, packed.blocksRead());
            assertTrue(packed.tryRead(1026, 2));
            assertEquals(77, packed.value());
            assertEquals(0, packed.fallbacks());
            assertTrue(packed.tryRead(2, 1));
            assertEquals(20, packed.value());
            assertEquals(4, packed.blocksRead());
          }
          byte[] bytes = Files.readAllBytes(file);
          bytes[3 * 4096 + 3] ^= 1;
          Files.write(file, bytes);
          assertThrows(IOException.class, () -> CoveringLongHistory.open(pin, file, size, keys));
          bytes[3 * 4096 + 3] ^= 1;
          bytes[73] ^= 1;
          Files.write(file, bytes);
          try (var saved = CoveringLongHistory.open(pin, file, size, keys)) {
            var damaged = saved.reader(pin, 4096);
            assertTrue(damaged.tryRead(2, 1));
            assertEquals(20, damaged.value());
            assertEquals(1, damaged.fallbacks());
          }
          final long[] reordered = keys.clone();
          reordered[0] = 3;
          reordered[1] = 2;
          assertThrows(IOException.class, () -> CoveringLongHistory.open(pin, file, 1 << 20, reordered));
          Files.write(file, new byte[0]);
          assertTrue(reader.tryRead(1026, 2));
          assertEquals(77, reader.value());
          assertEquals(1, reader.fallbacks());
        }
      }
    }
  }

  @Test
  void packedWidthsPreserveSignedValuesAndAbsence(@TempDir Path dir) throws IOException {
    final Path path = dir.resolve("db"), file = dir.resolve("cover");
    final long[] values = {Short.MIN_VALUE, Short.MAX_VALUE, 0, Integer.MIN_VALUE, Integer.MAX_VALUE, 32768, -32769,
        Long.MAX_VALUE, Long.MIN_VALUE + 1, 2147483648L, -2147483649L};
    final int[] slots = {2, 1, 0, 33, 32, 31, 30, 63, 62, 61, 60};
    final long[] keys = new long[90];
    for (int i = 0; i < keys.length; i++) {
      keys[i] = Long.MAX_VALUE - i;
    }
    final StringBuilder json = new StringBuilder("{");
    for (int i = 0; i < values.length; i++) {
      keys[slots[i]] = i + 2;
      if (i > 0)
        json.append(',');
      json.append("\"v").append(i).append("\":").append(values[i]);
    }
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path); var index = new CoveringLongHistory(file, 16384, keys)) {
      db.createResource(ResourceConfiguration.newBuilder("items").storeNodeHistory(true).build());
      try (var s = db.beginResourceSession("items"); var w = s.beginNodeTrx()) {
        w.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append('}').toString()),
            JsonNodeTrx.Commit.NO);
        w.commit();
        assertTrue(w.moveTo(2));
        w.remove();
        w.commit();
        try (var pin = s.beginStorageEngineReader(2)) {
          assertEquals(3, index.refresh(pin));
          var prior = index.reader(pin, 4096);
          index.seal(pin);
          assertTrue(prior.tryRead(2, 1));
          assertEquals(Short.MIN_VALUE, prior.value());
          assertEquals(1, prior.fallbacks());
          assertEquals(4138, Files.size(file));
          try (var saved = CoveringLongHistory.open(pin, file, 4138, keys)) {
            for (var reader : new CoveringLongHistory.Reader[] {index.reader(pin, 4096), saved.reader(pin, 4096)}) {
              for (int i = 0; i < values.length; i++) {
                assertTrue(reader.tryRead(i + 2, 1));
                assertEquals(values[i], reader.value());
              }
              assertFalse(reader.tryRead(2, 2));
              assertEquals(1, reader.blocksRead());
              assertEquals(0, reader.fallbacks());
              assertFalse(reader.tryRead(12_345, 1));
              assertEquals(1, reader.fallbacks());
            }
          }
        }
      }
    }
  }

  @Test
  void corruptSourceCannotBeSealed(@TempDir Path dir) throws IOException {
    final Path path = dir.resolve("db"), file = dir.resolve("cover");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path); var index = new CoveringLongHistory(file, 8192, 2)) {
      db.createResource(ResourceConfiguration.newBuilder("items").storeNodeHistory(true).build());
      try (var s = db.beginResourceSession("items"); var w = s.beginNodeTrx()) {
        w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"v\":12}"), JsonNodeTrx.Commit.NO);
        w.commit();
        try (var pin = s.beginStorageEngineReader(1)) {
          index.refresh(pin);
          Files.write(file, new byte[4096]);
          assertThrows(IOException.class, () -> index.seal(pin));
          assertThrows(IOException.class, () -> CoveringLongHistory.open(pin, file, 8192, 2));
          var reader = index.reader(pin, 4096);
          assertTrue(reader.tryRead(2, 1));
          assertEquals(12, reader.value());
          assertEquals(1, reader.fallbacks());
        }
      }
    }
  }

  @Test
  void sameFieldNameHasThreeSeparateHistories(@TempDir Path dir) throws IOException {
    final Path path = dir.resolve("db"), file = dir.resolve("cover");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("items").storeNodeHistory(true).build());
      try (var session = db.beginResourceSession("items"); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"price\":0}"), JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        final long product = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long[] keys = {writer.getNodeKey(), 0, 0};
        writer.commit();
        for (int i = 1; i < keys.length; i++) {
          assertTrue(writer.moveTo(keys[i - 1]));
          writer.remove();
          writer.commit();
          assertTrue(writer.moveTo(product));
          writer.insertObjectRecordAsFirstChild("price", new NumberValue(i * 100));
          keys[i] = writer.getNodeKey();
          assertTrue(keys[i] > keys[i - 1]);
          writer.commit();
        }
        try (var pin = session.beginStorageEngineReader(5)) {
          try (var index = new CoveringLongHistory(file, 8192, keys)) {
            index.refresh(pin);
            index.seal(pin);
          }
          try (var saved = CoveringLongHistory.open(pin, file, Files.size(file), keys)) {
            var reader = saved.reader(pin, 4096);
            for (int i = 0; i < keys.length; i++) {
              for (int revision = 1; revision <= 5; revision++) {
                if (revision == 2 * i + 1) {
                  assertTrue(reader.tryRead(keys[i], revision));
                  assertEquals(i * 100, reader.value());
                } else {
                  assertFalse(reader.tryRead(keys[i], revision));
                  assertThrows(IllegalStateException.class, reader::value);
                }
              }
            }
            assertEquals(1, reader.blocksRead());
            assertEquals(0, reader.fallbacks());
          }
        }
      }
    }
  }
}
