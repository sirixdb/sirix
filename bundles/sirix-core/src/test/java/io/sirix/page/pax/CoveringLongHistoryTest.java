package io.sirix.page.pax;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class CoveringLongHistoryTest {
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void versionedWithDocument(VersioningType policy, @TempDir Path dir) throws IOException {
    for (var storage : new StorageType[] {StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED}) {
      final Path path = dir.resolve(storage.name());
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      final long original, replacement, third;
      try (var db = Databases.openJsonDatabase(path)) {
        db.createResource(ResourceConfiguration.newBuilder("items")
                                               .storageType(storage)
                                               .versioningApproach(policy)
                                               .storeIntegerHistory(true)
                                               .build());
        try (var s = db.beginResourceSession("items"); var w = s.beginNodeTrx()) {
          w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"price\":0}"), JsonNodeTrx.Commit.NO);
          w.moveToDocumentRoot();
          assertTrue(w.moveToFirstChild());
          final long parent = w.getNodeKey();
          assertTrue(w.moveToFirstChild());
          original = w.getNodeKey();
          w.commit();
          try (var first = s.beginStorageEngineReader(1)) {
            var pinned = new CoveringLongHistory(first, 4096);
            assertTrue(w.moveTo(original));
            w.setNumberValue(33);
            w.rollback();
            assertEquals(1, s.getMostRecentRevisionNumber());
            assertTrue(w.moveTo(original));
            w.setNumberValue(65536);
            w.setNumberValue(Long.MAX_VALUE);
            w.commit();
            assertTrue(pinned.tryRead(original, 1));
            assertEquals(0, pinned.value());
            assertArrayEquals(new int[] {1}, RecordRevisionsLookup.revisionsFor(first, original));
            assertThrows(IllegalArgumentException.class, () -> pinned.tryRead(original, 2));
            w.commit();
            for (int i = 0; i < 2; i++) {
              assertTrue(w.moveTo(parent));
              assertTrue(w.moveToFirstChild());
              w.remove();
              w.commit();
              assertTrue(w.moveTo(parent));
              w.insertObjectRecordAsFirstChild("price", new NumberValue(i == 0
                  ? -32769L
                  : Long.MIN_VALUE));
              w.commit();
            }
            assertTrue(w.moveTo(parent));
            assertTrue(w.moveToFirstChild());
            third = w.getNodeKey();
            try (var c = s.beginNodeReadOnlyTrx(5)) {
              assertTrue(c.moveTo(parent));
              assertTrue(c.moveToFirstChild());
              replacement = c.getNodeKey();
            }
            assertTrue(original < replacement && replacement < third);
          }
        }
      }
      try (var db = Databases.openJsonDatabase(path);
          var s = db.beginResourceSession("items");
          var pin = s.beginStorageEngineReader(7)) {
        assertTrue(s.getResourceConfig().storeIntegerHistory());
        try (var files = Files.list(s.getResourceConfig().resourcePath.resolve("data"))) {
          assertEquals(List.of("sirix.data", "sirix.revisions"),
              files.map(file -> file.getFileName().toString()).sorted().toList());
        }
        assertArrayEquals(new int[] {1, 2, 2, 4}, RecordRevisionsLookup.revisionsFor(pin, original));
        var read = new CoveringLongHistory(pin, 4096);
        read.prepare(third, original, replacement);
        assertFalse(read.tryRead(third, 1));
        if (policy == VersioningType.SLIDING_SNAPSHOT)
          assertEquals(0, read.historiesLoaded());
        for (long key : new long[] {original, replacement, third}) {
          for (int revision = 1; revision <= 7; revision++) {
            try (var c = s.beginNodeReadOnlyTrx(revision)) {
              boolean found = c.moveTo(key);
              assertEquals(found, read.tryRead(key, revision));
              if (found)
                assertEquals(c.getNumberValue().longValue(), read.value());
              else
                assertThrows(IllegalStateException.class, read::value);
            }
          }
        }
        assertEquals(0, read.fallbacks());
        assertEquals(3, read.historiesLoaded());
        assertTrue(read.historyBytes() <= 4096);
        read.clearValues();
        assertEquals(0, read.historyBytes());
        assertTrue(read.tryRead(third, 7));
        assertEquals(Long.MIN_VALUE, read.value());
        if (policy == VersioningType.SLIDING_SNAPSHOT)
          assertTrue(read.fragmentReads() > 0);
        try (var old = s.beginStorageEngineReader(3)) {
          var before = new CoveringLongHistory(old, 4096);
          assertTrue(before.tryRead(original, 3));
          assertEquals(Long.MAX_VALUE, before.value());
          assertEquals(0, before.fallbacks());
        }
        try (var writer = s.beginNodeTrx()) {
          writer.revertTo(1);
          writer.commit();
        }
        try (var reverted = s.beginStorageEngineReader(8)) {
          var after = new CoveringLongHistory(reverted, 4096);
          assertTrue(after.tryRead(original, 8));
          assertEquals(0, after.value());
          assertTrue(after.tryRead(third, 7));
          assertEquals(Long.MIN_VALUE, after.value());
          assertEquals(2, after.fallbacks());
        }
      }
    }
  }

  @Test
  void preparedKeysUseTheirOwnFragmentsAndPin(@TempDir Path dir) throws IOException {
    final Path path = dir.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("items")
                                             .storageType(StorageType.FILE_CHANNEL)
                                             .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                             .maxNumberOfRevisionsToRestore(32)
                                             .storeIntegerHistory(true)
                                             .build());
      try (var s = db.beginResourceSession("items"); var writer = s.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":10,\"b\":20,\"c\":30}"),
            JsonNodeTrx.Commit.NO);
        writer.commit();
        for (int i = 2; i <= 4; i++) {
          assertTrue(writer.moveTo(i));
          writer.setNumberValue(-i);
          writer.commit();
        }
        final CoveringLongHistory read;
        try (var pin = s.beginStorageEngineReader(4)) {
          read = new CoveringLongHistory(pin, 0);
          read.prepare();
          read.prepare(Long.MAX_VALUE, 4, 2, 3, 3);
          assertTrue(writer.moveTo(2));
          writer.setNumberValue(99);
          writer.commit();
          for (int i = 2; i <= 4; i++) {
            assertTrue(read.tryRead(i, i - 1));
            assertEquals((i - 1) * 10, read.value());
            assertTrue(read.tryRead(i, 4));
            assertEquals(-i, read.value());
          }
          assertEquals(6, read.fragmentReads());
          assertEquals(6, read.historiesLoaded());
          assertEquals(0, read.historyBytes());
          assertEquals(0, read.fallbacks());
          assertFalse(read.tryRead(2, 0));
          assertThrows(IllegalStateException.class, read::value);
          assertThrows(IllegalArgumentException.class, () -> read.prepare(-1));
          assertThrows(IllegalArgumentException.class, () -> read.tryRead(-1, 1));
          assertThrows(IllegalArgumentException.class, () -> read.tryRead(2, -1));
          assertThrows(IllegalArgumentException.class, () -> read.tryRead(2, 5));
        }
        assertThrows(IllegalStateException.class, () -> read.prepare(2));
        assertThrows(IllegalStateException.class, () -> read.tryRead(2, 1));
        try (var latest = s.beginStorageEngineReader(5)) {
          var current = new CoveringLongHistory(latest, 36);
          current.prepare(2);
          assertTrue(current.tryRead(2, 5));
          assertEquals(99, current.value());
          assertEquals(36, current.historyBytes());
          assertTrue(current.tryRead(3, 4));
          assertEquals(36, current.historyBytes());
          assertTrue(current.tryRead(2, 4));
          assertEquals(-2, current.value());
          assertEquals(1, current.fragmentReads());
          current.clearValues();
          assertThrows(IllegalStateException.class, current::value);
          assertTrue(current.tryRead(2, 5));
          assertEquals(2, current.fragmentReads());
          assertEquals(36, current.historyBytes());
        }
      }
    }
  }

  @Test
  void exactWhenUncovered(@TempDir Path dir) throws IOException {
    assertThrows(IllegalArgumentException.class,
        () -> ResourceConfiguration.newBuilder("disabled").storeNodeHistory(false).storeIntegerHistory(true).build());
    final Path path = dir.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      for (boolean enabled : new boolean[] {true, false}) {
        final String name = Boolean.toString(enabled);
        db.createResource(ResourceConfiguration.newBuilder(name).storeIntegerHistory(enabled).build());
        try (var s = db.beginResourceSession(name); var w = s.beginNodeTrx()) {
          w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":10}"), JsonNodeTrx.Commit.NO);
          w.commit();
          assertTrue(w.moveTo(2));
          w.setNumberValue(1.5);
          w.commit();
          try (var pin = s.beginStorageEngineReader(2)) {
            var reader = new CoveringLongHistory(pin, 4096);
            assertTrue(reader.tryRead(2, 1));
            assertEquals(10, reader.value());
            assertFalse(reader.tryRead(2, 2));
            assertEquals(2, reader.fallbacks());
            assertThrows(IllegalArgumentException.class, () -> new CoveringLongHistory(pin, -1));
            assertThrows(IllegalArgumentException.class, () -> new CoveringLongHistory(w.getStorageEngineReader(), 12));
          }
        }
      }
    }
  }
}
