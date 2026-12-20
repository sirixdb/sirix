package io.sirix.page.pax;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.exception.SirixIOException;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.io.StorageType;
import io.sirix.page.ChunkedBodyConfig;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class IntegerHistoryWriterTest {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void ordinaryHistorySurvivesSiblingInsertsAndMixedUpdates(boolean enabled, @TempDir Path dir) {
    final Path path = dir.resolve("prices");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final long label, left, right;
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("items").storeIntegerHistory(enabled).build());
      try (var session = db.beginResourceSession("items"); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"label\":\"a\"}"), JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        label = writer.getNodeKey();
        writer.insertObjectRecordAsLeftSibling("left", new NumberValue(-7));
        assertTrue(writer.moveTo(label));
        assertTrue(writer.moveToLeftSibling());
        left = writer.getNodeKey();
        assertTrue(writer.moveTo(label));
        writer.insertObjectRecordAsRightSibling("right", new NumberValue(Long.MAX_VALUE));
        assertTrue(writer.moveTo(label));
        assertTrue(writer.moveToRightSibling());
        right = writer.getNodeKey();
        writer.commit();
        assertTrue(writer.moveTo(label));
        writer.setStringValue("b");
        assertTrue(writer.moveTo(right));
        writer.setNumberValue(0);
        assertTrue(writer.moveTo(left));
        writer.remove();
        writer.commit();
      }
    }
    try (var db = Databases.openJsonDatabase(path);
        var session = db.beginResourceSession("items");
        var pin = session.beginStorageEngineReader(2)) {
      for (long key : new long[] {left, right, label})
        assertArrayEquals(new int[] {1, 2}, RecordRevisionsLookup.revisionsFor(pin, key));
      final var reader = new CoveringLongHistory(pin, 1024);
      assertTrue(reader.tryRead(left, 1));
      assertEquals(-7, reader.value());
      assertFalse(reader.tryRead(left, 2));
      assertTrue(reader.tryRead(right, 1));
      assertEquals(Long.MAX_VALUE, reader.value());
      assertTrue(reader.tryRead(right, 2));
      assertEquals(0, reader.value());
      assertEquals(enabled
          ? 0
          : 4, reader.fallbacks());
    }
  }

  @Test
  void jacksonNumbersUseTheirOwnSignedValuesAndOneInlineRead(@TempDir Path dir) throws Exception {
    final Path path = dir.resolve("prices");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("items")
                                             .storageType(StorageType.FILE_CHANNEL)
                                             .storeIntegerHistory(true)
                                             .build());
      try (var session = db.beginResourceSession("items");
          var writer = session.beginNodeTrx();
          var parser = JacksonJsonShredder.createStringParser("{\"a\":-17,\"b\":4294967296,\"c\":0.5}")) {
        new JacksonJsonShredder.Builder(writer, parser, InsertPosition.AS_FIRST_CHILD).commitAfterwards()
                                                                                      .build()
                                                                                      .call();
      }
    }
    try (var db = Databases.openJsonDatabase(path);
        var session = db.beginResourceSession("items");
        var pin = session.beginStorageEngineReader(1)) {
      final var reader = new CoveringLongHistory(pin, 1024);
      reader.prepare(0, 2, 3, 4);
      assertTrue(reader.tryRead(2, 1));
      assertEquals(-17, reader.value());
      assertTrue(reader.tryRead(3, 1));
      assertEquals(4294967296L, reader.value());
      assertEquals(0, reader.fallbacks());
      assertEquals(2, reader.fragmentReads());
      if (!ChunkedBodyConfig.enabled())
        assertEquals(2, reader.inlineReads());
      assertFalse(reader.tryRead(4, 1));
      assertEquals(1, reader.fallbacks());
      assertFalse(reader.tryRead(0, 1));
    }
  }

  @Test
  void invalidSettingsAreRefusedOnReopen(@TempDir Path dir) throws IOException {
    final Path path = dir.resolve("prices");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("items").storeIntegerHistory(true).build());
    }
    final Path resource = path.resolve("resources/items");
    final Path settings = resource.resolve("ressetting.obj");
    final String original = Files.readString(settings);
    final String option = "\"storeIntegerHistory\":true";
    assertTrue(original.contains(option));
    for (final String invalid : new String[] {original.replace(option, option + "," + option),
        original.replace(option, "\"storeIntegerHistory\":1"),
        original.replace("\"storeNodeHistory\":true", "\"storeNodeHistory\":false")}) {
      Files.writeString(settings, invalid);
      assertThrows(SirixIOException.class, () -> ResourceConfiguration.deserialize(resource));
    }
  }
}
