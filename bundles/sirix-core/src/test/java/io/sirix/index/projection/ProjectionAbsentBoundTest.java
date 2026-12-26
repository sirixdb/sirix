package io.sirix.index.projection;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.index.projection.ProjectionIndexHOTStorage.RawBlobSlot;
import it.unimi.dsi.fastutil.longs.Long2ObjectRBTreeMap;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;

final class ProjectionAbsentBoundTest {
  @ParameterizedTest
  @CsvSource({"ROW_GROUP_MAJOR,true", "ROW_GROUP_MAJOR,false", "COLUMN_MAJOR,true", "COLUMN_MAJOR,false"})
  void descriptorScanCanStartInAGap(final ProjectionSlotLayout layout, final boolean xml, @TempDir final Path path)
      throws Exception {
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
          final var slots = new ProjectionIndexHOTStorage(trx.getStorageEngineWriter(), 0);
          final byte[] payload = {1};
          slots.putBlob(layout.descriptorSlot(0x6139), payload);
          slots.putBlob(layout.descriptorSlot(0x76c4), payload);
          for (int i = 0; i < 513; i++) {
            slots.putBlob(layout.descriptorSlot(0x5000 + (i * 977 % 4096)), payload);
          }
          slots.putBlob(layout.descriptorSlot(0x787f), payload);
          trx.commit();
        }
        try (var storage = session.beginStorageEngineReader()) {
          final var hits = new Long2ObjectRBTreeMap<RawBlobSlot>();
          ProjectionIndexHOTStorage.collectSlotsRange(storage, 0, layout, 516, 0x6800, 0x7700, hits, null);
          assertArrayEquals(new long[] {0x76c4}, hits.keySet().toLongArray());
        }
      }
    }
  }
}
