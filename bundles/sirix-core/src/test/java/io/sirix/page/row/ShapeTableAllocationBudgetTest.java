/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.io.StorageType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** FMT-267 and FMT-271: a read of a loaded table and the lookup of a known shape allocate 0 bytes. */
@Isolated
@Verifies("FMT-267")
@Verifies("FMT-271")
final class ShapeTableAllocationBudgetTest {

  private static final int OPERATIONS = 20_000;
  private static final int SHAPES = 300;

  @TempDir
  Path directory;

  @Test
  void readingALoadedTableAllocatesNothing() throws Exception {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder("resource").storageType(StorageType.FILE_CHANNEL).build());
      try (final JsonResourceSession session = database.beginResourceSession("resource")) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertObjectAsFirstChild();
          for (int name = 0; name < SHAPES; name++) {
            ShapeFixture.add(writer.getStorageEngineWriter().shapeAppender(), ShapeFixture.named(name));
          }
          writer.commit();
        }
        try (final StorageEngineReader reader = session.beginStorageEngineReader(1)) {
          final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
              "a read of a loaded shape table", OPERATIONS, 3, (operations, plantedObjects) -> {
                long names = 0;
                for (int i = 0; i < operations; i++) {
                  final ShapeTable table = reader.shapes();
                  final int shape = i % table.size();
                  final long[] entries = table.entries();
                  final int end = table.firstLong(shape) + table.records(shape) * ShapeEntry.LONGS;
                  for (int at = table.firstLong(shape); at < end; at += ShapeEntry.LONGS) {
                    names += ShapeEntry.nameKey(entries[at + ShapeEntry.NAME]);
                  }
                  if (i < plantedObjects) {
                    ZeroAllocationBudget.plant();
                  }
                }
                return names;
              });
          long expected = 0;
          for (int i = 0; i < OPERATIONS; i++) {
            expected += i % SHAPES;
          }
          assertEquals(expected, windows.results()[0]);
        }
      }
    }
  }

  @Test
  void lookingUpTheKnownShapesOfAPageAllocatesNothing() throws Exception {
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    final long[][] shapes = new long[SHAPES][];
    for (int name = 0; name < SHAPES; name++) {
      ShapeFixture.add(appender, ShapeFixture.named(name));
      shapes[name] = ShapeFixture.named(name).longs();
    }
    final ShapeBatch batch = new ShapeBatch();
    final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
        "the lookup of the shapes of a page", OPERATIONS, 3, (operations, plantedObjects) -> {
          long numbers = 0;
          for (int i = 0; i < operations; i++) {
            batch.clear();
            for (int shape = 0; shape < 5; shape++) {
              final long[] longs = shapes[(i + shape) % SHAPES];
              System.arraycopy(longs, 0, batch.entries, batch.nextLong(), longs.length);
              batch.add(longs.length / ShapeEntry.LONGS);
            }
            appender.find(batch);
            if (!appender.addNew(batch)) {
              return -1;
            }
            numbers += batch.numbers[4];
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return numbers;
        });
    long expected = 0;
    for (int i = 0; i < OPERATIONS; i++) {
      expected += (i + 4) % SHAPES;
    }
    assertEquals(expected, windows.results()[0]);
  }
}
