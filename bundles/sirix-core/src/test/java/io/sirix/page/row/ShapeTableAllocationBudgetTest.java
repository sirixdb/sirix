/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import com.sun.management.ThreadMXBean;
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
import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import io.sirix.page.SlottedPages;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
  @SlottedPages("the table has the shapes of this test and none of the page that holds the object")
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

  /** A page that is declined because of its shapes pays for them, which is done for each such page. */
  @Test
  void decliningAPageForItsShapesAllocatesNothing() throws Exception {
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    final RowBytes scratch = new RowBytes(1 << 16);
    final ShapeBatch[] pages = new ShapeBatch[256];
    for (int page = 0; page < pages.length; page++) {
      final List<ShapeFixture.Entry> entries = new ArrayList<>();
      for (int recordIndex = 0; recordIndex < 1_000; recordIndex++) {
        entries.add(ShapeFixture.Entry.leaf(51, 0, recordIndex == 0
            ? ShapeFixture.LANE
            : ShapeFixture.NONE, recordIndex == 0
                ? ShapeFixture.LANE
                : ShapeFixture.NONE, recordIndex == 0
                    ? ShapeFixture.LANE
                    : ShapeFixture.NONE, page, 0));
      }
      pages[page] = new ShapeBatch();
      ShapeFixture.batch(pages[page], new ShapeFixture.Shape(entries));
    }
    // The table of the accounts comes with the first of them.
    assertFalse(appender.isWorth(pages[0], 1, scratch));
    ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "declining a page for its shapes", 500, 3,
        (operations, plantedObjects) -> {
          long declined = 0;
          for (int i = 0; i < operations; i++) {
            if (!appender.isWorth(pages[i % pages.length], 1, scratch)) {
              declined++;
            }
            if (i < plantedObjects) {
              ZeroAllocationBudget.plant();
            }
          }
          return declined;
        });
  }

  /**
   * A thousand shapes of 48 records take 1.6 MB in memory and more than 100 kB as they are stored. A reader of a page that names the
   * first of them pays 12 bytes for the place of each shape and for the pieces in which it reads (FMT-267).
   */
  @Test
  void aPageThatNamesOneShapeOfAThousandDoesNotPayForTheOthers() {
    final long least = bytesToLoad(new int[] {0});
    assertTrue(least <= 28_000, least + " bytes for one shape");
  }

  /**
   * The same for pages that name some more, so that the reader has seen enough to know how many records the table has. A shape of 48 records
   * takes 1,728 bytes, and a store that grows by doubling has copied each of them once and has room for as many again.
   */
  @Test
  void whatTheReaderPaysGrowsWithTheShapesThatItWasAskedFor() {
    for (final int named : new int[] {40, 100, 300}) {
      final int[] numbers = new int[named];
      for (int i = 0; i < named; i++) {
        numbers[i] = i;
      }
      final long least = bytesToLoad(numbers);
      assertTrue(least <= 28_000 + 4L * named * 1_728, least + " bytes for " + named + " shapes");
    }
  }

  /** A page names several shapes at once, and the room for them is made once: 36 bytes for each record, an eighth to spare. */
  @Test
  void aPageThatNamesSeveralShapesTakesTheRoomForThemOnce() {
    final long one = bytesOfAPage(1);
    for (final int named : new int[] {5, 12, 25}) {
      final long several = bytesOfAPage(named);
      assertTrue(several - one <= (named - 1) * 1_728L * 9 / 8 + 2_000, several + " bytes for " + named + " shapes, " + one + " for one");
    }
  }

  private static long bytesOfAPage(final int named) {
    final int[] numbers = new int[named];
    for (int i = 0; i < named; i++) {
      numbers[i] = named - 1 - i;
    }
    return bytesToLoad(numbers, table -> assertTrue(table.with(numbers, named).has(0)));
  }

  /** A reader may keep what it was given while others load more. It is told of no shape that its arrays do not have. */
  @Test
  void aStoreThatSomebodyKeepsNamesOnlyTheShapesThatItHas() {
    final ShapeTable table = tableOfAThousand();
    final List<ShapeStore> kept = new ArrayList<>();
    kept.add(table.store());
    for (int asked = 0; asked < 1_000; asked += 7) {
      kept.add(table.with(asked));
    }
    int refused = 0;
    for (final ShapeStore store : kept) {
      for (int shape = 0; shape < 1_000; shape++) {
        if (store.has(shape)) {
          final int at = ShapeStore.firstLongOf(store.directory[shape]);
          assertEquals(48, ShapeStore.recordsOf(store.directory[shape]));
          for (int recordIndex = 0; recordIndex < 48; recordIndex++) {
            assertEquals(shape + recordIndex, ShapeEntry.nameKey(store.entries[at + recordIndex * ShapeEntry.LONGS
                + ShapeEntry.NAME]));
          }
        } else {
          refused++;
        }
      }
    }
    assertTrue(refused > 1_000, "every store has every shape");
  }

  /** A reader that needs all of them does not end with a store of twice their size. */
  @Test
  void aStoreForAllShapesIsNotTwiceAsLarge() {
    final int[] numbers = new int[1_000];
    for (int i = 0; i < numbers.length; i++) {
      numbers[i] = i;
    }
    final ShapeTable table = tableOfAThousand();
    for (final int number : numbers) {
      assertEquals(48, table.records(number));
    }
    assertTrue(table.entries().length <= 48_000 * ShapeEntry.LONGS * 3 / 2, table.entries().length + " longs");
  }

  private static long bytesToLoad(final int[] numbers) {
    return bytesToLoad(numbers, _ -> {
    });
  }

  private static long bytesToLoad(final int[] numbers, final Consumer<ShapeTable> first) {
    final ShapeAppender appender = aThousand();
    final ShapeTablePage page = appender.page();
    assertTrue(page.storedShapes().byteSize() > 100_000);
    final PageReference head = new PageReference().setKey(4_096);
    head.setHash(1);
    final ThreadMXBean counter = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    long least = Long.MAX_VALUE;
    for (int i = 0; i < 20; i++) {
      final long before = counter.getThreadAllocatedBytes(thread);
      final ShapeTable table = ShapeTable.of(ShapeTable.EMPTY, page, head, reference -> page);
      first.accept(table);
      int records = 0;
      for (final int number : numbers) {
        records += table.records(number);
      }
      least = Math.min(least, counter.getThreadAllocatedBytes(thread) - before);
      assertEquals(48 * numbers.length, records);
    }
    return least;
  }

  private static ShapeTable tableOfAThousand() {
    final ShapeTablePage page = aThousand().page();
    final PageReference head = new PageReference().setKey(4_096);
    head.setHash(1);
    return ShapeTable.of(ShapeTable.EMPTY, page, head, reference -> page);
  }

  private static ShapeAppender aThousand() {
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    for (int name = 0; name < 1_000; name++) {
      final List<ShapeFixture.Entry> entries = new ArrayList<>();
      for (int recordIndex = 0; recordIndex < 48; recordIndex++) {
        entries.add(ShapeFixture.Entry.leaf(51, 0, recordIndex == 0
            ? ShapeFixture.LANE
            : -recordIndex, recordIndex == 0
                ? ShapeFixture.LANE
                : ShapeFixture.NONE, recordIndex == 0
                    ? ShapeFixture.LANE
                    : ShapeFixture.NONE, name + recordIndex, 1));
      }
      assertEquals(name, ShapeFixture.add(appender, new ShapeFixture.Shape(entries)));
    }
    return appender;
  }
}
