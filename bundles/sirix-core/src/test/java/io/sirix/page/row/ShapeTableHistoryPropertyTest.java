/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import io.sirix.page.row.ShapeFixture.Entry;
import io.sirix.page.row.ShapeFixture.Shape;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-266 and FMT-267: series of commits that add shapes, against a list of shapes for each revision.
 * The pages are kept as images in a map that stands for the data file.
 */
@Verifies("FMT-266")
@Verifies("FMT-267")
final class ShapeTableHistoryPropertyTest {

  /** The data file: images by offset. */
  private static final class Store implements ShapeTable.PageSource {
    private final Map<Long, byte[]> images = new HashMap<>();
    private long end = 4_096;
    private int reads;
    private long written;

    PageReference write(final ShapeTablePage page) {
      final byte[] image = ShapeFixture.image(page);
      final PageReference reference = new PageReference().setKey(end);
      long hash = 7;
      for (final byte octet : image) {
        hash = hash * 0x9E37_79B9_7F4A_7C15L + octet;
      }
      reference.setHash(hash);
      images.put(end, image);
      end += image.length;
      written += page.shapeBytes().length;
      return reference;
    }

    @Override
    public ShapeTablePage read(final PageReference reference) {
      reads++;
      return ShapeFixture.page(image(reference));
    }

    int length(final PageReference reference) {
      return image(reference).length;
    }

    private byte[] image(final PageReference reference) {
      final byte[] image = images.get(reference.getKey());
      if (image == null) {
        throw new AssertionError("nothing at " + reference.getKey());
      }
      return image;
    }
  }

  private record Revision(PageReference head, ShapeTable table, List<Shape> shapes) {}

  private static Shape anotherShape(final Random random, final List<Shape> known) {
    while (true) {
      final Shape shape = ShapeFixture.random(random, 6);
      if (!known.contains(shape)) {
        return shape;
      }
    }
  }

  @Property(tries = 120)
  void everyRevisionKeepsItsNumbers(@ForAll final long seed) {
    final Random random = new Random(seed);
    final Store store = new Store();
    final List<Revision> history = new ArrayList<>();
    history.add(new Revision(new PageReference(), ShapeTable.EMPTY, List.of()));
    for (int commit = 0; commit < 25; commit++) {
      if (random.nextInt(6) == 0) {
        // Truncation: the later revisions and their pages are gone, the offsets are used again.
        final int kept = 1 + random.nextInt(history.size());
        history.subList(kept, history.size()).clear();
        final Revision last = history.getLast();
        store.end = last.shapes.isEmpty()
            ? 4_096
            : last.head.getKey() + store.length(last.head);
      }
      final Revision base = history.getLast();
      final List<Shape> shapes = new ArrayList<>(base.shapes);
      final ShapeAppender appender = new ShapeAppender(base.table);
      final int added = 1 + random.nextInt(random.nextInt(4) == 0
          ? 80
          : 5);
      for (int i = 0; i < added; i++) {
        final Shape shape = anotherShape(random, shapes);
        assertEquals(shapes.size(), ShapeFixture.add(appender, shape));
        shapes.add(shape);
        final int earlier = random.nextInt(shapes.size());
        assertEquals(earlier, ShapeFixture.add(appender, shapes.get(earlier)), "a known shape has one number");
      }
      assertEquals(shapes, ShapeFixture.shapes(appender.table()), "inside the transaction");
      if (random.nextInt(5) == 0) {
        continue; // rolled back: nobody else sees the shapes
      }
      final ShapeTablePage page = appender.page();
      final PageReference head = store.write(page);
      final ShapeTable table = appender.storedTable(page, head);
      assertTrue(table.isStoredAt(head));
      history.add(new Revision(head, table, List.copyOf(shapes)));
      // Every revision, from what the commits left in memory and from the file, with the table of any
      // other revision known.
      for (final Revision revision : history) {
        assertEquals(revision.shapes, ShapeFixture.shapes(revision.table));
        if (!revision.shapes.isEmpty()) {
          final ShapeTable known = history.get(random.nextInt(history.size())).table;
          final ShapeTable read = ShapeFixture.read(known, revision.head, store);
          assertEquals(revision.shapes, ShapeFixture.shapes(read));
          assertTrue(read.isStoredAt(revision.head));
        }
      }
    }
  }

  @Test
  void aTableOfAnotherHistoryAtTheSamePlaceIsNotTaken() {
    final Store store = new Store();
    final Revision first = commit(store, ShapeTable.EMPTY, 0, 40);
    store.end = first.head.getKey();
    final Revision second = commit(store, ShapeTable.EMPTY, 20, 40);
    assertEquals(first.head.getKey(), second.head.getKey());
    assertFalse(first.table.isStoredAt(second.head));
    assertEquals(second.shapes, ShapeFixture.shapes(ShapeFixture.read(first.table, second.head, store)));
    assertEquals(first.shapes, ShapeFixture.shapes(first.table));
    assertFalse(ShapeTable.EMPTY.isStoredAt(second.head));
  }

  /** The segments of both have the same places, sizes and numbers of shapes; only their hashes tell them apart. */
  @Test
  void anOlderSegmentOfAnotherHistoryIsNotTaken() {
    final Store store = new Store();
    final Revision start = commit(store, ShapeTable.EMPTY, 200, 240);
    final Revision first = commit(store, start.table, 240, 245);
    store.end = start.head.getKey();
    final Revision second = commit(store, commit(store, ShapeTable.EMPTY, 300, 340).table, 340, 345);
    assertEquals(first.head.getKey(), second.head.getKey());
    assertEquals(second.shapes, ShapeFixture.shapes(ShapeFixture.read(first.table, second.head, store)));
    assertEquals(first.shapes, ShapeFixture.shapes(first.table));
  }

  private static Revision commit(final Store store, final ShapeTable base, final int from, final int to) {
    final ShapeAppender appender = new ShapeAppender(base);
    for (int name = from; name < to; name++) {
      ShapeFixture.add(appender, ShapeFixture.named(name));
    }
    final ShapeTablePage page = appender.page();
    final PageReference head = store.write(page);
    final ShapeTable table = appender.storedTable(page, head);
    return new Revision(head, table, ShapeFixture.shapes(table));
  }

  @Test
  void aLongTableIsInFewPagesAndAShapeIsWrittenSeldom() {
    final Store store = new Store();
    ShapeTable table = ShapeTable.EMPTY;
    PageReference head = new PageReference();
    int commits = 0;
    int name = 0;
    long bytes = 0;
    final Random random = new Random(11);
    while (name < 30_000) {
      final int added = commits % 7 == 0
          ? 2_000
          : 1 + random.nextInt(9);
      final long before = store.written;
      final Revision revision = commit(store, table, name, name + added);
      bytes += store.written - before == 0
          ? 0
          : ShapeFixture.concat(revision.shapes.subList(name, name + added)).length;
      name += added;
      commits++;
      table = revision.table;
      head = revision.head;
      store.reads = 0;
      final ShapeTable cold = ShapeFixture.read(ShapeTable.EMPTY, head, store);
      assertEquals(name, cold.size());
      assertTrue(store.reads <= bytes / 65_536 + 17, store.reads + " pages for " + bytes + " bytes");
      if (commits > 1) {
        store.reads = 0;
        assertSame(table.store(), ShapeFixture.read(table, head, store).store(), "what is known is not kept twice");
        assertEquals(1, store.reads, "only the newest page is read when the older ones are known");
      }
    }
    assertEquals(name, ShapeFixture.shapes(table).size());
    // A shape moves only into a segment of at least twice the size, up to 65,536 bytes: 17 times.
    assertTrue(store.written <= 17 * bytes, store.written + " bytes written for " + bytes);
  }

  @Test
  void theTableTakesNoShapeBeyondItsLimitAndStaysAsItWas() {
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    for (int name = 0; name < ShapeTable.MAX_SHAPES - 1; name++) {
      assertEquals(name, ShapeFixture.add(appender, ShapeFixture.named(name)));
    }
    final ShapeBatch two = new ShapeBatch();
    ShapeFixture.batch(two, ShapeFixture.named(-1));
    ShapeFixture.batch(two, ShapeFixture.named(-2));
    appender.find(two);
    assertFalse(appender.addNew(two), "a page gets all its shapes or none");
    assertEquals(65_535, appender.table().size());
    assertEquals(65_535, ShapeFixture.add(appender, ShapeFixture.named(-2)));
    assertEquals(-1, ShapeFixture.add(appender, ShapeFixture.named(-1)));
    assertEquals(17, ShapeFixture.add(appender, ShapeFixture.named(17)), "known shapes are still found");
    final Store store = new Store();
    final ShapeTablePage page = appender.page();
    assertEquals(65_536, page.shapes());
    final ShapeTable read = ShapeFixture.read(ShapeTable.EMPTY, store.write(page), store);
    assertEquals(65_536, read.size());
    assertEquals(ShapeFixture.named(-2), ShapeFixture.shape(read, 65_535));
  }

  @Test
  void theTableTakesNoRecordBeyondItsLimit() {
    final ShapeAppender appender = new ShapeAppender(ShapeTable.EMPTY);
    for (int number = 0; number < 1_023; number++) {
      assertEquals(number, ShapeFixture.add(appender, fields(number, 1_024)));
    }
    assertEquals(1_023, ShapeFixture.add(appender, fields(1_023, 1_024)), "the last record there is room for");
    assertEquals(-1, ShapeFixture.add(appender, fields(1_024, 1)));
    assertEquals(1_024, appender.table().size());
    final Store store = new Store();
    assertEquals(1_024, ShapeFixture.read(ShapeTable.EMPTY, store.write(appender.page()), store).size());
  }

  private static Shape fields(final int name, final int records) {
    final List<Entry> entries = new ArrayList<>(records);
    for (int recordIndex = 0; recordIndex < records; recordIndex++) {
      entries.add(recordIndex == 0
          ? Entry.leaf(51, 0, ShapeFixture.LANE, ShapeFixture.LANE, ShapeFixture.LANE, name, 1)
          : Entry.leaf(51, 0, ShapeFixture.AS_ROOT, ShapeFixture.NONE, -1, name, 1));
    }
    return new Shape(entries);
  }

  @Test
  void aBatchKeepsEachShapeOnceAndCanBeUsedAgain() {
    final ShapeBatch batch = new ShapeBatch();
    final Random random = new Random(5);
    for (int round = 0; round < 200; round++) {
      final List<Shape> shapes = new ArrayList<>();
      final int added = random.nextInt(400);
      for (int i = 0; i < added; i++) {
        final Shape shape = ShapeFixture.named(random.nextInt(300));
        if (!shapes.contains(shape)) {
          shapes.add(shape);
        }
        assertEquals(shapes.indexOf(shape), ShapeFixture.batch(batch, shape));
      }
      assertEquals(shapes.size(), batch.size);
      batch.clear();
    }
  }

  @Test
  void aTransactionWithoutNewShapesHasNoPageAndTheSameTable() {
    final Store store = new Store();
    final Revision revision = commit(store, ShapeTable.EMPTY, 0, 3);
    final ShapeAppender appender = new ShapeAppender(revision.table);
    assertEquals(2, ShapeFixture.add(appender, ShapeFixture.named(2)));
    assertFalse(appender.hasNewShapes());
    assertSame(revision.table, appender.table());
    assertThrows(IllegalStateException.class, appender::page);
    assertThrows(IndexOutOfBoundsException.class, () -> revision.table.records(3));
    assertThrows(IndexOutOfBoundsException.class, () -> revision.table.records(-1));
  }

  /** Threads that encode pages at the same time agree on the numbers, and readers see whole shapes. */
  @Test
  void threadsThatAddTheSameShapesAgree() throws Exception {
    final Store store = new Store();
    final ShapeAppender appender = new ShapeAppender(commit(store, ShapeTable.EMPTY, 0, 10).table);
    final int threads = 4;
    final int[][] numbers = new int[threads][3_000];
    final List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
    final List<Thread> running = new ArrayList<>();
    for (int thread = 0; thread < threads; thread++) {
      final int[] own = numbers[thread];
      final int start = thread * 700;
      final Thread runner = new Thread(() -> {
        try {
          for (int i = 0; i < own.length; i++) {
            final int name = (start + i) % own.length;
            own[name] = ShapeFixture.add(appender, ShapeFixture.named(name));
          }
        } catch (final Throwable failure) {
          failures.add(failure);
        }
      });
      running.add(runner);
      runner.start();
    }
    while (running.stream().anyMatch(Thread::isAlive)) {
      final ShapeTable table = appender.table();
      for (int number = 0; number < table.size(); number += 97) {
        assertEquals(2, table.records(number));
        final int name = ShapeFixture.shape(table, number).entries().get(1).name();
        assertEquals(ShapeFixture.named(name), ShapeFixture.shape(table, number));
      }
    }
    for (final Thread runner : running) {
      runner.join();
    }
    assertEquals(List.of(), failures);
    assertEquals(3_000, appender.table().size());
    for (int name = 0; name < 3_000; name++) {
      for (int thread = 0; thread < threads; thread++) {
        assertEquals(ShapeFixture.named(name), ShapeFixture.shape(appender.table(), numbers[thread][name]));
      }
    }
  }
}
