/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import io.sirix.page.row.ShapeFixture.Shape;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.IntFunction;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-267, <em>readers</em>: a stored table reads a segment, and takes a shape from it, when a page names the shape. */
@Verifies("FMT-267")
@Verifies("FMT-268")
final class ShapeLoadingConformanceTest {

  /** The data file: images by offset, and how often each was read. */
  private static final class Store implements ShapeTable.PageSource {
    private final Map<Long, byte[]> images = new HashMap<>();
    private final Map<Long, Integer> reads = new HashMap<>();
    private long end = 4_096;

    PageReference write(final ShapeTablePage page) {
      final byte[] image = ShapeFixture.image(page);
      final PageReference head = new PageReference().setKey(end);
      head.setHash(Arrays.hashCode(image));
      images.put(end, image);
      end += image.length;
      return head;
    }

    @Override
    public synchronized ShapeTablePage read(final PageReference reference) {
      reads.merge(reference.getKey(), 1, Integer::sum);
      return ShapeFixture.unchecked(image(reference.getKey()));
    }

    byte[] image(final long key) {
      return requireNonNull(images.get(key), () -> "nothing at " + key);
    }

    synchronized int reads() {
      return reads.values().stream().mapToInt(Integer::intValue).sum();
    }

    ShapeTable open(final ShapeTable known, final PageReference head) {
      return ShapeTable.of(known, read(head), head, this);
    }
  }

  private record Revision(PageReference head, List<Shape> shapes, ShapeTablePage page) {}

  /** One commit for each number, which adds so many shapes. A commit with fewer shapes than the one before leaves its segment alone. */
  private static List<Revision> commit(final Store store, final int... added) {
    return commit(store, ShapeFixture::named, added);
  }

  private static List<Revision> commitRandom(final Store store, final Random random, final int... added) {
    return commit(store, _ -> ShapeFixture.random(random, 9), added);
  }

  private static List<Revision> commit(final Store store, final IntFunction<Shape> next, final int... added) {
    final List<Revision> history = new ArrayList<>();
    final List<Shape> shapes = new ArrayList<>();
    ShapeTable table = ShapeTable.EMPTY;
    for (final int count : added) {
      final ShapeAppender appender = new ShapeAppender(table);
      for (int i = 0; i < count; i++) {
        final Shape shape = next.apply(shapes.size());
        if (ShapeFixture.add(appender, shape) == shapes.size()) {
          shapes.add(shape);
        }
      }
      if (appender.hasNewShapes()) {
        final ShapeTablePage page = appender.page();
        final PageReference head = store.write(page);
        table = appender.storedTable(page, head);
        history.add(new Revision(head, List.copyOf(shapes), page));
      }
    }
    return history;
  }

  private static Shape loaded(final ShapeTable table, final int number) {
    return shape(table.with(number), number);
  }

  /** Read a shape of a store as a page reader does, which has asked for this shape. */
  private static Shape shape(final ShapeStore store, final int number) {
    final long found = store.directory[number];
    final int first = ShapeStore.firstLongOf(found);
    final int records = ShapeStore.recordsOf(found);
    final ShapeAppender alone = new ShapeAppender(ShapeTable.EMPTY);
    assertTrue(alone.append(Arrays.copyOfRange(store.entries, first, first + records * ShapeEntry.LONGS), records));
    return ShapeFixture.shape(alone.table(), 0);
  }

  @Test
  void aSegmentIsReadWhenAShapeOfItIsAskedForAndOnce() {
    final Store store = new Store();
    final Revision newest = commit(store, 40, 20, 9, 3).getLast();
    assertEquals(3, newest.page.olderSegments());
    final ShapeTable table = store.open(ShapeTable.EMPTY, newest.head);
    assertEquals(72, table.size());
    assertEquals(1, store.reads(), "the newest page says how many shapes there are");
    assertEquals(newest.shapes.get(71), loaded(table, 71));
    assertEquals(newest.shapes.get(69), loaded(table, 69));
    assertEquals(1, store.reads());
    assertEquals(newest.shapes.get(45), loaded(table, 45));
    assertEquals(2, store.reads(), "one segment more");
    assertEquals(newest.shapes.get(59), loaded(table, 59));
    assertEquals(newest.shapes.get(40), loaded(table, 40));
    assertEquals(2, store.reads(), "every shape of a segment is found in what was read");
    assertEquals(newest.shapes.get(0), loaded(table, 0));
    assertEquals(3, store.reads());
    assertEquals(newest.shapes, ShapeFixture.shapes(table));
    assertEquals(4, store.reads());
    assertThrows(IndexOutOfBoundsException.class, () -> table.with(72));
    assertThrows(IndexOutOfBoundsException.class, () -> table.with(-1));
  }

  @Test
  void theShapesBehindTheOneThatIsAskedForAreNotTaken() {
    final Store store = new Store();
    final ShapeTable table = store.open(ShapeTable.EMPTY, commit(store, 1_000).getLast().head);
    assertEquals(0, table.store().shapes);
    table.with(10);
    assertEquals(11, table.store().shapes);
    assertTrue(table.store().has(10));
    assertFalse(table.store().has(11));
    table.with(new int[] {3, 12, 999}, 2);
    assertEquals(13, table.store().shapes, "what stands behind the count was not asked for");
    assertSame(table.store(), table.with(new int[] {12, 3}, 2));
  }

  /** Any shapes of any revisions in any order, with any other table known, against the model. */
  @Property(tries = 150)
  void shapesAreTheSameInWhateverOrderTheyAreAskedFor(@ForAll final long seed) {
    final Random random = new Random(seed);
    final Store store = new Store();
    final int[] added = new int[1 + random.nextInt(8)];
    for (int i = 0; i < added.length; i++) {
      added[i] = 1 + random.nextInt(1 << 1 + random.nextInt(7));
    }
    final List<Revision> history = commitRandom(store, random, added);
    final List<ShapeTable> tables = new ArrayList<>();
    tables.add(ShapeTable.EMPTY);
    final List<Revision> opened = new ArrayList<>();
    final Map<ShapeTable, Map<Integer, Integer>> places = new HashMap<>();
    for (int step = 0; step < 60; step++) {
      if (opened.isEmpty() || random.nextInt(6) == 0) {
        final Revision revision = history.get(random.nextInt(history.size()));
        final ShapeTable table = store.open(tables.get(random.nextInt(tables.size())), revision.head);
        assertTrue(table.isStoredAt(revision.head));
        opened.add(revision);
        tables.add(table);
      }
      final int which = random.nextInt(opened.size());
      final ShapeTable table = tables.get(which + 1);
      final List<Shape> shapes = opened.get(which).shapes;
      final int[] numbers = random.ints(1L + random.nextInt(4), 0, shapes.size()).toArray();
      final ShapeStore loaded = table.with(numbers, numbers.length);
      for (final int number : numbers) {
        assertEquals(shapes.get(number), shape(loaded, number));
        final int place = ShapeStore.firstLongOf(loaded.directory[number]);
        final Integer before = places.computeIfAbsent(table, _ -> new HashMap<>()).put(number, place);
        assertTrue(before == null || before == place, "a shape stays where it is");
      }
      if (random.nextInt(20) == 0) {
        assertEquals(shapes, ShapeFixture.shapes(table.complete()));
      }
    }
  }

  @Test
  void aSegmentThatAKnownTableHasIsNotReadAgain() {
    final Store store = new Store();
    final List<Revision> history = commit(store, 40, 20, 9);
    final ShapeTable known = store.open(ShapeTable.EMPTY, history.get(1).head);
    known.with(3);
    final int before = store.reads();
    final ShapeTable next = store.open(known, history.get(2).head);
    assertEquals(before + 1, store.reads());
    assertEquals(history.get(2).shapes, ShapeFixture.shapes(next));
    assertEquals(before + 1, store.reads(), "both older segments are those of the known table");
    final ShapeTable first = store.open(next, history.getFirst().head);
    assertEquals(history.getFirst().shapes, ShapeFixture.shapes(first));
    assertEquals(before + 2, store.reads());
  }

  /** The tables of a long history are read one after the other, and each knows the one before. They must not hold on to each other. */
  @Test
  void aTableKeepsFewOthersAlive() {
    final Store store = new Store();
    final int[] added = new int[300];
    Arrays.fill(added, 1);
    added[0] = 100;
    final List<Revision> history = commit(store, added);
    final List<WeakReference<ShapeTable>> tables = new ArrayList<>();
    ShapeTable table = ShapeTable.EMPTY;
    for (final Revision revision : history) {
      table = store.open(table, revision.head);
      table.with(0);
      tables.add(new WeakReference<>(table));
    }
    int alive = tables.size();
    for (int tries = 0; tries < 50 && alive > 20; tries++) {
      System.gc();
      alive = (int) tables.stream().filter(one -> one.get() != null).count();
    }
    assertEquals(history.getLast().shapes, ShapeFixture.shapes(table));
    assertTrue(alive <= 20, alive + " tables are kept by the last one");
  }

  @Test
  void aReadThatFailsIsTriedAgainAndLeavesTheOtherShapes() {
    final Store store = new Store();
    final Revision newest = commit(store, 40, 20).getLast();
    final long older = newest.page.olderReference(0).getKey();
    final byte[] whole = store.image(older);
    final byte[] damaged = whole.clone();
    // The kind of the last shape but three; each shape is as long as the others of its size.
    final int from = whole.length - ShapeFixture.concat(newest.shapes.subList(37, 40)).length;
    damaged[from + 1] = 0;
    store.images.put(older, damaged);
    final ShapeTable table = store.open(ShapeTable.EMPTY, newest.head);
    for (int tries = 1; tries <= 2; tries++) {
      final String message =
          String.valueOf(assertThrows(IllegalStateException.class, () -> table.with(39)).getMessage());
      assertTrue(message.contains("a record of kind 0"), message);
      assertEquals(2 * tries, store.reads());
      assertEquals(newest.shapes.get(36), loaded(table, 36), "what stands in front of the damage is read");
      assertEquals(newest.shapes.get(59), loaded(table, 59), "another segment is not concerned");
      assertThrows(IllegalStateException.class, table::complete);
    }
    store.images.put(older, whole);
    assertEquals(newest.shapes, ShapeFixture.shapes(table));
  }

  @Test
  void bytesBehindTheLastShapeAreRefusedWithIt() {
    final Store store = new Store();
    final Revision newest = commit(store, 5).getLast();
    final byte[] image = store.image(newest.head.getKey());
    store.images.put(newest.head.getKey(), Arrays.copyOf(image, image.length + 2));
    final ShapeTable table = store.open(ShapeTable.EMPTY, newest.head);
    assertEquals(newest.shapes.get(3), loaded(table, 3));
    for (int tries = 0; tries < 2; tries++) {
      final String message =
          String.valueOf(assertThrows(IllegalStateException.class, table::complete).getMessage());
      assertTrue(message.contains("Trailing bytes behind the last of 5 shapes"), message);
      store.open(ShapeTable.EMPTY, newest.head);
    }
  }

  @Test
  void theSourceSaysWhatAReaderOfADamagedTableGets() {
    final Store store = new Store();
    final Revision newest = commit(store, 40, 20).getLast();
    final ShapeTable.PageSource broken = new ShapeTable.PageSource() {
      @Override
      public ShapeTablePage read(final PageReference reference) {
        throw new IllegalStateException("no page at " + reference.getKey());
      }

      @Override
      public RuntimeException unreadable(final RuntimeException cause) {
        return new IllegalArgumentException("a table of the test", cause);
      }
    };
    final ShapeTable table = ShapeTable.of(ShapeTable.EMPTY, newest.page, newest.head, broken);
    assertEquals(newest.shapes.get(50), loaded(table, 50));
    assertThrows(IllegalArgumentException.class, () -> table.with(1));
    assertThrows(IllegalArgumentException.class, () -> table.with(new int[] {50, 1}, 2));
    assertThrows(IllegalArgumentException.class, table::complete);
  }

  @Test
  void threadsThatAskForShapesAtTheSameTimeSeeTheModel() throws Exception {
    final Store store = new Store();
    final Revision newest = commitRandom(store, new Random(5), 900, 300, 90, 20).getLast();
    for (int round = 0; round < 20; round++) {
      final int before = store.reads();
      final ShapeTable table = store.open(ShapeTable.EMPTY, newest.head);
      try (final ExecutorService threads = Executors.newFixedThreadPool(4)) {
        final List<Future<?>> all = new ArrayList<>();
        for (int thread = 0; thread < 4; thread++) {
          final Random random = new Random(31L * round + thread);
          all.add(threads.submit(() -> {
            for (int i = 0; i < 400; i++) {
              final int[] numbers = random.ints(3, 0, newest.shapes.size()).toArray();
              final ShapeStore loaded = table.with(numbers, 3);
              for (final int number : numbers) {
                assertEquals(newest.shapes.get(number), shape(loaded, number));
              }
            }
          }));
        }
        for (final Future<?> one : all) {
          one.get();
        }
      }
      assertTrue(store.reads() - before <= 1 + newest.page.olderSegments(), "a segment is read by one of them");
    }
  }
}
