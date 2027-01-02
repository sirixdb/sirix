/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;
import io.sirix.page.row.ShapeFixture.Entry;
import io.sirix.page.row.ShapeFixture.Shape;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.IntFunction;
import java.util.stream.IntStream;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-267, <em>readers</em>: a stored table reads a segment, and takes a shape from it, when a page names the shape. */
@Verifies("FMT-267")
@Verifies("FMT-268")
final class ShapeLoadingConformanceTest {

  private static final int RECORDS = 40;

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

  /** Neither those behind a shape that is asked for nor those in front of it, wherever it stands. */
  @Test
  void onlyTheShapesThatAreAskedForAreTaken() {
    final Store store = new Store();
    final Revision newest = commit(store, 1_000).getLast();
    final ShapeTable table = store.open(ShapeTable.EMPTY, newest.head);
    assertEquals(0, table.store().shapes);
    table.with(10);
    assertEquals(1, table.store().shapes);
    assertTrue(table.store().has(10));
    assertFalse(table.store().has(9));
    assertFalse(table.store().has(11));
    table.with(new int[] {3, 12, 999}, 2);
    assertEquals(3, table.store().shapes, "what stands behind the count was not asked for");
    assertSame(table.store(), table.with(new int[] {12, 3}, 2));
    final int[] far = {999, 0, 500, 998, 11, 501};
    final ShapeStore loaded = table.with(far, far.length);
    assertEquals(9, loaded.shapes);
    for (final int number : new int[] {0, 3, 10, 11, 12, 500, 501, 998, 999}) {
      assertEquals(newest.shapes.get(number), shape(loaded, number));
    }
    assertEquals(newest.shapes, ShapeFixture.shapes(table));
    assertEquals(1, store.reads(), "each shape is found in what was read once");
  }

  /** A page that names the newest shapes of a resource, as the last page of an import does, pays for these and not for all in front of them. */
  @ParameterizedTest
  @ValueSource(ints = {1, 4, 30})
  void thePageGetsRoomForItsShapesWhereverTheyStand(final int named) {
    final Store store = new Store();
    final Revision newest = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 1_000).getLast();
    final int[] numbers = numbers(1_000 - named, 1_000);
    if (named > 1) {
      numbers[0] = 0;
      numbers[1] = 500;
    }
    final ShapeStore loaded = store.open(ShapeTable.EMPTY, newest.head).with(numbers, named);
    assertEquals(named, loaded.shapes);
    assertTrue(room(loaded) <= Math.max(2, Math.ceilDiv(named * 9, 8)), room(loaded) + " for " + named);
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

  /** FMT-268: a wrong field that does not hide where its shape ends concerns those who ask for that shape, each time, and nobody else. */
  @Test
  void aWrongFieldConcernsOnlyThoseWhoAskForItsShape() {
    final Store store = new Store();
    final Revision newest = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 400).getLast();
    final byte[] image = store.image(newest.head.getKey());
    final int from = image.length - ShapeFixture.concat(newest.shapes.subList(200, 400)).length;
    assertEquals(48, image[from + 1], "the kind of the first record of shape 200");
    assertEquals(2, image[from + 2], "its class");
    image[from + 2] = 3;
    final ShapeTable table = store.open(ShapeTable.EMPTY, newest.head);
    assertEquals(newest.shapes.get(399), loaded(table, 399));
    for (int tries = 0; tries < 2; tries++) {
      final String message =
          String.valueOf(assertThrows(IllegalStateException.class, () -> table.with(200)).getMessage());
      assertTrue(message.contains("a record of kind 48 with value class 3"), message);
      assertEquals(newest.shapes.get(199 - tries), loaded(table, 199 - tries));
      assertEquals(newest.shapes.get(201 + tries), loaded(table, 201 + tries));
    }
    assertThrows(IllegalStateException.class, table::complete);
  }

  /** FMT-268: what hides the end of a shape is refused by all who ask for one behind it, with the place where it was seen. */
  @Test
  void whatHidesTheEndOfAShapeConcernsAllBehindIt() {
    final Store store = new Store();
    final Revision newest = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 3).getLast();
    final byte[] whole = store.image(newest.head.getKey());
    final int from = whole.length - ShapeFixture.concat(newest.shapes).length;
    final int second = whole.length - ShapeFixture.concat(newest.shapes.subList(1, 3)).length;
    refuses(store, newest, whole, from, 0, "a shape of 0 records");
    refuses(store, newest, whole, from + 1, 255, "a record of kind 255");
    refuses(store, newest, whole, from + 1, 2, "record kind 2 in a shape is reserved for attributes of XML");
    refuses(store, newest, whole, second, 0, "a shape of 0 records");
    // Every byte says that another one follows, as far as a record can be long and beyond it.
    final byte[] endless = whole.clone();
    Arrays.fill(endless, from + 2, endless.length, (byte) 0x80);
    store.images.put(newest.head.getKey(), endless);
    refuses(store, newest, endless, from + 2, 0x80, "the end of a record is not found");
    // The bytes end within the second shape: with a record, and within one.
    final int bytesOfRecord = (whole.length - second) / 2 / RECORDS;
    for (int cut = second + 1; cut < second + 3 * bytesOfRecord; cut++) {
      store.images.put(newest.head.getKey(), Arrays.copyOf(whole, cut));
      final ShapeTable table = store.open(ShapeTable.EMPTY, newest.head);
      assertThrows(IllegalStateException.class, () -> table.with(2), "cut at " + cut);
      assertEquals(newest.shapes.get(0), loaded(table, 0));
    }
  }

  /** Whoever goes through a segment copies each of its bytes once, up to the start of a record that reaches into the next piece. */
  @Test
  void aSegmentIsCopiedOnceByWhoeverGoesThroughIt() {
    final Store store = new Store();
    final ShapeTablePage page = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 1_000).getLast().page;
    final int bytes = (int) page.storedShapes().byteSize();
    assertTrue(bytes > 50 * 4_096, bytes + " bytes");
    final ShapeReader decoded = new ShapeReader(page.storedShapes());
    final ShapeReader readOver = new ShapeReader(page.storedShapes());
    for (int shape = 0; shape < 1_000; shape++) {
      decoded.next();
      readOver.readOver();
    }
    decoded.requireEnd(1_000);
    readOver.requireEnd(1_000);
    assertEquals(Math.ceilDiv(bytes, 4_096), decoded.pieces());
    assertTrue(readOver.pieces() >= decoded.pieces() && readOver.pieces() <= Math.ceilDiv(bytes, 4_096 - 64),
        readOver.pieces() + " pieces for " + bytes + " bytes");
  }

  /** FMT-268: the same where the bytes end far behind the start, so that what the reader has of an earlier piece stands behind them. */
  @Test
  void bytesThatEndWithinALaterShapeAreRefused() {
    final Store store = new Store();
    final Revision newest = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 40).getLast();
    final byte[] whole = store.image(newest.head.getKey());
    final int last = whole.length - ShapeFixture.concat(newest.shapes.subList(38, 40)).length;
    for (int cut = last + 1; cut < last + 60; cut++) {
      store.images.put(newest.head.getKey(), Arrays.copyOf(whole, cut));
      final ShapeTable table = store.open(ShapeTable.EMPTY, newest.head);
      final String message =
          String.valueOf(assertThrows(IllegalStateException.class, () -> table.with(39), "cut at " + cut).getMessage());
      assertTrue(message.startsWith("Damaged shape table: byte "), message);
      assertEquals(newest.shapes.get(37), loaded(table, 37));
    }
  }

  private static void refuses(final Store store, final Revision revision, final byte[] whole, final int at, final int value,
      final String reason) {
    final byte[] damaged = whole.clone();
    damaged[at] = (byte) value;
    store.images.put(revision.head.getKey(), damaged);
    final ShapeTable table = store.open(ShapeTable.EMPTY, revision.head);
    final String message =
        String.valueOf(assertThrows(IllegalStateException.class, () -> table.with(2)).getMessage());
    assertTrue(message.contains(reason), message);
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

  /** A row of 40 records; all of them take the same number of bytes. */
  private static Shape ofFortyRecords(final int number) {
    final List<Entry> records = new ArrayList<>(Collections.nCopies(RECORDS,
        Entry.leaf(48, 2, ShapeFixture.NONE, ShapeFixture.NONE, ShapeFixture.NONE, 1_000 + number, 1)));
    records.set(0, Entry.leaf(48, 2, ShapeFixture.LANE, ShapeFixture.LANE, ShapeFixture.LANE, 1_000 + number, 1));
    return new Shape(records);
  }

  private static int[] numbers(final int from, final int to) {
    return IntStream.range(from, to).toArray();
  }

  /** The room of a store in shapes of 40 records, rounded up. */
  private static int room(final ShapeStore store) {
    return Math.ceilDiv(store.fieldOfValue.length, RECORDS);
  }

  /**
   * The memory for shapes is made for those that a page names, with an eighth to spare, and it is made once: whoever copies what is loaded
   * again and again pays for it as often. This holds for a segment that is in memory and for one in front of it.
   */
  @ParameterizedTest
  @ValueSource(ints = {0, 1_000})
  void thePageGetsRoomForTheShapesThatItNames(final int first) {
    final Store store = new Store();
    final Revision newest = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 1_000, 900).getLast();
    for (final int named : new int[] {2, 5, 25}) {
      final int[] numbers = numbers(first, first + named);
      final ShapeTable table = store.open(ShapeTable.EMPTY, newest.head);
      final ShapeStore loaded = table.with(numbers, named);
      assertEquals(newest.shapes.get(first + named - 1), shape(loaded, first + named - 1));
      assertTrue(room(loaded) >= named && room(loaded) <= Math.ceilDiv(named * 9, 8), room(loaded) + " for " + named);

      final int last = first + named - 1;
      final ShapeStore ofLast = store.open(ShapeTable.EMPTY, newest.head).with(last);
      assertTrue(room(ofLast) <= Math.ceilDiv(named * 9, 8), room(ofLast) + " for the shapes up to the one asked for");
      // In whatever order the numbers stand.
      final int[] backwards = numbers.clone();
      Collections.reverse(IntArrayList.wrap(backwards));
      assertTrue(room(store.open(ShapeTable.EMPTY, newest.head).with(backwards, named)) <= Math.ceilDiv(named * 9, 8));
    }
  }

  /** What a table has loaded for other pages does not make a page take more room for the shapes that it names. */
  @Test
  void aLaterPageGetsRoomForTheShapesThatItNames() {
    final Store store = new Store();
    final Revision newest = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 1_000).getLast();
    final ShapeTable table = store.open(ShapeTable.EMPTY, newest.head);
    table.with(numbers(0, 8), 8);
    final ShapeStore loaded = table.with(numbers(8, 28), 20);
    assertTrue(room(loaded) >= 28 && room(loaded) <= Math.ceilDiv(28 * 9, 8), room(loaded) + " for 28 shapes");
  }

  /** Page after page names one more. The room doubles, so that few of them pay for a copy, and it ends at what the table needs. */
  @Test
  void theRoomDoublesUpToWhatTheTableNeeds() {
    final Store store = new Store();
    final Revision newest = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 300, 200, 100).getLast();
    final ShapeTable table = store.open(ShapeTable.EMPTY, newest.head);
    int copies = 0;
    ShapeStore before = table.with(0);
    for (int number = 1; number < 600; number++) {
      final ShapeStore now = table.with(number);
      if (now != before) {
        copies++;
        assertTrue(room(now) <= 2 * room(before) && room(now) <= Math.ceilDiv(600 * 9, 8), room(now) + " behind " + room(before) + " at " + number);
        before = now;
      }
    }
    assertEquals(newest.shapes, ShapeFixture.shapes(table));
    assertTrue(copies <= 10, copies + " copies");
    assertTrue(room(before) >= 600 && room(before) <= 675, room(before) + " for 600 shapes");
  }

  /** Who wants the whole table gets the room for it as soon as it is known how much that is, and copies what it has a few times only. */
  @Test
  void theWholeTableIsLoadedWithFewCopies() {
    final Store store = new Store();
    final Revision newest = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 3_000, 2_000, 1_000).getLast();
    final ShapeTable table = store.open(ShapeTable.EMPTY, newest.head);
    assertEquals(newest.shapes, ShapeFixture.shapes(table.complete()));
    final int room = room(table.with(0));
    assertTrue(room >= 6_000 && room <= 6_750, room + " for 6,000 shapes");
  }

  /**
   * One in 32 bytes of a table says how much all of it needs. Here a table has 320 shapes, takes 195 from the one in memory and reads the
   * ten of its own, which are one in 32. With the last of these a store with room for 8,192 records is full, and it does not grow to 16,384.
   */
  @Test
  void aSmallPartOfATableSaysHowMuchAllOfItNeeds() {
    final Store store = new Store();
    final List<Revision> history = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 310, 10);
    final ShapeTable older = store.open(ShapeTable.EMPTY, history.getFirst().head);
    final ShapeTable table = store.open(older, history.getLast().head);
    for (int number = 0; number < 195; number++) {
      table.with(number);
    }
    for (int number = 310; number < 320; number++) {
      table.with(number);
    }
    final int room = room(table.store());
    assertTrue(room >= 205 && room <= Math.ceilDiv(320 * 9, 8), room + " for 320 shapes");
    assertEquals(history.getLast().shapes, ShapeFixture.shapes(table));
  }

  /** Who wants the whole table gets the room for all of it with the first of its segments, and not once more for each of the others. */
  @Test
  void theRoomForTheWholeTableIsMadeOnce() {
    final Store store = new Store();
    final Revision newest = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 300, 200, 100).getLast();
    final List<Integer> rooms = new ArrayList<>();
    final ShapeTable[] table = new ShapeTable[1];
    table[0] = ShapeTable.of(ShapeTable.EMPTY, store.read(newest.head), newest.head, reference -> {
      rooms.add(room(table[0].store()));
      return store.read(reference);
    });
    assertEquals(newest.shapes, ShapeFixture.shapes(table[0].complete()));
    assertEquals(2, rooms.size(), "the segments behind the newest one");
    assertEquals(0, rooms.getFirst(), "nothing was asked for before");
    assertTrue(rooms.getLast() >= 600 && rooms.getLast() <= 675, rooms + " for 600 shapes");
  }

  /** The page that a table was opened with is let go with the last of its shapes, in whatever order they were asked for, and not before. */
  @Test
  void aPageIsKeptUntilAllItsShapesAreTaken() {
    final Store store = new Store();
    final Revision newest = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 50).getLast();
    ShapeTablePage page = store.read(newest.head);
    final WeakReference<Object> bytes = new WeakReference<>(page.storedShapes());
    final ShapeTable table = ShapeTable.of(ShapeTable.EMPTY, page, newest.head, store);
    page = null;
    for (int number = 49; number > 0; number--) {
      table.with(number);
    }
    assertEquals(1, store.reads());
    assertEquals(newest.shapes.get(0), loaded(table, 0));
    assertEquals(1, store.reads(), "the first shape is in the page that was read");
    for (int tries = 0; tries < 50 && bytes.get() != null; tries++) {
      System.gc();
    }
    assertNull(bytes.get(), "the bytes of a page that nobody will read");
    assertEquals(newest.shapes, ShapeFixture.shapes(table));
  }

  /** So it is with a segment that had to be read again: what was loaded before counts too. */
  @Test
  void aPageThatWasReadAgainIsLetGoToo() {
    final Store store = new Store();
    final Revision newest = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 50).getLast();
    final long at = newest.head.getKey();
    final byte[] whole = store.image(at);
    final byte[] damaged = whole.clone();
    damaged[whole.length - ShapeFixture.concat(newest.shapes.subList(20, 50)).length + 1] = 0;
    store.images.put(at, damaged);
    final List<WeakReference<Object>> pages = new ArrayList<>();
    final ShapeTable table = ShapeTable.of(ShapeTable.EMPTY, store.read(newest.head), newest.head, reference -> {
      final ShapeTablePage page = store.read(reference);
      pages.add(new WeakReference<>(page.storedShapes()));
      return page;
    });
    table.with(3);
    table.with(12);
    assertThrows(IllegalStateException.class, () -> table.with(30));
    store.images.put(at, whole);
    for (int number = 49; number >= 0; number--) {
      assertEquals(newest.shapes.get(number), loaded(table, number));
    }
    assertEquals(2, store.reads(), "once more after the damage");
    final WeakReference<Object> bytes = pages.getFirst();
    for (int tries = 0; tries < 50 && bytes.get() != null; tries++) {
      System.gc();
    }
    assertNull(bytes.get(), "the bytes of a page that nobody will read");
  }

  /** A table of an older revision, all of whose shapes the table in memory has, takes them from there. The page that said so is not kept. */
  @Test
  void aTableWhoseShapesAreInMemoryKeepsNoPage() {
    final Store store = new Store();
    final List<Revision> history = commit(store, ShapeLoadingConformanceTest::ofFortyRecords, 300, 100);
    final ShapeTable newer = store.open(ShapeTable.EMPTY, history.getLast().head);
    final PageReference head = history.getFirst().head;
    ShapeTablePage page = store.read(head);
    final WeakReference<Object> bytes = new WeakReference<>(page.storedShapes());
    final ShapeTable older = ShapeTable.of(newer, page, head, store);
    page = null;
    for (int tries = 0; tries < 50 && bytes.get() != null; tries++) {
      System.gc();
    }
    assertNull(bytes.get(), "the bytes of a page that nobody will read");
    assertEquals(history.getFirst().shapes, ShapeFixture.shapes(older));
  }
}
