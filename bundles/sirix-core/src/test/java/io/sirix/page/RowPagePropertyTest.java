/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.page.row.RowPageModel;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.FutureTask;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** FMT-260 to FMT-264 for arbitrary pages: what is stored is what the specification says. */
@Verifies("FMT-260")
@Verifies("FMT-261")
@Verifies("FMT-262")
@Verifies("FMT-264")
final class RowPagePropertyTest {

  private static final long[] PAGE_KEYS = {0, 1, 7, 300_000, RowPageImage.MAX_PAGE_KEY};

  @Property(tries = 1_500)
  void everyPageComesBackAndIsWhatTheSpecificationSays(@ForAll final long seed) {
    requireAsSpecified(seed, false);
  }

  @Property(tries = 1_500)
  void everyPageOfXmlComesBackAndIsWhatTheSpecificationSays(@ForAll final long seed) {
    requireAsSpecified(seed, true);
  }

  /**
   * 500 elements of different names, four in a row, with 16 attributes each: the shapes take more than a page has room for at first, on a
   * thread that wrote no page before.
   */
  @Example
  void aPageWithShapesOfManyAttributesComesBack() throws Exception {
    final List<RowRecordFixture> records = new ArrayList<>();
    for (int slot = 0; slot < 500; slot++) {
      records.add(new RowRecordFixture(slot, 1, new long[] {5_000, -1, -1, -1, -1}, 0, 0, slot, 1, -1, 1, null,
          new RowRecordFixture.Xml(-1, -1, new long[0], LongStream.range(slot + 1, slot + 17).toArray()), 0, null));
    }
    final KeyValueLeafPage page = RowPageFixture.page(0, 1, records);
    try {
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final FutureTask<byte[]> image = new FutureTask<>(() -> RowPageRoundTrip.encode(page, shapes));
      Thread.ofPlatform().start(image);
      assertEquals(125, requireAsSpecified(image.get(), shapes.table(), 0, records).rows.size());
      new RowPageRoundTrip().requireSame(page, image.get(), shapes.table());
    } finally {
      page.close();
    }
  }

  /**
   * FMT-261: the key of a prefix and of a URI is any int, also one whose bits stand for no link or for a listed one where a distance
   * does. Here these names follow the keys of the element around them, of which the last one or none is listed.
   */
  @Example
  void theKeysOfNamesAreNoDistances() {
    for (int mark = Short.MIN_VALUE - 1; mark <= Short.MIN_VALUE + 4; mark++) {
      for (int attributes = 1; attributes <= 9; attributes++) {
        for (final boolean isListed : new boolean[] {false, true}) {
          final int slot = attributes + 1;
          final long[] keys = LongStream.rangeClosed(1, attributes).toArray();
          if (isListed) {
            keys[attributes - 1] = 1_000_000;
          }
          final List<RowRecordFixture> records = List.of(
              new RowRecordFixture(0, 1, new long[] {5_000, -1, -1, slot, slot}, 1, 1, 7, 1, -1, 1, null,
                  new RowRecordFixture.Xml(-1, -1, new long[0], keys), 0, null),
              new RowRecordFixture(slot, 1, new long[] {0, -1, -1, -1, -1}, 0, 0, 8, 1, -1, 1, null,
                  new RowRecordFixture.Xml(mark, mark, new long[0], new long[] {slot + 1}), 0, null),
              new RowRecordFixture(slot + 1, 2, new long[] {slot, -1, -1, -1, -1}, 0, 0, 9, 1, -1, 1, RowRecordFixture.text("v"),
                  new RowRecordFixture.Xml(mark, mark, new long[0], new long[0]), 0, null));
          requireAsSpecified(0, records);
          // The same with the two elements in one row.
          final List<RowRecordFixture> together = new ArrayList<>();
          together.add(new RowRecordFixture(0, 1, new long[] {5_000, -1, -1, 1, 1}, 1, 1, 7, 1, -1, 1, null,
              new RowRecordFixture.Xml(-1, -1, new long[0], Arrays.stream(keys).map(key -> key + 1).toArray()), 0, null));
          together.add(new RowRecordFixture(1, 1, new long[] {0, -1, -1, -1, -1}, 0, 0, 8, 1, -1, 1, null,
              new RowRecordFixture.Xml(mark, mark, new long[0], new long[] {900}), 0, null));
          assertEquals(1, requireAsSpecified(0, together).rows.size());
        }
      }
    }
  }

  private static RowPageModel requireAsSpecified(final long pageKey, final List<RowRecordFixture> records) {
    try (KeyValueLeafPage page = RowPageFixture.page(pageKey, 1, records)) {
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = RowPageRoundTrip.encode(page, shapes);
      new RowPageRoundTrip().requireSame(page, image, shapes.table());
      return requireAsSpecified(image, shapes.table(), pageKey, records);
    }
  }

  private static void requireAsSpecified(final long seed, final boolean xml) {
    final Random random = new Random(seed);
    final long pageKey = PAGE_KEYS[random.nextInt(PAGE_KEYS.length)];
    final List<RowRecordFixture> records = RowPageFixture.randomWithLabels(random, pageKey, xml);
    final KeyValueLeafPage page = RowPageFixture.page(pageKey, random.nextInt() >>> 1, records);
    try {
      final Map<Integer, List<Integer>> beside = RowPageFixture.addRecordsInOverflowPages(random, page, records);
      final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
      final byte[] image = RowPageRoundTrip.encode(page, shapes);
      new RowPageRoundTrip().requireSame(page, image, shapes.table());
      assertEquals(beside, requireAsSpecified(image, shapes.table(), pageKey, records).labelsBeside);
      if (isTree(pageKey, records)) {
        // FMT-266: a later transaction finds each shape in the table that it reads, and adds none a second time.
        final ShapeAppender later = new ShapeAppender(shapes.hasNewShapes()
            ? ShapeFixture.stored(shapes).complete()
            : ShapeTable.EMPTY);
        assertArrayEquals(image, RowPageRoundTrip.encode(page, later));
        assertFalse(later.hasNewShapes());
      }
    } finally {
      page.close();
    }
  }

  /** Random links make pages that no document has: a text or a comment has no children, and the path of its parent is that of an element. */
  private static boolean isTree(final long pageKey, final List<RowRecordFixture> records) {
    final Set<Long> leaves = records.stream().filter(RowPagePropertyTest::isTextOrComment)
                                   .map(fixture -> (pageKey << 10) + fixture.slot()).collect(Collectors.toSet());
    return records.stream().noneMatch(fixture -> isTextOrComment(fixture) && leaves.contains(fixture.links()[0]));
  }

  private static boolean isTextOrComment(final RowRecordFixture fixture) {
    return fixture.kind() == 3 || fixture.kind() == 8;
  }

  /** Compare with the slow reader and with the rules for rows, neither of which uses product code. */
  static RowPageModel requireAsSpecified(final byte[] image, final ShapeTable table, final long pageKey,
      final List<RowRecordFixture> records) {
    final RowPageImage read = RowPageImage.read(Bytes.wrapForRead(Arrays.copyOfRange(image, 1, image.length)));
    final RowPageModel model = RowPageModel.read(Arrays.copyOf(read.body(), read.bodyBytes()), pageKey,
        ShapeFixture.shapes(table));
    assertEquals(RowPageFixture.rows(pageKey, records), model.rows);
    assertEquals(records.size(), model.records.size());
    int next = 0;
    for (final Map.Entry<Integer, byte[]> recordEntry : model.records.entrySet()) {
      final RowRecordFixture expected = records.get(next++);
      assertEquals(expected.slot(), recordEntry.getKey());
      assertArrayEquals(expected.image(pageKey << 10), recordEntry.getValue(), () -> expected.toString());
      assertEquals(expected.label() == null
          ? List.of()
          : Arrays.stream(expected.label()).boxed().toList(), model.labels.getOrDefault(expected.slot(), List.of()));
    }
    return model;
  }
}
