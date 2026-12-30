/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.row.RowLanes;
import io.sirix.page.row.ValueClass;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-279, rules 1, 2 and 6: the values of one field of a page, from its lanes and from the records
 * beside them, against the records as the cursor gives them. The page is one of three revisions, so
 * that some rows are gone.
 */
@Verifies("FMT-279")
final class RowFieldScanConformanceTest {

  private static final int RECORDS = 900;
  private static final String[] FIELDS = {"id", "whole", "flag", "text", "own", "any", "list", "rare"};
  private static final String DOCUMENT = "jn:doc('db','r')";

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    RowScanStores.clearCaches();
  }

  private static String document() {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      json.append(i == 0
          ? "{\"id\":"
          : ",{\"id\":").append(i);
      if (i % 7 != 3) {
        json.append(",\"whole\":").append(i * 37 % 101 - 20);
      }
      json.append(",\"flag\":").append(i % 3 == 0).append(",\"text\":\"name ").append(i % 6);
      json.append("\",\"own\":\"text of its own ").append(i * 7_919 % 10_007).append('"');
      json.append(",\"any\":")
          .append(i % 5 == 0
              ? "\"name " + i % 3 + "\""
              : i % 5 == 1
                  ? "2.5"
                  : Integer.toString(i));
      if (i % 40 == 0) {
        json.append(",\"list\":[1,{\"text\":\"name 1\"}]");
      }
      if (i == 500) {
        json.append(",\"rare\":1");
      }
      json.append('}');
    }
    return json.append(']').toString();
  }

  private void write(final boolean mixed) {
    final Random random = new Random(7);
    final List<String> queries = new ArrayList<>(List.of("jn:store('db','r','" + document() + "')"));
    for (int i = 0; i < 12; i++) {
      final int recordIndex = random.nextInt(RECORDS - 20);
      queries.add("let $d := " + DOCUMENT + " return " + switch (i % 4) {
        case 0 -> "delete json $d[" + recordIndex + "]";
        case 1 -> "replace json value of $d[" + recordIndex + "].id with " + -i;
        case 2 -> "delete json $d[" + recordIndex + "].text";
        default -> "append json {\"id\":" + (2_000 + i) + ",\"text\":\"name 2\",\"flag\":true} into $d";
      });
    }
    write(mixed, queries);
  }

  private void write(final boolean mixed, final List<String> queries) {
    try (
        var store = BasicJsonDBStore.newBuilder()
                                    .location(directory)
                                    .storageType(StorageType.FILE_CHANNEL)
                                    .versioningType(VersioningType.INCREMENTAL)
                                    .build();
        var context =
            SirixQueryContext.createWithJsonStoreAndCommitStrategy(store, SirixQueryContext.CommitStrategy.AUTO);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      for (int i = 0; i < queries.size(); i++) {
        final boolean rows = !mixed || i % 2 == 0;
        try (final ForcedForms _ = ForcedForms.on((_, _) -> rows)) {
          new Query(chain, queries.get(i)).evaluate(context);
        }
      }
    }
    clearCaches();
  }

  private static KeyValueLeafPage page(final JsonNodeReadOnlyTrx cursor, final int page) {
    return (KeyValueLeafPage) cursor.getStorageEngineReader()
                                    .getRecordPage(
                                        new IndexLogKey(IndexType.DOCUMENT, page, 0, cursor.getRevisionNumber()))
                                    .page();
  }

  /** What the cursor says of each field with a name on a page: its slot, and its value as text. */
  private static Map<Integer, String> fieldsOf(final JsonNodeReadOnlyTrx cursor, final int page, final String name) {
    final Map<Integer, String> fields = new TreeMap<>();
    final long first = (long) page << Constants.NDP_NODE_COUNT_EXPONENT;
    for (int slot = 0; slot < Constants.NDP_NODE_COUNT; slot++) {
      if (cursor.moveTo(first + slot) && cursor.getKind() != NodeKind.JSON_DOCUMENT && cursor.getName() != null
          && cursor.getName().getLocalName().equals(name)) {
        fields.put(slot, switch (cursor.getKind()) {
          case OBJECT_NAMED_NUMBER -> "n" + new BigDecimal(cursor.getNumberValue().toString());
          case OBJECT_NAMED_BOOLEAN -> "b" + cursor.getBooleanValue();
          case OBJECT_NAMED_STRING -> "s" + cursor.getValue();
          default -> "?";
        });
      }
    }
    return fields;
  }

  private static String text(final RowLanes lanes, final long found) {
    final byte[] bytes = new byte[(int) (found >>> 32)];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = lanes.memory().get(ValueLayout.JAVA_BYTE, (int) found + i);
    }
    return "s" + new String(bytes, StandardCharsets.UTF_8);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void lanesAndRecordsTogetherAreTheFieldsOfThePage(final boolean mixed) {
    write(mixed);
    final Found found = requireFields(FIELDS);
    assertTrue(found.partly > 20 && found.inLanes > 5_000, found.toString());
    assertEquals(mixed, found.beside > 100, found.toString());
  }

  /**
   * Rule 5: a scan that comes back to a page of rows that are all live finds its different texts without opening it again. Whoever
   * comes first, or to a page with slots beside its rows, has to open it.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aPageThatAScanHasSeenGivesItsDifferentTextsAtOnce(final boolean mixed) {
    write(mixed);
    int atOnce = 0;
    int beside = 0;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final long pages = cursor.getMaxNodeKey() >>> Constants.NDP_NODE_COUNT_EXPONENT;
      cursor.moveToDocumentRoot();
      cursor.moveToFirstChild();
      cursor.moveToFirstChild();
      cursor.moveToFirstChild();
      while (!"text".equals(cursor.getName().getLocalName())) {
        assertTrue(cursor.moveToRightSibling());
      }
      final long path = cursor.getPathNodeKey();
      final RowFieldScan scan = RowFieldScan.ofField(cursor.keyForName("text"), path);
      for (int number = 0; number <= pages; number++) {
        final KeyValueLeafPage leaf = page(cursor, number);
        assertEquals(RowLanes.NOT_KNOWN, scan.textsOfWholePage(leaf), "page " + number + " before a scan");
        if (!scan.open(leaf)) {
          continue;
        }
        scan.textsOfPage();
        assertTrue(scan.open(leaf)); // the second scan writes the places of all values
        scan.textsOfPage();
        final RowFieldScan beginner = RowFieldScan.ofField(cursor.keyForName("text"), path);
        assertTrue(beginner.open(leaf));
        assertEquals(scan.textsOfPage(), beginner.textsOfPage(), "a scan that starts with page " + number);
        final int texts = scan.textsOfWholePage(leaf);
        if (leaf.slottedRest() != null) {
          beside++;
          assertEquals(RowLanes.NOT_KNOWN, texts, "page " + number + " with slots beside its rows");
        } else if (texts != RowLanes.NOT_KNOWN) {
          atOnce++;
          final Set<String> found = new HashSet<>();
          for (int i = 0; i < texts; i++) {
            found.add(text(scan.lanes(), scan.values[i]));
          }
          final long first = (long) number << Constants.NDP_NODE_COUNT_EXPONENT;
          final Map<Integer, String> fields = fieldsOf(cursor, number, "text");
          fields.keySet().removeIf(slot -> !cursor.moveTo(first + slot) || cursor.getPathNodeKey() != path);
          assertEquals(new HashSet<>(fields.values()), found, "page " + number);
          assertEquals(found.size(), texts, "page " + number + " gives a text twice");
        }
      }
    }
    assertTrue(atOnce > 0, "no page of the store has only live rows, so that this says nothing");
    assertEquals(mixed, beside > 0, beside + " pages with slots beside their rows");
  }

  /**
   * A field that many objects got later fills a page: 1,024 rows, all of one shape. No group is
   * larger.
   */
  @Test
  void aPageCanHaveARowInEverySlot() {
    final StringBuilder json = new StringBuilder("[{\"id\":0,\"t\":\"0\"}");
    for (int i = 1; i < 2_500; i++) {
      json.append(",{\"id\":").append(i).append(",\"t\":\"").append(i % 9).append("\"}");
    }
    write(false,
        List.of("jn:store('db','r','" + json + "]')",
            "for $o in " + DOCUMENT + "[] return insert json {\"z\":$o.id + 0} into $o",
            "for $o in " + DOCUMENT + "[] return insert json {\"s\":string($o.id mod 9)} into $o",
            "delete json " + DOCUMENT + "[1500].z"));
    assertTrue(requireFields("z", "s").full > 0, "no page has a row in every slot");
  }

  /**
   * A name that an object and an object in it both have is in one row twice. Such fields are not in
   * lanes; each is given as a record to read, and none of the page before.
   */
  @Test
  void aNameThatComesTwiceInARowIsReadRecordByRecord() {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < 1_500; i++) {
      json.append(i == 0
          ? "{\"a\":"
          : ",{\"a\":").append(i).append(",\"in\":{\"a\":\"").append(i % 11).append("\"}}");
    }
    write(false, List.of("jn:store('db','r','" + json + "]')"));
    final Found found = requireFields("a", "in");
    // Three fields, looked for twice. An object that is cut at the end of a page has them in several rows.
    assertEquals(2 * 3 * 1_500, found.inLanes + found.beside, found.toString());
    assertTrue(found.beside > 2 * 2 * 1_400, found.toString());
  }

  private record Found(int partly, int full, int inLanes, int beside) {
  }

  private Found requireFields(final String... names) {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      int partly = 0;
      int inLanes = 0;
      int beside = 0;
      int full = 0;
      final Map<String, RowFieldScan> scans = new TreeMap<>();
      for (int page = 0; page <= cursor.getMaxNodeKey() >>> Constants.NDP_NODE_COUNT_EXPONENT; page++) {
        final KeyValueLeafPage leaf = page(cursor, page);
        for (final String name : names) {
          final Map<Integer, String> fields = fieldsOf(cursor, page, name);
          // One for all pages, as in a query: nothing of the page before may be left in the answer.
          final RowFieldScan scan = scans.computeIfAbsent(name, _ -> RowFieldScan.ofField(cursor.keyForName(name), -1));
          if (!scan.open(leaf)) {
            continue;
          }
          // Twice: the second time the counts and rows of the first are in its memory.
          for (int run = 0; run < 2; run++) {
            assertTrue(scan.open(leaf));
            assertTrue(scan.hasName() || fields.isEmpty());
            assertTrue(!scan.hasName() || !name.equals("rare") || !fields.isEmpty(),
                "no shape of the page has the name");
            final int others = scan.slotCount();
            beside += others;
            final Map<String, Integer> counted = new TreeMap<>();
            for (int group = 0; group < scan.groups(); group++) {
              partly += scan.lanes().liveCount(group) < scan.lanes().rows(group)
                  ? 1
                  : 0;
              full += scan.lanes().rows(group) == Constants.NDP_NODE_COUNT
                  ? 1
                  : 0;
              inLanes += scan.lanes().liveCount(group);
              count(scan, group, counted);
            }
            for (int i = 0; i < scan.slotCount(); i++) {
              counted.merge(fields.get(scan.slots()[i]), 1, Integer::sum);
            }
            final Map<String, Integer> expected = new TreeMap<>();
            fields.values().forEach(value -> expected.merge(value, 1, Integer::sum));
            assertEquals(expected, counted, name + " of page " + page);
          }
          requireSlots(scan, leaf, fields);
        }
      }
      return new Found(partly, full, inLanes, beside);
    }
  }

  /** All live rows of all groups, left to be read one by one, are all fields, each once. */
  private static void requireSlots(final RowFieldScan scan, final KeyValueLeafPage leaf,
      final Map<Integer, String> fields) {
    assertTrue(scan.open(leaf));
    for (int group = 0; group < scan.groups(); group++) {
      if (scan.lanes().liveCount(group) != 0) {
        scan.leave(group);
      }
    }
    final int[] slots = Arrays.copyOf(scan.slots(), scan.slotCount());
    Arrays.sort(slots);
    assertEquals(fields.keySet().stream().toList(), Arrays.stream(slots).boxed().toList());
  }

  private static void count(final RowFieldScan scan, final int group, final Map<String, Integer> counted) {
    final RowLanes lanes = scan.lanes();
    if (lanes.liveCount(group) == 0 || scan.isCounted(group)) {
      return;
    }
    // What another lane may have left there.
    Arrays.fill(scan.values, -1);
    switch (lanes.lane(group, 0)) {
      case ValueClass.INTEGER, ValueClass.LONG -> {
        final int count = scan.decode(group);
        assertEquals(lanes.liveCount(group), count);
        final long[] values = Arrays.copyOf(scan.values, count);
        for (final long value : values) {
          counted.merge("n" + value, 1, Integer::sum);
        }
        requireRange(scan, group, values, -3, 40);
        requireRange(scan, group, values, Long.MIN_VALUE, Long.MAX_VALUE);
        requireRange(scan, group, values, 1_000_000, 2_000_000);
        requireRange(scan, group, values, values[count / 2], values[count / 2]);
      }
      case ValueClass.BOOLEAN -> {
        final int count = scan.decode(group);
        assertEquals(lanes.liveCount(group), count);
        for (int i = 0; i < count; i++) {
          counted.merge("b" + (scan.values[i] == 1), 1, Integer::sum);
        }
      }
      case ValueClass.TEXT -> {
        if (lanes.different() != 0) {
          final int different = scan.countTexts(group);
          assertEquals(lanes.different(), different);
          requireAllOfTheDictionaryCounted(scan, group);
          for (int code = 0; code < different; code++) {
            if (scan.counts[code] != 0) {
              counted.merge(text(lanes, lanes.textOfCode(code)), scan.counts[code], Integer::sum);
            }
          }
        } else {
          final int count = scan.ownTexts(group);
          assertEquals(lanes.liveCount(group), count);
          for (int i = 0; i < count; i++) {
            counted.merge(text(lanes, scan.values[i]), 1, Integer::sum);
          }
        }
      }
      default -> scan.leave(group);
    }
  }

  /**
   * So a text is looked at once in a page, however many shapes its rows have. The lanes stay where
   * they were.
   */
  private static void requireAllOfTheDictionaryCounted(final RowFieldScan scan, final int group) {
    final RowLanes lanes = scan.lanes();
    final long dictionary = lanes.dictionary();
    for (int other = group + 1; other < scan.groups(); other++) {
      if (lanes.liveCount(other) != 0 && lanes.lane(other, 0) == ValueClass.TEXT && lanes.different() != 0
          && lanes.dictionary() == dictionary) {
        assertTrue(scan.isCounted(other));
      }
    }
    lanes.lane(group, 0);
  }

  private static void requireRange(final RowFieldScan scan, final int group, final long[] values, final long low,
      final long high) {
    final long[] expected = Arrays.stream(values).filter(value -> value >= low && value <= high).toArray();
    Arrays.fill(scan.values, 4_711);
    final int count = scan.decodeRange(group, low, high);
    assertTrue(count != 0 || scan.values[0] == 4_711, "a lane without a number of the range is not decoded");
    assertEquals(Arrays.toString(expected), Arrays.toString(Arrays.copyOf(scan.values, count)));
    assertTrue(scan.aggregate(count));
    assertEquals(Arrays.stream(expected).sum(), scan.sum);
    assertEquals(Arrays.stream(expected).min().orElse(Long.MAX_VALUE), scan.min);
    assertEquals(Arrays.stream(expected).max().orElse(Long.MIN_VALUE), scan.max);
  }

  /**
   * A sum is taken as it is as long as a full page of such numbers cannot leave a {@code long}, up to
   * 2^52.
   */
  @Test
  void aSumIsNotTakenWhenItsNumbersAreVeryLarge() {
    final RowFieldScan scan = RowFieldScan.ofField(1, -1);
    final long limit = 1L << 52;
    scan.values = new long[1_024];
    for (final long value : new long[] {limit, -limit}) {
      Arrays.fill(scan.values, value);
      assertTrue(scan.aggregate(1_024));
      assertEquals(value * 1_024, scan.sum);
      scan.values[1_023] = value + Long.signum(value);
      assertFalse(scan.aggregate(1_024));
      assertEquals(value + Long.signum(value), value > 0
          ? scan.max
          : scan.min);
    }
  }

  /** The first thing that a scan reads can be the numbers of a range, and it reads them without having read others. */
  @Test
  void theNumbersOfARangeCanBeTheFirstThatAScanReads() {
    write(false, List.of("jn:store('db','r','[{\"id\":3},{\"id\":8},{\"id\":5}]')"));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final RowFieldScan scan = RowFieldScan.ofField(cursor.keyForName("id"), -1);
      assertTrue(scan.open(page(cursor, 0)));
      assertEquals(1, scan.groups());
      scan.lanes().lane(0, 0);
      assertEquals(2, scan.decodeRange(0, 4, 9));
      assertTrue(scan.aggregate(2));
      assertEquals(13, scan.sum);
    }
  }

  /** A row is taken if it is live, whichever word of the bitmap it is in. */
  @Test
  void onlyLiveRowsAreTaken() {
    write(false);
    int gone = 0;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final int[] slots = new int[Constants.NDP_NODE_COUNT];
      for (int page = 0; page <= cursor.getMaxNodeKey() >>> Constants.NDP_NODE_COUNT_EXPONENT; page++) {
        final RowFieldScan scan = RowFieldScan.ofField(cursor.keyForName("id"), -1);
        assertTrue(scan.open(page(cursor, page)));
        for (int group = 0; group < scan.groups(); group++) {
          scan.takeLive(group);
          scan.lanes().slots(group, 0, slots);
          for (int row = 0; row < scan.lanes().rows(group); row++) {
            assertEquals(slots[row] >= 0, scan.isTaken(row));
            gone += slots[row] < 0
                ? 1
                : 0;
          }
        }
      }
    }
    assertTrue(gone > 2, "no row is gone");
  }

  /**
   * 298 rows of one shape and then 64 of another, which fill one word of a bitmap: what the first
   * left behind this word is not taken for a row of the second.
   */
  @Test
  void theRowsOfTheGroupInFrontAreNotThoseOfTheNext() {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < 362; i++) {
      json.append(i == 0
          ? "{"
          : ",{")
          .append("\"id\":")
          .append(i)
          .append(i < 298
              ? ",\"more\":1}"
              : "}");
    }
    write(false,
        List.of("jn:store('db','r','" + json + "]')", "let $d := " + DOCUMENT + " return delete json $d[320]"));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final RowFieldScan scan = RowFieldScan.ofField(cursor.keyForName("id"), -1);
      assertTrue(scan.open(page(cursor, 0)));
      final List<Integer> large = new ArrayList<>();
      final List<Integer> small = new ArrayList<>();
      for (int group = 0; group < scan.groups(); group++) {
        if (scan.lanes().rows(group) == 298) {
          large.add(group);
        } else if (scan.lanes().rows(group) == 64) {
          small.add(group);
        }
      }
      assertEquals(1, large.size());
      assertEquals(1, small.size());
      final int liveOfSmall = scan.lanes().liveCount(small.getFirst());
      assertTrue(liveOfSmall < 64, "no row is gone");
      final int others = scan.slotCount();
      scan.leave(large.getFirst());
      assertEquals(others + 298, scan.slotCount());
      scan.leave(small.getFirst());
      assertEquals(others + 298 + liveOfSmall, scan.slotCount());
      scan.takeLive(large.getFirst());
      scan.lanes().lane(small.getFirst(), 0);
      assertEquals(liveOfSmall, scan.decode(small.getFirst()));
      assertEquals(liveOfSmall,
          Arrays.stream(scan.values, 0, liveOfSmall)
                .distinct()
                .filter(id -> id >= 298 && id < 362 && id != 320)
                .count());
      assertEquals(scan.slotCount(), Arrays.stream(scan.slots(), 0, scan.slotCount()).distinct().count());
    }
  }
}
