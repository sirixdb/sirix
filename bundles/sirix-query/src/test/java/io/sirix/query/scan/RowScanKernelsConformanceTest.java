/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.Dbl;
import io.brackit.query.atomic.Dec;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.Null;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jsonitem.object.ArrayObject;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.page.ForcedForms;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Predicate;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-279, rules 3 to 5: what each kernel of a scan says of the values in rows, against a model that
 * has the records as plain values. A query reaches some kernels only in a plan of its own, so the
 * kernels are asked here without a query.
 */
@Verifies("FMT-279")
@Isolated
final class RowScanKernelsConformanceTest {

  private static final int RECORDS = 1_100;
  private static final String[] SOURCE = {"[]"};
  private static final String[] LARGE = {"9223372036854775807", "9223372036854775806", "-9223372036854775808", "5"};
  private static final String[] DIGITS = {"99999999999999999999.5", "0.1234567890123456789012345", "-12345678901234567890.25",
      "-99999999999999999999"};
  private static final String[] DOUBLES = {"1.5e0", "2.0e0", "-1.25e2", "4.0e1"};
  private static final String[] TIMES = {"\"2024-02-29\"", "\"2024-03-01T10:15:30\"", "\"2024-03-01T10:15:30Z\"",
      "\"2024-03-01T10:15:30.125Z\"", "\"1969-12-31\"", "\"no time\""};

  /** Every object has these. The kernel for texts keeps its answer only if each object gave a text. */
  private static final List<String> OF_ALL = List.of("id", "title", "note", "day");
  /** Fields of which each value is a number, a text, true, false or null. */
  private static final List<String> SCALARS = List.of("id", "title", "note", "day", "whole", "large", "decimal", "digits",
      "double", "number", "name", "own", "at", "on", "yes", "no", "rare", "any");

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    RowScanStores.clearCaches();
  }

  // ==================== THE MODEL ====================

  /** The value of a field of a record as JSON, or null if the record has no such field. */
  private static String value(final String field, final int recordIndex, final Random random) {
    return switch (field) {
      case "id" -> Integer.toString(recordIndex);
      case "whole" -> Integer.toString(random.nextInt(7) - 2);
      case "large" -> LARGE[random.nextInt(LARGE.length)];
      case "decimal" -> random.nextInt(90) + "." + (11 + random.nextInt(8)); // no zero at the end
      case "digits" -> DIGITS[random.nextInt(DIGITS.length)];
      case "double" -> DOUBLES[random.nextInt(DOUBLES.length)];
      case "number" -> recordIndex / 90 % 2 == 0
          ? Integer.toString(random.nextInt(5))
          : random.nextInt(5) + ".75";
      case "name", "title" -> "\"name " + random.nextInt(9) + '"';
      case "own", "note" -> random.nextInt(40) == 0
          ? "\"\""
          : "\"own " + recordIndex * 31 % 1_009 + '"';
      case "at", "day" -> TIMES[recordIndex / 3 % 2 == 0
          ? recordIndex / 100 % TIMES.length
          : random.nextInt(TIMES.length)];
      case "on" -> Boolean.toString(random.nextInt(3) == 0);
      case "yes" -> "true";
      case "no" -> "false";
      case "rare" -> recordIndex >= 500 && recordIndex < 530
          ? Integer.toString(recordIndex % 4)
          : null;
      case "any" -> switch (random.nextInt(5)) {
        case 0 -> "7";
        case 1 -> "\"seven\"";
        case 2 -> "true";
        case 3 -> "null";
        default -> "7.25";
      };
      case "part" -> switch (random.nextInt(3)) {
        case 0 -> "{\"text\":\"three\"}";
        case 1 -> "[\"four\",5]";
        default -> "6";
      };
      case "tags" -> "[\"tag " + random.nextInt(4) + "\"," + recordIndex % 5 + ",\"tag " + random.nextInt(9) + "\"]";
      default -> throw new IllegalArgumentException(field);
    };
  }

  private static List<Map<String, Object>> records(final Random random, final StringBuilder json) {
    final List<String> fields = new ArrayList<>(SCALARS);
    fields.add("part");
    fields.add("tags");
    final List<Map<String, Object>> records = new ArrayList<>(RECORDS);
    int missing = 0;
    for (int recordIndex = 0; recordIndex < RECORDS; recordIndex++) {
      if (random.nextInt(8) == 0) {
        final int some = random.nextInt(1 << fields.size());
        missing = some & random.nextInt(1 << fields.size()) & -1 << OF_ALL.size(); // about a quarter of the others
      }
      final Map<String, Object> values = new HashMap<>();
      json.append(recordIndex == 0
          ? "[{"
          : ",{");
      for (int field = 0; field < fields.size(); field++) {
        final String name = fields.get(field);
        final String value = value(name, recordIndex, random);
        if (value != null && (missing >>> field & 1) == 0) {
          json.append(values.isEmpty()
              ? "\""
              : ",\"").append(name).append("\":").append(value);
          values.put(name, parse(value));
        }
      }
      json.append('}');
      records.add(values);
    }
    json.append(']');
    return records;
  }

  /** What a group of the value has as its key. */
  private static Object parse(final String value) {
    return switch (value.charAt(0)) {
      case '"' -> new Str(value.substring(1, value.length() - 1));
      case 't' -> Bool.TRUE;
      case 'f' -> Bool.FALSE;
      case 'n' -> Null.INSTANCE;
      case '{', '[' -> value;
      default -> value.indexOf('e') >= 0
          ? new Dbl(Double.parseDouble(value))
          : value.indexOf('.') >= 0
              ? new Dec(new BigDecimal(value))
              : value.length() < 20
                  ? new Int64(Long.parseLong(value))
                  : new Dec(new BigDecimal(value));
    };
  }

  private static List<BigDecimal> numbers(final List<Map<String, Object>> records, final String field) {
    final List<BigDecimal> numbers = new ArrayList<>();
    for (final Map<String, Object> values : records) {
      switch (values.get(field)) {
        case Int64 whole -> numbers.add(BigDecimal.valueOf(whole.longValue()));
        case Dec decimal -> numbers.add(decimal.decimalValue());
        case Dbl real -> numbers.add(BigDecimal.valueOf(real.doubleValue()));
        case null, default -> {
          // no number
        }
      }
    }
    return numbers;
  }

  private static List<Map<String, Object>> filter(final List<Map<String, Object>> records,
      final Predicate<Map<String, Object>> filter) {
    return records.stream().filter(filter).toList();
  }

  private static List<String> groups(final List<Map<String, Object>> records, final String... fields) {
    final Map<List<String>, Long> counts = new HashMap<>();
    final Map<List<String>, Sequence[]> keys = new HashMap<>();
    for (final Map<String, Object> values : records) {
      final Sequence[] key = new Sequence[fields.length + 1];
      final List<String> name = new ArrayList<>();
      for (int i = 0; i < fields.length; i++) {
        key[i] = (Sequence) values.getOrDefault(fields[i], Null.INSTANCE);
        // An object without the field and one with a null are two groups, and both have a null as their key.
        name.add(values.containsKey(fields[i])
            ? key[i].getClass().getSimpleName() + key[i]
            : "missing");
      }
      counts.merge(name, 1L, Long::sum);
      keys.put(name, key);
    }
    final QNm[] names = new QNm[fields.length + 1];
    for (int i = 0; i < fields.length; i++) {
      names[i] = new QNm(fields[i]);
    }
    names[fields.length] = new QNm("count");
    final List<String> groups = new ArrayList<>();
    counts.forEach((name, count) -> {
      final Sequence[] group = keys.get(name);
      group[fields.length] = new Int64(count);
      groups.add(text(new ArrayObject(names, group)));
    });
    groups.sort(null);
    return groups;
  }

  // ==================== THE STORE ====================

  private void write(final String json, final ForcedForms forms, final int leastRowPages, final boolean summary) {
    final long rowPages = ForcedForms.rowPages();
    try (forms) {
      RowScanStores.write(directory, json, VersioningType.FULL, 0, summary);
    }
    assertTrue(ForcedForms.rowPages() >= rowPages + leastRowPages, "too few row pages: " + ForcedForms.declined());
    RowScanStores.clearCaches();
  }

  @FunctionalInterface
  private interface Kernel {
    Sequence run(SirixVectorizedExecutor executor);
  }

  /** An executor keeps its answers, so each kernel gets one of its own. */
  private static Sequence run(final JsonResourceSession session, final int revision, final String what,
      final Kernel kernel) {
    final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(session, revision, 2);
    try {
      final Sequence answer = kernel.run(executor);
      assertNotNull(answer, what + " is left to somebody else");
      return answer;
    } finally {
      executor.close();
    }
  }

  private static String text(final Sequence sequence) {
    final StringWriter text = new StringWriter();
    try (PrintWriter out = new PrintWriter(text)) {
      new StringSerializer(out).serialize(sequence);
    }
    return text.toString();
  }

  private static List<String> items(final Sequence sequence) {
    final List<String> items = new ArrayList<>();
    try (Iter iterator = sequence.iterate()) {
      for (Item item = iterator.next(); item != null; item = iterator.next()) {
        items.add(text(item));
      }
    }
    items.sort(null);
    return items;
  }

  private static void requireNumber(final BigDecimal expected, final Sequence answer, final String what) {
    final String text = text(answer);
    assertTrue(!text.isEmpty(), what + " is empty");
    assertEquals(0, expected.compareTo(new BigDecimal(text)), what + " is " + text + " and not " + expected);
  }

  private record Filter(PredicateNode node, Predicate<Map<String, Object>> model) {
  }

  private static boolean isNumberInOrder(final Map<String, Object> values, final String field,
      final Predicate<BigDecimal> order) {
    return numbers(List.of(values), field).stream().anyMatch(order);
  }

  private static boolean hasTag(final Map<String, Object> values, final String tag) {
    return values.get("tags") instanceof String tags && tags.contains('"' + tag + '"');
  }

  private static List<Filter> filters() {
    return List.of(
        new Filter(new PredicateNode.NumCmp("id", "lt", 640L),
            values -> isNumberInOrder(values, "id", id -> id.longValue() < 640)),
        new Filter(new PredicateNode.NumCmp("whole", "gt", 1L),
            values -> isNumberInOrder(values, "whole", whole -> whole.longValue() > 1)),
        // A number that no value has, and that a whole number is not compared with as it is.
        new Filter(new PredicateNode.DecCmp("whole", "le", new BigDecimal("1.5")),
            values -> isNumberInOrder(values, "whole", whole -> whole.longValue() <= 1)),
        new Filter(new PredicateNode.DecCmp("whole", "ge", new BigDecimal("0.5")),
            values -> isNumberInOrder(values, "whole", whole -> whole.longValue() >= 1)),
        new Filter(new PredicateNode.DecCmp("whole", "eq", new BigDecimal("2.0")),
            values -> isNumberInOrder(values, "whole", whole -> whole.longValue() == 2)),
        new Filter(new PredicateNode.DecCmp("whole", "ne", new BigDecimal("2.0")),
            values -> isNumberInOrder(values, "whole", whole -> whole.longValue() != 2)),
        new Filter(new PredicateNode.DecCmp("number", "ge", new BigDecimal("2.75")),
            values -> isNumberInOrder(values, "number", number -> number.compareTo(new BigDecimal("2.75")) >= 0)),
        new Filter(new PredicateNode.NumCmp("whole", "gt", 1_000L), _ -> false),
        new Filter(new PredicateNode.StrEq("name", "name 3"),
            values -> new Str("name 3").equals(values.get("name"))),
        new Filter(new PredicateNode.BoolRef("on"), values -> values.get("on") == Bool.TRUE),
        new Filter(
            new PredicateNode.And(
                List.of(new PredicateNode.BoolRef("on"), new PredicateNode.NumCmp("rare", "ge", 1L))),
            values -> values.get("on") == Bool.TRUE
                && isNumberInOrder(values, "rare", rare -> rare.longValue() >= 1)));
  }

  /** Not every kernel for groups and sums knows these filters, on rows or slots, so only the one that counts is asked. */
  private static List<Filter> filtersOfArrays() {
    return List.of(new Filter(new PredicateNode.ArrayContains("tags", "tag 7"), values -> hasTag(values, "tag 7")),
        new Filter(
            new PredicateNode.And(
                List.of(new PredicateNode.NumCmp("id", "ge", 300L), new PredicateNode.ArrayContains("tags", "tag 1"))),
            values -> isNumberInOrder(values, "id", id -> id.longValue() >= 300) && hasTag(values, "tag 1")));
  }

  private static void requireCount(final JsonResourceSession session, final int revision, final Filter filter,
      final List<Map<String, Object>> found) {
    assertEquals(Integer.toString(found.size()),
        text(run(session, revision, "count of " + filter.node,
            executor -> executor.executePredicateCount(null, SOURCE, filter.node))),
        filter.node.toString());
  }

  private void requireAnswersOfTheModel(final List<Map<String, Object>> records) {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final int revision = cursor.getRevisionNumber();
      for (final String field : SCALARS) {
        // An object without the field has no value, and a null is one.
        final long different =
            groups(filter(records, values -> values.containsKey(field)), field).size();
        for (int run = 0; run < 2; run++) { // the second one knows of each page that it is whole
          assertEquals(Long.toString(different),
              text(run(session, revision, "distinct " + field,
                  executor -> executor.executeCountDistinct(null, SOURCE, field))),
              "different values of " + field);
        }
        assertEquals(groups(records, field),
            items(run(session, revision, "groups of " + field,
                executor -> executor.executeGroupByCount(null, SOURCE, field))),
            "groups of " + field);
      }
      assertEquals(groups(records, "name", "on"),
          items(run(session, revision, "two keys", executor -> executor.executeGroupByCountMulti(null, SOURCE,
              new String[] {"name", "on"}, new String[] {"name", "on"}, "count", null))));
      for (final String field : List.of("id", "whole", "name", "own", "at", "yes", "rare", "any", "part")) {
        assertEquals(Integer.toString(filter(records, values -> values.containsKey(field)).size()),
            text(run(session, revision, "count of " + field,
                executor -> executor.executeAggregate(null, SOURCE, "count", field))),
            "objects with " + field);
      }
      for (final String field : List.of("id", "whole", "large", "decimal", "digits", "double", "number", "rare")) {
        final List<BigDecimal> numbers = numbers(records, field);
        requireAggregates(numbers, field, function -> run(session, revision, function + " of " + field,
            executor -> executor.executeAggregate(null, SOURCE, function, field)));
      }
      // Objects and arrays are no numbers. A sum that leaves them out is an answer to another question.
      assertThrows(VectorizedRouteRefusedException.class,
          () -> run(session, revision, "sum of part", executor -> executor.executeAggregate(null, SOURCE, "sum", "part")));
      for (final Filter filter : filtersOfArrays()) {
        requireCount(session, revision, filter, filter(records, filter.model));
      }
      for (final Filter filter : filters()) {
        final List<Map<String, Object>> found = filter(records, filter.model);
        requireCount(session, revision, filter, found);
        for (final String field : SCALARS) {
          assertEquals(groups(found, field),
              items(run(session, revision, "groups of " + field + " of " + filter.node,
                  executor -> executor.executePredicateGroupByCount(null, SOURCE, filter.node, field))),
              "groups of " + field + " of " + filter.node);
          assertEquals(groups(found, field), items(run(session, revision, "groups of " + field + " of " + filter.node,
              executor -> executor.executeGroupByCountMulti(null, SOURCE, new String[] {field}, new String[] {field},
                  "count", filter.node))), "groups of one of several fields, " + field + " of " + filter.node);
        }
        assertEquals(groups(found, "name", "whole"),
            items(run(session, revision, "two keys of " + filter.node,
                executor -> executor.executeGroupByCountMulti(null, SOURCE, new String[] {"name", "whole"},
                    new String[] {"name", "whole"}, "count", filter.node))));
        for (final String field : List.of("id", "whole")) {
          final List<BigDecimal> numbers = numbers(found, field);
          if (!numbers.isEmpty()) {
            requireAggregates(numbers, field + " of " + filter.node,
                function -> run(session, revision, function + " of " + field + " of " + filter.node,
                    executor -> executor.executePredicateAggregate(null, SOURCE, filter.node, function, field)));
          }
        }
      }
    }
  }

  @FunctionalInterface
  private interface Aggregate {
    Sequence of(String function);
  }

  private static void requireAggregates(final List<BigDecimal> numbers, final String what, final Aggregate aggregate) {
    if (!"double".equals(what)) { // a sum of doubles depends on their order, so no kernel makes it
      requireNumber(numbers.stream().reduce(BigDecimal.ZERO, BigDecimal::add), aggregate.of("sum"), "sum of " + what);
    }
    requireNumber(numbers.stream().min(BigDecimal::compareTo).orElseThrow(), aggregate.of("min"), "min of " + what);
    requireNumber(numbers.stream().max(BigDecimal::compareTo).orElseThrow(), aggregate.of("max"), "max of " + what);
  }

  /**
   * A text in an overflow page is in no lane. A page of several fragments with one of them cannot be counted fragment by fragment, and the
   * records beside it MUST NOT be lost for that.
   */
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = "FULL", mode = EnumSource.Mode.EXCLUDE)
  void aTextOnAnOverflowPageHidesNoRecordOfItsPage(final VersioningType versioning) {
    final String large = "large ".repeat(3_000);
    final StringBuilder json = new StringBuilder(RECORDS * 40);
    for (int recordIndex = 0; recordIndex < RECORDS; recordIndex++) {
      json.append(recordIndex == 0
          ? '['
          : ',').append("{\"id\":").append(recordIndex).append(",\"text\":\"").append(recordIndex % 200 == 77
              ? large
              : "name " + recordIndex % 4).append("\"}");
    }
    try (final ForcedForms _ = ForcedForms.on((_, _) -> true)) {
      RowScanStores.write(directory, json.append(']').toString(), versioning, 0, true);
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
          final JsonResourceSession session = database.beginResourceSession("r");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        for (int recordIndex = 0; recordIndex < RECORDS; recordIndex += 50) { // each page gets a second fragment
          assertTrue(writer.moveTo(3L + 3L * recordIndex) && writer.getKind() == NodeKind.OBJECT_NAMED_NUMBER);
          writer.setNumberValue(-recordIndex);
        }
        writer.commit();
      }
    }
    RowScanStores.clearCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r")) {
      final int names = (int) IntStream.range(0, RECORDS).filter(i -> i % 200 != 77 && i % 4 == 1).count();
      assertEquals(Integer.toString(names), text(run(session, 2, "count of a name",
          executor -> executor.executePredicateCount(null, SOURCE, new PredicateNode.StrEq("text", "name 1")))));
      assertEquals(Integer.toString(RECORDS / 200 + 1), text(run(session, 2, "count of the large text",
          executor -> executor.executePredicateCount(null, SOURCE, new PredicateNode.StrEq("text", large)))));
    }
  }

  /** The first day of the count is stored as 0. A value of the page in front that stands where the last one of this page is written is none. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aTimeThatComesOnceIsCounted(final boolean rows) {
    for (final int last : new int[] {1, 2, 300}) {
      final List<Map<String, Object>> records = new ArrayList<>();
      final StringBuilder json = new StringBuilder("[");
      for (int recordIndex = 0; recordIndex < last; recordIndex++) {
        final String day = recordIndex == last - 1
            ? "\"1970-01-01\""
            : "\"" + LocalDate.ofEpochDay(20_000 + recordIndex) + '"';
        records.add(Map.of("day", parse(day)));
        json.append(recordIndex == 0
            ? ""
            : ",").append("{\"day\":").append(day).append('}');
      }
      final Path location = directory.resolve("last" + last);
      try (final ForcedForms _ = ForcedForms.on((_, _) -> rows)) {
        RowScanStores.write(location, json.append(']').toString(), VersioningType.FULL, 0, true);
      }
      RowScanStores.clearCaches();
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(location.resolve("db"));
          final JsonResourceSession session = database.beginResourceSession("r")) {
        assertEquals(Integer.toString(last), text(
            run(session, 1, "different days", executor -> executor.executeCountDistinct(null, SOURCE, "day"))));
        assertEquals(groups(records, "day"),
            items(run(session, 1, "groups of days", executor -> executor.executeGroupByCount(null, SOURCE, "day"))));
      }
    }
  }

  @Test
  void eachKernelSaysOfRowsWhatTheModelSays() {
    final StringBuilder json = new StringBuilder(RECORDS * 250);
    final List<Map<String, Object>> records = records(new Random(11), json);
    write(json.toString(), ForcedForms.rows(), 10, true);
    requireAnswersOfTheModel(records);
  }

  @Test
  void eachKernelSaysOfBothFormsWhatTheModelSays() {
    final StringBuilder json = new StringBuilder(RECORDS * 250);
    final List<Map<String, Object>> records = records(new Random(12), json);
    write(json.toString(), ForcedForms.on((pageKey, _) -> (pageKey & 1) == 0), 5, true);
    requireAnswersOfTheModel(records);
  }

  @Test
  void eachKernelSaysOfSlotsWhatTheModelSays() {
    final StringBuilder json = new StringBuilder(RECORDS * 250);
    final List<Map<String, Object>> records = records(new Random(13), json);
    write(json.toString(), ForcedForms.slotted(), 0, true);
    requireAnswersOfTheModel(records);
  }

  /** A scan then asks the ancestors of each record whether it is at the place of the source, and takes nothing from lanes. */
  @Test
  void eachKernelSaysOfRowsWithoutAPathSummaryWhatTheModelSays() {
    final StringBuilder json = new StringBuilder(RECORDS * 250);
    final List<Map<String, Object>> records = records(new Random(14), json);
    write(json.toString(), ForcedForms.rows(), 10, false);
    requireAnswersOfTheModel(records);
  }

  /**
   * The first value is a text, so the kernel for texts is asked. Others are numbers, and it has to say that it did not count them.
   */
  @Test
  void valuesThatAreNoTextsAreLeftToAnotherKernel() {
    final StringBuilder json = new StringBuilder("[");
    final List<Map<String, Object>> records = new ArrayList<>();
    for (int i = 0; i < RECORDS; i++) {
      final String value = i % 200 < 150
          ? "\"text " + i % 7 + '"'
          : Integer.toString(i % 3);
      json.append(i == 0
          ? ""
          : ",").append("{\"id\":").append(i).append(",\"mixed\":").append(value).append(",\"more\":\"more and more\"}");
      records.add(Map.of("mixed", parse(value)));
    }
    write(json.append(']').toString(), ForcedForms.rows(), 2, true);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r")) {
      assertEquals(groups(records, "mixed"), items(run(session, 1, "groups of mixed",
          executor -> executor.executeGroupByCount(null, SOURCE, "mixed"))));
      assertEquals("10", text(run(session, 1, "different mixed",
          executor -> executor.executeCountDistinct(null, SOURCE, "mixed"))));
    }
  }
}
