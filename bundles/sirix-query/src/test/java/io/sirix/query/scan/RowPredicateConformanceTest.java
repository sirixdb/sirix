/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.row.RowLanes;
import io.sirix.page.row.ValueClass;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.scan.SirixVectorizedExecutor.CompiledPredicate;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-279, rules 3 to 5: which rows a predicate takes from the lanes, against a model that has the
 * records as plain values. Values and literals are few and close to each other, so that equal ones
 * and neighbours meet.
 */
@Verifies("FMT-279")
@Verifies("QRY-208")
final class RowPredicateConformanceTest {

  private static final int RECORDS = 1_200;
  private static final int PREDICATES = 2_000;
  private static final String DOCUMENT = "jn:doc('db','r')";
  private static final String RECORDS_WITH_QUESTION_MARKS =
      "jn:store('db','r','[{\"t\":\"?\"},{\"t\":\"a?b\"},{\"t\":\"z\"},{\"t\":\"\uFFFD\"}]')";

  /** For each field the values that it takes; no value at all is one of them. */
  private static final Map<String, String[]> VALUES =
      Map.ofEntries(Map.entry("whole", new String[] {"0", "1", "2", "3", "-1", "-7", "40", "1000"}),
          Map.entry("large",
              new String[] {"5", "2147483647", "2147483648", "-2147483649", "9007199254740993", "9223372036854775807",
                  "-9223372036854775808"}),
          Map.entry("decimal",
              new String[] {"1.5", "1.50", "-0.01", "2.0", "2.25", "99999999999999999999.5", "40.125", "-7.75",
                  // Up to 14 digits behind the point a decimal is compared as a whole number.
                  "0.12345678901234", "0.123456789012345", "2.00000000000000",
                  "0.00000000000000000000000000000001", "0.0000000000000000000000000000001"}),
          Map.entry("price", new String[] {"#.5", "#.25", "-#.01", "#.125", "#.0"}),
          Map.entry("double", new String[] {"1.5e0", "0.0e0", "2.0e0", "1.0e300", "-1.0e-300", "4.0e1"}),
          Map.entry("time",
              new String[] {"\"2024-02-28\"", "\"2024-02-29T00:00:00\"", "\"2024-02-29 10:15:30\"",
                  "\"2024-03-01T10:15:30Z\"", "\"1969-12-31\"", "\"2024-02-29\"", "\"1969-12-31T23:59:59\"",
                  "\"2024-03-01T10:15:30.125Z\""}),
          Map.entry("at",
              new String[] {"\"2024-03-01T10:15:30\"", "\"2024-03-01T10:15:31\"", "\"1969-12-31T23:59:59\""}),
          Map.entry(
              "text",
              new String[] {"\"\"", "\"a\"", "\"ab\"", "\"b\"", "\"bab\"", "\"z\u00FC\"", "\"\uFFFD\"",
                  "\"\uD83D\uDE00\""}),
          Map.entry("wide",
              new String[] {"\"" + "~".repeat(900) + "\"", "\"" + "~".repeat(901) + "a\"",
                  "\"" + "~".repeat(700) + "b\""}),
          Map.entry("own", new String[] {"\"own #\"", "\"#\"", "\"ab # ab\""}),
          Map.entry("flag", new String[] {"true", "false"}), Map.entry("any", new String[] {"1", "2.0", "2.0e0",
              "\"a\"", "\"2024-02-29\"", "true", "null", "{\"n\":1}", "9223372036854775807"}));

  private static final List<String> FIELDS = VALUES.keySet().stream().sorted().toList();
  private static final String[] OPERATORS = {"lt", "le", "gt", "ge", "eq", "ne"};
  private static final Object[] NUMBERS = {0L, 1L, 2L, 3L, 41L, -8L, 2147483648L, 9007199254740992L, 9007199254740993L,
      Long.MAX_VALUE, Long.MIN_VALUE, 1.5, 2.0, -0.5, 1e300, 1e301, -1e301, 9.223372036854775807e18,
      new BigDecimal("1.5"), new BigDecimal("2"), new BigDecimal("2.25"), new BigDecimal("2.250"),
      new BigDecimal("-0.01"), new BigDecimal("-0.011"), new BigDecimal("99999999999999999999.5"),
      new BigDecimal("-99999999999999999999"), new BigDecimal("40.125"), 500L, 500.5, new BigDecimal("500.25"),
      Double.NEGATIVE_INFINITY, new BigDecimal("0.00000000000000000000000000000001"),
      new BigDecimal("0.12345678901234"), new BigDecimal("0.123456789012345")};
  private static final String[] TEXTS = {"", "a", "ab", "aa", "b", "ba", "z", "\u00FC", "\uFFFD", "\uD83D\uDE00",
      "own 7", "own ", "7", "2024", "2024-02-29", "2024-02-30", "2024-03-01T10:15:30", "2024-03-01T10:15:30Z",
      "2024-03-01T10:15:30.125Z", "1969-12-31", "-", "~", "0"};

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    RowScanStores.clearCaches();
  }

  // ==================== THE MODEL ====================

  private static List<Map<String, Object>> records(final Random random, final StringBuilder json) {
    final List<Map<String, Object>> records = new ArrayList<>();
    for (int i = 0; i < RECORDS; i++) {
      final Map<String, Object> fieldValues = new HashMap<>();
      json.append(i == 0
          ? "[{\"id\":"
          : ",{\"id\":").append(i);
      fieldValues.put("id", (long) i);
      for (final String field : FIELDS) {
        final String[] values = VALUES.get(field);
        // Most records have all fields, so that a page has few shapes and lanes of several rows.
        if (i % 4 != 0 || random.nextInt(6) != 0) {
          final String value = values[random.nextInt(i % 5 == 0
              ? values.length
              : Math.min(4, values.length))].replace("#", Integer.toString(random.nextInt(1_000)));
          json.append(",\"").append(field).append("\":").append(value);
          fieldValues.put(field, parse(value));
        }
      }
      json.append('}');
      records.add(fieldValues);
    }
    json.append(']');
    return records;
  }

  private static Object parse(final String value) {
    return switch (value.charAt(0)) {
      case '"' -> value.substring(1, value.length() - 1);
      case 't', 'f' -> Boolean.parseBoolean(value);
      case 'n' -> NULL;
      case '{' -> new Object();
      default -> value.indexOf('e') >= 0
          ? Double.valueOf(value)
          : value.indexOf('.') >= 0
              ? new BigDecimal(value)
              : Long.valueOf(value);
    };
  }

  /** What a member has that is there and null. */
  private static final Object NULL = new Object();

  /** What a predicate says of a record: the table of QRY-208, and where the lanes may not decide. */
  private enum Says {
    NO, YES, LEFT;

    static Says of(final boolean answer) {
      return answer
          ? YES
          : NO;
    }
  }

  /**
   * @param strict whether all parts are asked, so that one that the lanes may not decide shows also
   *        behind one that decides the whole
   */
  private static Says says(final PredicateNode predicate, final Map<String, Object> fieldValues,
      final boolean strict) {
    return switch (predicate) {
      case PredicateNode.And and -> joined(and.children(), fieldValues, strict, Says.NO);
      case PredicateNode.Or or -> joined(or.children(), fieldValues, strict, Says.YES);
      case PredicateNode.Not not -> switch (says(not.child(), fieldValues, strict)) {
        case NO -> Says.YES;
        case YES -> Says.NO;
        case LEFT -> Says.LEFT;
      };
      case PredicateNode.BoolRef flag -> {
        final Object value = fieldValues.get(flag.field());
        yield value instanceof Boolean || value == null || value == NULL
            ? Says.of(Boolean.TRUE.equals(value))
            : Says.LEFT;
      }
      case PredicateNode.NumCmp number -> compared(number.op(), fieldValues.get(number.field()), number.value());
      case PredicateNode.FpCmp number -> compared(number.op(), fieldValues.get(number.field()), number.value());
      case PredicateNode.DecCmp number -> compared(number.op(), fieldValues.get(number.field()), number.value());
      case PredicateNode.StrEq text -> compared("eq", fieldValues.get(text.field()), text.value());
      case PredicateNode.StrNe text -> compared("ne", fieldValues.get(text.field()), text.value());
      case PredicateNode.StrCmp text -> compared(text.op(), fieldValues.get(text.field()), text.value());
      case PredicateNode.StrContains text -> {
        final Object value = fieldValues.get(text.field());
        yield value == null
            ? Says.NO
            : value instanceof String present
                ? Says.of(present.contains(text.value()))
                : Says.LEFT;
      }
      case PredicateNode.AlwaysTrue _ -> Says.YES;
      case PredicateNode.AlwaysFalse _ -> Says.NO;
      default -> throw new IllegalArgumentException(predicate.toString());
    };
  }

  private static Says joined(final List<PredicateNode> parts, final Map<String, Object> fieldValues,
      final boolean strict, final Says decides) {
    Says all = decides == Says.NO
        ? Says.YES
        : Says.NO;
    for (final PredicateNode part : parts) {
      final Says one = says(part, fieldValues, strict);
      if (one == Says.LEFT || one == decides && !strict) {
        return one;
      }
      if (one == decides) {
        all = decides;
      }
    }
    return all;
  }

  /** Nothing compares with what is missing, null is below everything, and types do not mix. */
  private static Says compared(final String operator, final @Nullable Object value, final Object literal) {
    if (value == null) {
      return Says.NO;
    }
    if (value == NULL) {
      return Says.of("ne".equals(operator) || "lt".equals(operator) || "le".equals(operator));
    }
    if (literal instanceof Number number) {
      return value instanceof Number
          ? Says.of(isInOrder(operator, value, number))
          : Says.LEFT;
    }
    return value instanceof String text
        ? Says.of(holds(operator,
            Arrays.compareUnsigned(text.getBytes(StandardCharsets.UTF_8),
                ((String) literal).getBytes(StandardCharsets.UTF_8))))
        : Says.LEFT;
  }

  /** Numbers are compared exactly, unless one of them is a double. */
  private static boolean isInOrder(final String operator, final Object value, final Number literal) {
    if (!(value instanceof Number number)) {
      return false;
    }
    return holds(operator, number instanceof Double || literal instanceof Double
        ? Double.compare(number.doubleValue(), literal.doubleValue())
        : new BigDecimal(number.toString()).compareTo(new BigDecimal(literal.toString())));
  }

  private static boolean holds(final String operator, final int order) {
    return switch (operator) {
      case "lt" -> order < 0;
      case "le" -> order <= 0;
      case "gt" -> order > 0;
      case "ge" -> order >= 0;
      case "eq" -> order == 0;
      default -> order != 0;
    };
  }

  // ==================== PREDICATES ====================

  private static PredicateNode predicate(final Random random, final int depth) {
    if (depth > 0 && random.nextInt(3) == 0) {
      return switch (random.nextInt(3)) {
        case 0 -> new PredicateNode.Not(predicate(random, depth - 1));
        case 1 -> new PredicateNode.And(children(random, depth - 1));
        default -> new PredicateNode.Or(children(random, depth - 1));
      };
    }
    final String field = FIELDS.get(random.nextInt(FIELDS.size()));
    final String operator = OPERATORS[random.nextInt(OPERATORS.length)];
    final String text = TEXTS[random.nextInt(TEXTS.length)];
    return switch (random.nextInt(20)) {
      case 0 -> new PredicateNode.AlwaysTrue();
      case 1 -> new PredicateNode.AlwaysFalse();
      case 2 -> new PredicateNode.BoolRef(field);
      case 3, 4 -> new PredicateNode.StrEq(field, text);
      case 5, 6 -> new PredicateNode.StrNe(field, text);
      case 7, 8 -> new PredicateNode.StrContains(field, text);
      case 9, 10, 11 -> new PredicateNode.StrCmp(field, OPERATORS[random.nextInt(4)], text);
      default -> switch (NUMBERS[random.nextInt(NUMBERS.length)]) {
        case Long literal -> new PredicateNode.NumCmp(field, operator, literal);
        case Double literal -> new PredicateNode.FpCmp(field, operator, literal);
        case Object literal -> new PredicateNode.DecCmp(field, operator, (BigDecimal) literal);
      };
    };
  }

  private static List<PredicateNode> children(final Random random, final int depth) {
    final List<PredicateNode> children = new ArrayList<>();
    for (int i = 1 + random.nextInt(3); i >= 0; i--) {
      children.add(predicate(random, depth));
    }
    return children;
  }

  // ==================== THE STORE ====================

  private void write(final List<String> queries) {
    try (final ForcedForms _ = ForcedForms.rows()) {
      load(queries);
    }
  }

  private void writeSlotted(final List<String> queries) {
    try (final ForcedForms _ = ForcedForms.slotted()) {
      load(queries);
    }
  }

  private void load(final List<String> queries) {
    try (var store = BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build();
        var context =
            SirixQueryContext.createWithJsonStoreAndCommitStrategy(store, SirixQueryContext.CommitStrategy.AUTO);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      queries.forEach(query -> new Query(chain, query).evaluate(context));
    }
    clearCaches();
  }

  private static KeyValueLeafPage page(final JsonNodeReadOnlyTrx cursor, final long key) {
    return (KeyValueLeafPage) cursor.getStorageEngineReader()
                                    .getRecordPage(
                                        new IndexLogKey(IndexType.DOCUMENT, key, 0, cursor.getRevisionNumber()))
                                    .page();
  }

  private static List<KeyValueLeafPage> pages(final JsonNodeReadOnlyTrx cursor) {
    final List<KeyValueLeafPage> pages = new ArrayList<>();
    for (long key = 0; key <= cursor.getMaxNodeKey() >>> Constants.NDP_NODE_COUNT_EXPONENT; key++) {
      pages.add(page(cursor, key));
      assertNotNull(pages.getLast().rows(), "a page without rows");
    }
    return pages;
  }

  @FunctionalInterface
  private interface Body {
    void run(JsonNodeReadOnlyTrx cursor, SirixVectorizedExecutor executor);
  }

  private void read(final Body test) {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(session, cursor.getRevisionNumber(), 1);
      try {
        test.run(cursor, executor);
      } finally {
        executor.close();
      }
    }
  }

  /** Which record each field with a name belongs to, by its node key. */
  private static Map<Long, Integer> recordOfField(final JsonNodeReadOnlyTrx cursor, final int expected) {
    final Map<Long, Integer> records = new HashMap<>();
    cursor.moveToDocumentRoot();
    assertTrue(cursor.moveToFirstChild(), "no array");
    assertTrue(cursor.moveToFirstChild(), "no record");
    int recordIndex = 0;
    do {
      final long object = cursor.getNodeKey();
      if (cursor.moveToFirstChild()) {
        do {
          records.put(cursor.getNodeKey(), recordIndex);
        } while (cursor.moveToRightSibling());
      }
      cursor.moveTo(object);
      recordIndex++;
    } while (cursor.moveToRightSibling());
    assertEquals(expected, recordIndex);
    return records;
  }

  @Test
  void theRowsOfAPredicateAreThoseOfTheModel() {
    final Random random = new Random(20_261_229);
    final StringBuilder json = new StringBuilder();
    final List<Map<String, Object>> records = records(random, json);
    final List<String> queries = new ArrayList<>(List.of("jn:store('db','r','" + json + "')"));
    for (final int recordIndex : new int[] {700, 300, 299, 90}) {
      // The rows that are gone match some predicates, too.
      queries.add("let $d := " + DOCUMENT + " return delete json $d[" + recordIndex + "]");
      records.remove(recordIndex);
    }
    write(queries);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final Map<Long, Integer> recordOfField = recordOfField(cursor, records.size());
      final List<KeyValueLeafPage> pages = pages(cursor);
      final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(session, cursor.getRevisionNumber(), 1);
      long judged = 0;
      long matched = 0;
      for (int i = 0; i < PREDICATES; i++) {
        PredicateNode predicate = predicate(random, 3);
        CompiledPredicate compiled;
        try {
          compiled = executor.compile(predicate);
          if (compiled.fieldNames.length == 0) {
            continue;
          }
        } catch (final QueryException _) {
          predicate = new PredicateNode.And(List.of(new PredicateNode.NumCmp("id", "ge", 5), predicate));
          compiled = executor.compile(predicate);
        }
        final RowPredicate rows = RowPredicate.of(compiled, -1);
        assertNotNull(rows);
        final boolean leaves = random.nextBoolean();
        for (int page = 0; page < pages.size(); page++) {
          // The tree in the order in which its parts are asked.
          final BitSet[] found = require(rows, pages.get(page), (long) page << Constants.NDP_NODE_COUNT_EXPONENT,
              compiled.tree, compiled.fieldNames[0], records, recordOfField, leaves);
          judged += found[0].cardinality();
          matched += found[1].cardinality();
        }
      }
      assertTrue(judged > 500L * PREDICATES, "the lanes had only " + judged + " records");
      assertTrue(matched > judged / 20 && matched < judged / 2, matched + " of " + judged + " match");
    }
  }

  /** @return the records that the lanes have, and those of them that match */
  private static BitSet[] require(final RowPredicate rows, final KeyValueLeafPage page, final long firstKey,
      final PredicateNode predicate, final String first, final List<Map<String, Object>> records,
      final Map<Long, Integer> recordOfField, final boolean leaves) {
    assertTrue(rows.open(page));
    final RowFieldScan scan = rows.scan();
    final BitSet inLanes = new BitSet();
    final int[] slots = new int[Constants.NDP_NODE_COUNT];
    for (int group = 0; group < scan.groups(); group++) {
      if (scan.lanes().liveCount(group) == 0) {
        continue;
      }
      scan.lanes().slots(group, 0, slots);
      for (int row = 0; row < scan.lanes().rows(group); row++) {
        if (slots[row] < 0) {
          continue; // gone
        }
        final int recordIndex = recordOfField.get(firstKey + slots[row]);
        assertTrue(records.get(recordIndex).containsKey(first));
        inLanes.set(recordIndex);
      }
    }
    final int others = scan.slotCount();
    int count = -1;
    if (leaves) {
      rows.leaveMatches();
    } else {
      count = rows.count();
    }
    final BitSet toRead = new BitSet();
    for (int i = others; i < scan.slotCount(); i++) {
      toRead.set(recordOfField.get(firstKey + scan.slots()[i]));
    }
    final BitSet matching = new BitSet();
    for (int i = inLanes.nextSetBit(0); i >= 0; i = inLanes.nextSetBit(i + 1)) {
      final int recordIndex = i;
      final Says strictly = says(predicate, records.get(i), true);
      final Says inOrder = says(predicate, records.get(i), false);
      if (strictly != Says.LEFT) {
        // Nothing in the way: the lanes decide, and nobody has to read the record again.
        assertEquals(leaves && strictly == Says.YES, toRead.get(i), () -> "record " + recordIndex + " of " + predicate);
      } else if (!toRead.get(i)) {
        assertTrue(inOrder == Says.NO || !leaves && inOrder == Says.YES,
            () -> "record " + recordIndex + " was decided for " + predicate);
      }
      if (inOrder == Says.YES && (leaves || !toRead.get(i))) {
        matching.set(i);
      }
    }
    if (!leaves) {
      assertEquals(matching.cardinality(), count, () -> "count of " + predicate);
    }
    return new BitSet[] {inLanes, matching};
  }

  // ==================== SINGLE CASES ====================

  @Test
  void aPageWithoutRowsIsLeftToTheCaller() {
    writeSlotted(List.of("jn:store('db','r','[{\"a\":1}]')"));
    read((cursor, executor) -> {
      final RowPredicate rows = RowPredicate.of(executor.compile(new PredicateNode.NumCmp("a", "eq", 1)), -1);
      assertNotNull(rows);
      assertFalse(rows.open(page(cursor, 0)));
    });
  }

  /** The first commit and the others are fragments of the same page, all of them rows. */
  private void writeFragments(final List<String> queries) {
    try (final ForcedForms _ = ForcedForms.rows();
        var store = BasicJsonDBStore.newBuilder()
                                    .location(directory)
                                    .storageType(StorageType.FILE_CHANNEL)
                                    .versioningType(VersioningType.INCREMENTAL)
                                    .build();
        var context =
            SirixQueryContext.createWithJsonStoreAndCommitStrategy(store, SirixQueryContext.CommitStrategy.AUTO);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      queries.forEach(query -> new Query(chain, query).evaluate(context));
    }
    clearCaches();
  }

  private String answer(final String query) {
    clearCaches();
    final StringWriter answer = new StringWriter();
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store);
        PrintWriter out = new PrintWriter(answer)) {
      new StringSerializer(out).serialize(new Query(chain, query).execute(context));
    }
    return answer.toString();
  }

  /** The older fragment has a record without the new field, and the newer one has the field without the record's others. */
  @Test
  void anObjectWhoseFieldsAreInTwoFragmentsIsFound() {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < 700; i++) {
      json.append(i == 0
          ? "{"
          : ",{").append("\"a\":").append(i).append(",\"m\":1,\"n\":2,\"o\":3}");
    }
    final List<String> queries = new ArrayList<>(List.of("jn:store('db','r','" + json + "]')"));
    for (final int recordIndex : new int[] {3, 90, 400}) {
      queries.add("let $d := " + DOCUMENT + " return insert json {\"z\":5} into $d[" + recordIndex + ']');
    }
    writeFragments(queries);
    assertEquals("3", answer("count(for $u in " + DOCUMENT + "[] where $u.a ge 0 and $u.z eq 5 return $u)"));
    assertEquals("2", answer("count(for $u in " + DOCUMENT + "[] where $u.z eq 5 and $u.a lt 400 return $u)"));
  }

  /** The objects of a list have rows of their own, and a later change of one is in another fragment than the others. */
  @Test
  void theObjectsOfAListAreCountedInAPageOfFragments() {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < 400; i++) {
      json.append(i == 0
          ? "{"
          : ",{").append("\"a\":").append(i).append(",\"list\":[{\"x\":1},{\"x\":2}]}");
    }
    writeFragments(List.of("jn:store('db','r','" + json + "]')",
        "let $d := " + DOCUMENT + " return replace json value of $d[3].a with 9000",
        "let $d := " + DOCUMENT + " return replace json value of $d[7].list[0].x with 2"));
    assertEquals("401", answer("count(for $u in " + DOCUMENT + "[].list[] where $u.x eq 2 return $u)"));
  }

  /** Who asks one fragment for its records gets no number for a field that has to be read one by one, and none below what it has. */
  @Test
  void aFragmentWithAFieldTwiceInARowHasNoNumberOfItsOwn() {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < 150; i++) {
      json.append(i == 0
          ? "{"
          : ",{").append("\"a\":").append(i).append(",\"b\":{\"x\":1},\"c\":{\"x\":2}}");
    }
    write(List.of("jn:store('db','r','" + json + "]')"));
    read((cursor, executor) -> {
      final KeyValueLeafPage page = page(cursor, 0);
      final RowPredicate twice = RowPredicate.of(executor.compile(new PredicateNode.NumCmp("x", "ge", 0)), -1);
      assertNotNull(twice);
      assertEquals(-1, twice.countFragment(page, new long[16]));
      final RowPredicate once = RowPredicate.of(executor.compile(new PredicateNode.NumCmp("a", "ge", 0)), -1);
      assertNotNull(once);
      final long[] taken = new long[16];
      final int all = once.countFragment(page, taken);
      assertTrue(all > 100, all + " records");
      assertEquals(0, once.countFragment(page, taken), "each record was in a newer fragment");
    });
  }

  /** A page of one shape after one of two: the second shape of the page in front is not counted again. */
  @Test
  void theRecordsOfAPageAreNotThoseOfTheOneInFront() {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < 1_500; i++) {
      json.append(i == 0
          ? "{"
          : ",{").append("\"a\":").append(i).append(i < 200 && i % 2 == 0
              ? ",\"b\":1}"
              : "}");
    }
    write(List.of("jn:store('db','r','" + json + "]')"));
    read((cursor, executor) -> {
      final RowPredicate rows = RowPredicate.of(executor.compile(new PredicateNode.NumCmp("a", "ge", 0)), -1);
      assertNotNull(rows);
      final int[] shapes = new int[2];
      for (int key = 0; key < 2; key++) {
        assertTrue(rows.open(page(cursor, key)));
        shapes[key] = rows.scan().groups();
        assertEquals(rows.count(), rows.records(), "page " + key);
      }
      assertTrue(shapes[1] < shapes[0], shapes[0] + " shapes and then " + shapes[1]);
    });
  }

  /** UTF-8 writes a question mark for half of a surrogate pair, so its bytes are those of another text. */
  @Test
  void halfOfASurrogatePairIsNotComparedAsBytes() {
    write(List.of(RECORDS_WITH_QUESTION_MARKS));
    read((cursor, executor) -> {
      for (final String half : new String[] {"\uD800", "\uDC00", "a\uD800b", "\uD83D\uD83D\uDE00"}) {
        for (final PredicateNode leaf : new PredicateNode[] {new PredicateNode.StrEq("t", half),
            new PredicateNode.StrNe("t", half), new PredicateNode.StrContains("t", half),
            new PredicateNode.StrCmp("t", "lt", half)}) {
          assertNull(RowPredicate.of(executor.compile(leaf), -1), leaf::toString);
          assertNull(RowPredicate.of(executor.compile(new PredicateNode.And(List.of(new PredicateNode.StrEq("t", "z"),
              new PredicateNode.Not(leaf)))), -1), leaf::toString);
        }
      }
      assertNotNull(RowPredicate.of(executor.compile(new PredicateNode.StrEq("t", "\uD83D\uDE00")), -1));
    });
    assertAnswersWithHalvesOfPairs();
  }

  @Test
  void halfOfASurrogatePairIsNoTextOfASlottedPageEither() {
    writeSlotted(List.of(RECORDS_WITH_QUESTION_MARKS));
    assertAnswersWithHalvesOfPairs();
  }

  private void assertAnswersWithHalvesOfPairs() {
    // Texts are compared by code points: half of a pair is above "z" and below U+FFFD.
    final Object[][] answers = {{"eq \"\uD800\"", 0}, {"eq \"a\uD800b\"", 0}, {"ne \"\uDC00\"", 4},
        {"lt \"\uD800\"", 3}, {"ge \"\uD800\"", 1}};
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      for (final Object[] answer : answers) {
        final StringWriter written = new StringWriter();
        new Query(chain, "count(for $r in " + DOCUMENT + "[] where $r.t " + answer[0] + " return $r)").serialize(
            context, new PrintWriter(written));
        assertEquals(answer[1].toString(), written.toString(), answer[0]::toString);
      }
    }
  }

  /**
   * A field that many objects got later fills a page: 1,024 rows, all of one shape. No count of rows
   * is larger, and each bitmap is full.
   */
  @Test
  void aPageCanHaveARowInEverySlot() {
    final StringBuilder json = new StringBuilder("[{\"id\":0}");
    for (int i = 1; i < 2_500; i++) {
      json.append(",{\"id\":").append(i).append('}');
    }
    write(List.of("jn:store('db','r','" + json + "]')",
        "for $o in " + DOCUMENT + "[] return insert json {\"z\":$o.id + 0} into $o"));
    read((cursor, executor) -> {
      final List<PredicateNode> predicates = List.of(new PredicateNode.NumCmp("z", "ge", 0),
          new PredicateNode.And(
              List.of(new PredicateNode.NumCmp("z", "ge", 1_100), new PredicateNode.NumCmp("z", "ne", 1_500))),
          new PredicateNode.Or(
              List.of(new PredicateNode.NumCmp("z", "lt", 1_100), new PredicateNode.FpCmp("z", "gt", 1_499.5))),
          new PredicateNode.And(List.of(new PredicateNode.NumCmp("z", "ge", 0),
              new PredicateNode.Not(new PredicateNode.DecCmp("z", "lt", new BigDecimal("1200.5"))))));
      int full = 0;
      for (int key = 0; key <= cursor.getMaxNodeKey() >>> Constants.NDP_NODE_COUNT_EXPONENT; key++) {
        final KeyValueLeafPage page = page(cursor, key);
        for (final PredicateNode predicate : predicates) {
          final RowPredicate rows = RowPredicate.of(executor.compile(predicate), -1);
          assertNotNull(rows);
          assertTrue(rows.open(page));
          final int beside = rows.scan().slotCount();
          final int[] besideLanes = Arrays.copyOf(rows.scan().slots(), beside);
          final List<Integer> expected = new ArrayList<>();
          for (int slot = 0; slot < Constants.NDP_NODE_COUNT; slot++) {
            final int own = slot;
            if (Arrays.stream(besideLanes).noneMatch(other -> other == own)
                && cursor.moveTo(((long) key << Constants.NDP_NODE_COUNT_EXPONENT) + slot) && cursor.getName() != null
                && cursor.getName().getLocalName().equals("z")
                && says(predicate, Map.of("z", cursor.getNumberValue().longValue()), true) == Says.YES) {
              expected.add(slot);
            }
          }
          for (int group = 0; group < rows.scan().groups(); group++) {
            full += rows.scan().lanes().liveCount(group) == Constants.NDP_NODE_COUNT
                ? 1
                : 0;
          }
          assertEquals(expected.size(), rows.count());
          rows.leaveMatches();
          final int[] slots = Arrays.copyOfRange(rows.scan().slots(), beside, rows.scan().slotCount());
          Arrays.sort(slots);
          assertEquals(expected, Arrays.stream(slots).boxed().toList());
        }
      }
      assertTrue(full > 0, "no page has a row in every slot");
    });
  }

  /**
   * Pages that are the same but for one letter of their texts: what is known of the dictionary of one
   * says nothing about the next, though both stand in the same place. And inside a page each of its
   * two texts is tested once, though the rows have two shapes.
   */
  @Test
  void aDictionaryIsKnownOnItsPageOnly() {
    // Four records for each object, so that every page is cut at the same places.
    final int records = 4;
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0, key = 2; i < 2_000; i++) {
      json.append(i == 0
          ? "{"
          : ",{").append("\"t\":\"").append((char) ('a' + (key >>> Constants.NDP_NODE_COUNT_EXPONENT))).append(i % 2);
      json.append(i % 4 < 2
          ? "\",\"n\":1,\"m\":1}"
          : "\",\"n\":\"1\",\"m\":1}");
      key += records;
    }
    write(List.of("jn:store('db','r','" + json + "]')"));
    read((cursor, executor) -> {
      int found = 0;
      for (final char letter : new char[] {'b', 'c', 'd'}) {
        final RowPredicate rows = RowPredicate.of(executor.compile(new PredicateNode.StrEq("t", letter + "1")), -1);
        assertNotNull(rows);
        for (int key = 1; key < 4; key++) {
          assertTrue(rows.open(page(cursor, key)));
          final int[] beside = Arrays.copyOf(rows.scan().slots(), rows.scan().slotCount());
          int expected = 0;
          for (int slot = 0; slot < Constants.NDP_NODE_COUNT; slot++) {
            final int own = slot;
            expected += Arrays.stream(beside).noneMatch(other -> other == own)
                && cursor.moveTo(((long) key << Constants.NDP_NODE_COUNT_EXPONENT) + slot)
                && (letter + "1").equals(cursor.getValue())
                    ? 1
                    : 0;
          }
          final long tested = rows.testedTexts();
          assertEquals(expected, rows.count(), "texts " + letter + "1 of page " + key);
          assertTrue(rows.scan().groups() > 1, "the page has one shape");
          final int different = differentTexts(rows, 0);
          assertTrue(different <= 4, "the page has " + different + " texts");
          assertEquals(different, rows.testedTexts() - tested);
          found += expected;
        }
      }
      assertTrue(found > 300);
    });
  }

  private static int differentTexts(final RowPredicate rows, final int group) {
    final RowLanes lanes = rows.scan().lanes();
    assertEquals(ValueClass.TEXT, lanes.lane(group, 0));
    return lanes.different();
  }

  /**
   * Nothing is asked of a text when no row is left that it could decide, also in a small group behind
   * a large one.
   */
  @Test
  void theSecondHalfOfAnAndIsNotTestedWithoutARow() {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < 240; i++) {
      json.append(i == 0
          ? "{"
          : ",{")
          .append("\"id\":")
          .append(i)
          .append(",\"t\":\"")
          .append(i % 2)
          .append('"')
          .append(i < 200
              ? ",\"more\":1}"
              : "}");
    }
    write(List.of("jn:store('db','r','" + json + "]')"));
    read((cursor, executor) -> {
      final RowPredicate rows = RowPredicate.of(executor.compile(
          new PredicateNode.And(List.of(new PredicateNode.NumCmp("id", "lt", 200), new PredicateNode.StrEq("t", "1")))),
          -1);
      assertNotNull(rows);
      assertTrue(rows.open(page(cursor, 0)));
      assertEquals(100, rows.count());
      assertEquals(2, rows.scan().groups());
      final RowPredicate none = RowPredicate.of(executor.compile(
          new PredicateNode.And(List.of(new PredicateNode.NumCmp("id", "ge", 240), new PredicateNode.StrEq("t", "1")))),
          -1);
      assertNotNull(none);
      assertTrue(none.open(page(cursor, 0)));
      assertEquals(0, none.count());
      assertEquals(0, none.testedTexts());
    });
  }

  /** No store has minus infinity, for JSON has no text for it. A query can ask for it all the same. */
  @Test
  void everyNumberIsAboveMinusInfinity() {
    write(List.of("jn:store('db','r','[{\"d\":2.5e0},{\"d\":-1.0e300}]')"));
    clearCaches();
    read((cursor, executor) -> {
      final int[] expected = {0, 0, 2, 2, 0, 2}; // lt, le, gt, ge, eq, ne
      for (int i = 0; i < OPERATORS.length; i++) {
        final RowPredicate rows =
            RowPredicate.of(executor.compile(new PredicateNode.FpCmp("d", OPERATORS[i], Double.NEGATIVE_INFINITY)), -1);
        assertNotNull(rows);
        assertTrue(rows.open(page(cursor, 0)));
        assertEquals(0, rows.scan().slotCount());
        assertEquals(expected[i], rows.count(), OPERATORS[i]);
      }
    });
  }
}
