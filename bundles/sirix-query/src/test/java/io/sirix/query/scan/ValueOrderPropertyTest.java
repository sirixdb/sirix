/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.compiler.translator.SequentialPipelineStrategy;
import io.brackit.query.compiler.translator.Translator;
import io.sirix.access.Databases;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.node.NodeKind;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.compiler.translator.SirixPipelineStrategy;
import io.sirix.query.compiler.translator.SirixTranslator;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.ShrinkingMode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-210 on random records: whatever answers a query, it compares, orders, groups and prints
 * numbers, booleans and durations as the interpreter does. The records are full of the values on
 * which two rules can differ: zeros of both signs, numbers of several types, decimals between -1
 * and 1, booleans, and texts that a query reads as NaN, as infinity or as a duration.
 */
@Verifies("QRY-210")
final class ValueOrderPropertyTest {

  private static final int QUERIES = 24;

  private static final List<String> FIELDS = List.of("a", "b", "c");

  /** Numbers whose sums are exact in whatever order they are added. */
  private static final List<String> EXACT_DOUBLES =
      List.of("0e0", "MINUS", "MINUS", "1e0", "-1e0", "0.5e0", "-0.5e0", "-0.25e0", "2e0", "1.5e1");
  private static final List<String> EXACT_MIXED = List.of("0", "0.0", "0e0", "MINUS", "-0.5", "0.5", "0.25e0", "1",
      "1.0", "1e0", "-1", "-0.25", "2", "MINUS_FLOAT", "HALF_FLOAT");
  private static final List<String> DECIMALS = List.of("0.0", "0.5", "-0.5", "0.25", "-0.25", "0.00", "1.0", "0.75");
  private static final List<String> INTEGERS = List.of("0", "1", "-1", "2", "0", "3");
  private static final List<String> WIDE_DOUBLES = List.of("0e0", "MINUS", "1e-7", "-1e-7", "1.5e300", "-1.5e300",
      "1e-300", "1e21", "1e7", "1.2345678e7", "0.1e0", "1e-3", "1e22", "1.7976931348623157e308", "2.2e-308");
  private static final List<String> WIDE_MIXED = List.of("0", "MINUS", "1e-7", "0.0000001", "100000000000000000000",
      "1e20", "9223372036854775807", "-9223372036854775808", "9007199254740993", "9007199254740992e0", "0.1", "0.1e0",
      "TENTH_FLOAT", "0.3", "-0.1");
  private static final List<String> FLAGS = List.of("true", "false");
  private static final List<String> NUMBER_TEXTS = List.of("\"NaN\"", "\"INF\"", "\"-INF\"", "\"-0\"", "\"0\"",
      "\"0.0\"", "\"1\"", "\"-1\"", "\"0.5\"", "\"1e0\"", "\"NaN\"");
  private static final List<String> TIME_DURATIONS = List.of("\"PT0S\"", "\"-PT0S\"", "\"PT1H\"", "\"-PT1H\"",
      "\"-PT2H\"", "\"PT60M\"", "\"P1D\"", "\"-P1D\"", "\"PT0.5S\"", "\"-PT0.5S\"");
  private static final List<String> MONTH_DURATIONS =
      List.of("\"P0M\"", "\"P1M\"", "\"-P1M\"", "\"-P2M\"", "\"P12M\"", "\"P1Y\"", "\"-P1Y\"");
  private static final List<String> TEXTS = List.of("\"x\"", "\"y\"", "\"\"", "\"xy\"", "\"0\"");
  private static final List<String> ODD = List.of("null", "\"x\"", "true", "1", "0e0", "[]", "{}", "[0]");

  /** The values that JSON text cannot say, and the number that stands for each in the text. */
  private static final Map<String, String> MARKERS =
      Map.of("MINUS", "-7.125e0", "MINUS_FLOAT", "-7.25e0", "HALF_FLOAT", "-7.375e0", "TENTH_FLOAT", "-7.5e0");
  private static final Map<String, String> WRITTEN = Map.of("MINUS", "-0e0", "MINUS_FLOAT", "xs:float('-0')",
      "HALF_FLOAT", "xs:float('0.5')", "TENTH_FLOAT", "xs:float('0.1')");
  private static final Map<Number, Number> MARKED = Map.of(-7.125d, -0.0d, -7.25d, -0.0f, -7.375d, 0.5f, -7.5d, 0.1f);

  /** What a store has beside the records. */
  enum Aids {
    NONE, STATISTICS, PROJECTION, CAS, PATH
  }

  /** The type of a column: its values, how a query reads one, and what it is compared with. */
  enum Kind {
    EXACT_DOUBLE(EXACT_DOUBLES, "double", "", true), EXACT_NUMBER(EXACT_MIXED, "double", "", true), DECIMAL(DECIMALS,
        "decimal", "", true), INTEGER(INTEGERS, "long", "", true), WIDE_DOUBLE(WIDE_DOUBLES, "double", "",
            false), WIDE_NUMBER(WIDE_MIXED, "double", "", false), BOOLEAN(FLAGS, "boolean", "", false), DOUBLE_TEXT(
                NUMBER_TEXTS, "string", "xs:double",
                false), TIME(TIME_DURATIONS, "string", "xs:dayTimeDuration", false), MONTHS(MONTH_DURATIONS, "string",
                    "xs:yearMonthDuration", false), TEXT(TEXTS, "string", "", false);

    private final List<String> values;
    private final String projected;
    private final String cast;
    private final boolean isExact;

    Kind(final List<String> values, final String projected, final String cast, final boolean isExact) {
      this.values = values;
      this.projected = projected;
      this.cast = cast;
      this.isExact = isExact;
    }

    String read(final String variable, final String field) {
      final String value = variable + "." + field;
      return cast.isEmpty()
          ? value
          : cast + "(" + value + ")";
    }

    String literal(final Random random) {
      return switch (this) {
        case BOOLEAN -> pick(random, "true", "false", "true()", "false()", "0", "1 eq 1");
        case TIME -> cast + "(" + pick(random, TIME_DURATIONS).replace('"', '\'') + ")";
        case MONTHS -> cast + "(" + pick(random, MONTH_DURATIONS).replace('"', '\'') + ")";
        case TEXT -> pick(random, TEXTS).replace('"', '\'');
        default -> pick(random, "0", "0.0", "0e0", "-0e0", "0", "-0e0", "0.5", "-0.5", "1", "-1", "0.1", "1e0", "1e-7",
            "1e20", "9007199254740993", "xs:double('NaN')", "xs:double('INF')", "xs:double('-INF')", "xs:float('NaN')",
            "xs:float('0.1')", "(0e0 div 0)", "9223372036854775807");
      };
    }
  }

  private record Column(Kind kind, List<String> values, int missing, int nulls, int odd) {
    static Column random(final Random random, final boolean isClean) {
      if (isClean) {
        final Kind kind =
            pick(random, Kind.EXACT_DOUBLE, Kind.EXACT_DOUBLE, Kind.WIDE_DOUBLE, Kind.INTEGER, Kind.BOOLEAN, Kind.TEXT);
        return new Column(kind, some(kind.values, random), 0, 0, 0);
      }
      final Kind kind = Kind.values()[random.nextInt(Kind.values().length)];
      return new Column(kind, some(kind.values, random), pick(random, 0, 0, 10, 50), pick(random, 0, 0, 0, 10),
          kind.cast.isEmpty()
              ? pick(random, 0, 0, 0, 0, 1, 15)
              : 0);
    }

    String value(final Random random) {
      final int at = random.nextInt(100);
      if (at < missing) {
        return "";
      }
      if (at < missing + nulls) {
        return "null";
      }
      return pick(random, at < missing + nulls + odd
          ? ODD
          : values);
    }

    /** Few values make ties at both ends of a column likely. */
    private static List<String> some(final List<String> values, final Random random) {
      if (random.nextInt(3) == 0) {
        return values;
      }
      final List<String> shuffled = new ArrayList<>(values);
      Collections.shuffle(shuffled, random);
      return List.copyOf(shuffled.subList(0, Math.min(values.size(), 1 + random.nextInt(4))));
    }
  }

  @SafeVarargs
  private static <T> T pick(final Random random, final T... values) {
    return values[random.nextInt(values.length)];
  }

  private static <T> T pick(final Random random, final List<T> values) {
    return values.get(random.nextInt(values.size()));
  }

  /** A query, and whether the order of its items is given by the query. */
  private record Asked(String text, boolean isOrdered) {
    /**
     * Conditions joined by {@code and} or {@code or} may be evaluated in any order, and a wired query
     * begins with the cheap ones (QRY-208), so that one chain meets an error and the other does not.
     */
    boolean hasSeveralConditions() {
      return text.contains(" and ") || text.contains(" or ");
    }
  }

  /** Writes queries over three columns; SRC stands for the records, DOC for their array. */
  private static final class QueryWriter {
    private final List<Column> columns;
    private final Random random;
    private final boolean isSmall;

    QueryWriter(final List<Column> columns, final Random random, final boolean isSmall) {
      this.columns = columns;
      this.random = random;
      this.isSmall = isSmall;
    }

    private String read(final String variable, final int column) {
      return columns.get(column).kind().read(variable, FIELDS.get(column));
    }

    private String operator() {
      return pick(random, "eq", "ne", "lt", "le", "gt", "ge", "=", "!=", "<", "<=", ">", ">=");
    }

    private String test(final String variable) {
      final int column = random.nextInt(FIELDS.size());
      final String value = read(variable, column);
      final Kind kind = columns.get(column).kind();
      return switch (random.nextInt(12)) {
        case 0 -> kind.cast.isEmpty()
            ? value
            : value + " " + operator() + " " + kind.literal(random);
        case 1 -> "not(" + value + " " + operator() + " " + kind.literal(random) + ")";
        case 2 -> value + " " + operator() + " " + value;
        case 3 -> value + " " + operator() + " " + read(variable, random.nextInt(FIELDS.size()));
        case 4 -> kind.literal(random) + " " + operator() + " " + value;
        case 5 -> value + " = (" + kind.literal(random) + "," + kind.literal(random) + ")";
        case 6 -> "(" + value + " " + operator() + " " + kind.literal(random) + " " + pick(random, "and", "or") + " "
            + test(variable) + ")";
        default -> value + " " + operator() + " " + kind.literal(random);
      };
    }

    private String where() {
      return random.nextInt(3) == 0
          ? ""
          : " where " + test("$r");
    }

    private String direction() {
      return pick(random, "", "", " descending", " ascending empty greatest", " descending empty greatest",
          " empty least");
    }

    /** A second order key; without one, records with equal keys stay in document order. */
    private String tie() {
      return pick(random, "", "", ", $r.id", ", " + read("$r", random.nextInt(FIELDS.size())) + direction());
    }

    /** A column whose numbers add up exactly, or -1. */
    private int exactColumn() {
      final int first = random.nextInt(FIELDS.size());
      for (int i = 0; i < FIELDS.size(); i++) {
        final int column = (first + i) % FIELDS.size();
        if (columns.get(column).kind().isExact) {
          return column;
        }
      }
      return -1;
    }

    private String aggregate(final String rows, final String variable) {
      final int exact = exactColumn();
      if (exact >= 0 && random.nextInt(3) == 0) {
        return pick(random, "sum", "avg") + "(" + rows.replace("VALUE", read(variable, exact)) + ")";
      }
      return pick(random, "min", "max", "min", "max", "count") + "("
          + rows.replace("VALUE", read(variable, random.nextInt(FIELDS.size()))) + ")";
    }

    /** Groups with aggregates, in an order that the query fixes completely. */
    private Asked groups() {
      final int key = random.nextInt(FIELDS.size());
      final boolean hasTwoKeys = random.nextInt(3) == 0;
      final int other = random.nextInt(FIELDS.size());
      final int measured = random.nextInt(FIELDS.size());
      final int exact = exactColumn();
      final String keys = hasTwoKeys
          ? "$k, $l"
          : "$k";
      final String measure = exact >= 0 && random.nextBoolean()
          ? pick(random, "sum", "avg") + "($r." + FIELDS.get(exact) + ")"
          : pick(random, "min", "max", "count") + "($r." + FIELDS.get(measured) + ")";
      final String distinct = random.nextInt(3) == 0
          ? ", $u := count(distinct-values($r." + FIELDS.get(measured) + "))"
          : ", $u := count($r)";
      final String text = "for $r in SRC" + where() + " let $k := $r." + FIELDS.get(key) + (hasTwoKeys
          ? ", $l := $r." + FIELDS.get(other)
          : "") + " group by " + keys + " let $c := count($r), $m := " + measure + distinct + " order by "
          + pick(random, "", "$c" + direction() + ", ", "$m" + direction() + ", ", "$u descending, ")
          + keys.replace(",", pick(random, "", " descending") + ",") + pick(random, "", " descending")
          + " return {\"k\": $k, \"c\": $c, \"m\": $m, \"u\": $u}";
      return new Asked(random.nextBoolean()
          ? "subsequence(" + text + ", 1, 3)"
          : text, true);
    }

    /** One aggregate over two columns, or several over one. */
    private Asked computed() {
      final int exact = exactColumn();
      final String one = "$r." + FIELDS.get(exact < 0
          ? 0
          : exact);
      final String other = pick(random, "0.5e0", "2", "-0e0", one, "$r." + FIELDS.get(random.nextInt(FIELDS.size())));
      if (random.nextBoolean()) {
        return new Asked(pick(random, "sum", "avg", "min", "max") + "(for $r in SRC" + where() + " return " + one + " "
            + pick(random, "*", "+", "-") + " " + other + ")", true);
      }
      return new Asked("for $r in SRC" + where() + " let $k := 1 group by $k return {\"c\": count($r), \"n\": min($r."
          + FIELDS.get(random.nextInt(FIELDS.size())) + "), \"x\": max(" + one + ")}", true);
    }

    Asked query() {
      final int shape = random.nextInt(4);
      if (shape == 0) {
        return random.nextInt(3) == 0
            ? computed()
            : groups();
      }
      final int column = random.nextInt(FIELDS.size());
      final String value = read("$r", column);
      final String where = where();
      return switch (random.nextInt(isSmall
          ? 15
          : 12)) {
        case 0 -> new Asked("count(for $r in SRC where " + test("$r") + " return $r)", true);
        case 1 -> new Asked("for $r in SRC where " + test("$r") + " return $r.id", true);
        case 2 -> new Asked("for $r in SRC" + where + " return " + value, true);
        case 3 -> new Asked(aggregate("for $r in SRC" + where + " return VALUE", "$r"), true);
        case 4 -> new Asked("for $r in SRC" + where + " let $k := " + value + " group by $k return {\"k\": "
            + (columns.get(column).kind() == Kind.DOUBLE_TEXT
                ? "string($k)"
                : "$k")
            + ", \"n\": count($r)}", false);
        case 5 -> new Asked("for $r in SRC" + where + " let $k := " + value + " group by $k return [count($r), "
            + aggregate("VALUE", "$r") + "]", false);
        case 6 -> new Asked("for $r in SRC" + where + " order by " + value + direction() + tie() + " return "
            + pick(random, "$r.id", "$r"), true);
        case 7 -> new Asked("subsequence(for $r in SRC" + where + " order by " + value + direction() + tie()
            + " return " + pick(random, "$r.id", "$r", value) + ", 1, 5)", true);
        case 8 -> new Asked(pick(random, "distinct-values(", "count(distinct-values(") + "for $r in SRC" + where
            + " return " + value + ")", false);
        case 9 -> new Asked("count(SRC[?" + test("$$") + "])", true);
        case 10 -> new Asked("for $r in SRC[?" + test("$$") + "] return $r.id", true);
        case 11 -> new Asked("for $r in SRC" + where + " let $k := " + value + ", $l := "
            + read("$r", random.nextInt(FIELDS.size())) + " group by $k, $l return count($r)", false);
        case 12 -> new Asked("for $r in SRC, $s in SRC where " + value + " " + pick(random, "=", "eq") + " "
            + read("$s", pick(random, column, random.nextInt(FIELDS.size()))) + " return [$r.id, $s.id]", false);
        case 13 -> new Asked("let $set := (for $s in SRC where " + test("$s") + " return " + read("$s", column)
            + ") for $r in SRC where " + value + " = $set return $r.id", true);
        default -> new Asked("for $r in SRC let $m := (for $s in SRC where " + value + " = " + read("$s", column)
            + " return $s.id) return count($m)", true);
      };
    }
  }

  /** Sirix's expressions behind the optimizer of the library, which knows no index and no scan. */
  private static final class InterpretingChain extends CompileChain {
    @Override
    protected Translator getTranslator(final Map<QNm, Str> options) {
      return new SirixTranslator(options, new SirixPipelineStrategy());
    }
  }

  @Property(tries = 120, shrinking = ShrinkingMode.OFF)
  @Label("every route compares, orders, groups and prints values as the interpreter does")
  void everyRouteKnowsOneOrderOfValues(@ForAll final long seed) throws Exception {
    final List<String> differences = differences(seed);
    assertEquals(List.of(), differences);
  }

  /** The queries of one random store whose two answers are not the same, with both answers. */
  static List<String> differences(final long seed) throws Exception {
    final Random random = new Random(seed);
    final List<Column> columns = new ArrayList<>();
    final Aids aids = random.nextInt(3) == 0
        ? Aids.PROJECTION
        : pick(random, Aids.values());
    // A projection serves the queries over a column of one type only.
    final boolean isClean = aids == Aids.PROJECTION && random.nextInt(4) != 0;
    FIELDS.forEach(field -> columns.add(Column.random(random, isClean)));
    final boolean isSmall = random.nextInt(4) != 0;
    final int size = isSmall
        ? 1 + random.nextInt(14)
        : 1100 + random.nextInt(1200);
    final Path directory = Files.createTempDirectory("sirix-value-order-");
    final QryFixture fixture =
        new QryFixture(directory, "d", pick(random, VersioningType.values()), null, true, aids == Aids.STATISTICS);
    final List<String> differences = new ArrayList<>();
    try {
      store(fixture, directory, size, columns, random);
      if (aids != Aids.NONE && aids != Aids.STATISTICS) {
        QryRows.update(fixture,
            "let $doc := jn:doc('d','r') let $made := " + index(aids, columns) + " return sdb:commit($doc)");
      }
      for (int i = random.nextInt(4); i > 0; i--) {
        QryRows.update(fixture, change(size, columns, random));
      }
      final QueryWriter writer = new QueryWriter(columns, random, isSmall);
      try (BasicJsonDBStore store = fixture.newStore();
          SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
          SirixCompileChain wired = SirixCompileChain.createWithJsonStore(store)) {
        final CompileChain plain = new InterpretingChain();
        for (int i = 0; i < QUERIES; i++) {
          final Asked asked = writer.query();
          final String text = asked.text().replace("SRC", "jn:doc('d','r')[]");
          final List<String> expected = rows(plain, context, text, asked.isOrdered());
          final List<String> actual = rows(wired, context, text, asked.isOrdered());
          if (!expected.equals(actual) && !(asked.hasSeveralConditions() && hasError(expected, actual))) {
            differences.add(seed + " " + aids + " " + size + " " + columns + "\n  " + text + "\n  interpreter: "
                + expected + "\n  route:       " + actual);
          }
        }
      }
    } finally {
      fixture.drop();
    }
    return differences;
  }

  private static List<String> rows(final CompileChain chain, final SirixQueryContext context, final String query,
      final boolean isOrdered) {
    SequentialPipelineStrategy.setVectorizedExecutor(null);
    try {
      final List<String> rows = QryRows.unsortedTexts(new Query(chain, query).evaluate(context));
      return isOrdered
          ? rows
          : rows.stream().sorted().toList();
    } catch (final QueryException e) {
      return List.of(QryRows.ERROR + e.getCode());
    }
  }

  private static boolean hasError(final List<String> expected, final List<String> actual) {
    return !expected.isEmpty() && expected.getFirst().startsWith(QryRows.ERROR)
        || !actual.isEmpty() && actual.getFirst().startsWith(QryRows.ERROR);
  }

  private static void store(final QryFixture fixture, final Path directory, final int size, final List<Column> columns,
      final Random random) throws Exception {
    final StringBuilder records = new StringBuilder("[");
    for (int id = 0; id < size; id++) {
      records.append(id == 0
          ? "{\"id\":"
          : ",{\"id\":").append(id);
      for (int f = 0; f < FIELDS.size(); f++) {
        final String value = columns.get(f).value(random);
        if (!value.isEmpty()) {
          records.append(",\"").append(FIELDS.get(f)).append("\":").append(MARKERS.getOrDefault(value, value));
        }
      }
      records.append('}');
    }
    fixture.store("r", records.append(']').toString());
    try (var database = Databases.openJsonDatabase(directory.resolve("d"));
        var session = database.beginResourceSession("r");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      for (final var nodes = new DescendantAxis(writer); nodes.hasNext();) {
        nodes.nextLong();
        final NodeKind kind = writer.getKind();
        final Number marked = kind == NodeKind.NUMBER_VALUE || kind == NodeKind.OBJECT_NAMED_NUMBER
            ? MARKED.get(writer.getNumberValue())
            : null;
        if (marked != null) {
          writer.setNumberValue(marked);
        }
      }
      writer.commit();
    }
  }

  /** An update that an index has to follow; it writes the values themselves, not their markers. */
  private static String change(final int size, final List<Column> columns, final Random random) {
    final int field = random.nextInt(FIELDS.size());
    String value = columns.get(field).value(random);
    if (value.isEmpty()) {
      value = "0";
    }
    final String written = WRITTEN.getOrDefault(value, value);
    return "let $d := jn:doc('d','r') return " + switch (random.nextInt(4)) {
      case 0 ->
        "append json {\"id\":" + (size + random.nextInt(9)) + ",\"" + FIELDS.get(field) + "\":" + written + "} into $d";
      case 1 -> "insert json {\"id\":" + (size + random.nextInt(9)) + ",\"" + FIELDS.get(field) + "\":" + written
          + "} into $d at position 0";
      case 2 -> "for $r in $d[] where $r.id eq " + random.nextInt(size) + " and exists($r." + FIELDS.get(field)
          + ") return replace json value of $r." + FIELDS.get(field) + " with " + written;
      default -> "for $r in $d[] where $r.id eq " + random.nextInt(size) + " return delete json $r";
    };
  }

  private static String index(final Aids aids, final List<Column> columns) {
    final List<String> paths = new ArrayList<>();
    final List<String> types = new ArrayList<>();
    final List<String> indexes = new ArrayList<>();
    for (int f = 0; f < FIELDS.size(); f++) {
      final String path = "'/[]/" + FIELDS.get(f) + "'";
      final String type = columns.get(f).kind().projected;
      paths.add(path);
      types.add("'" + type + "'");
      indexes.add("jn:create-cas-index($doc,'xs:" + (type.equals("long")
          ? "integer"
          : type) + "'," + path + ")");
    }
    return switch (aids) {
      case PROJECTION ->
        "jn:create-projection-index($doc, '/[]', (" + String.join(",", paths) + "), (" + String.join(",", types) + "))";
      case CAS -> "(" + String.join(",", indexes) + ")";
      default -> "jn:create-path-index($doc, (" + String.join(",", paths) + "))";
    };
  }
}
