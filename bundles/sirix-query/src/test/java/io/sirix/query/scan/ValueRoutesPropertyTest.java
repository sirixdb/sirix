package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.compiler.translator.SequentialPipelineStrategy;
import io.sirix.access.Databases;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.ShrinkingMode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * One document of values at the edges of their types, stored without an index, with indexes of
 * values and with a projection. Each of a hundred random queries has the answer that the plain
 * interpreter gives for the first.
 */
final class ValueRoutesPropertyTest {

  private static final String DB = "values";
  private static final int QUERIES_PER_DOCUMENT = Integer.getInteger("sirix.values.queries", 100);

  private static final List<String> NUMBERS = List.of("0", "-0.0", "0.0", "-0e0", "0.5", "-0.5", "0.25", "1", "1.0",
      "1e0", "-1", "2", "10", "1e21", "-1e21", "1.5", "1e-7", "9007199254740993", "9007199254740992", "0.1", "100000",
      "0.500000000000000001", "0.1000000000000000055511151231257827021181583404541015625");
  private static final List<String> INTEGERS =
      List.of("0", "1", "2", "-1", "7", "9007199254740993", "9007199254740992");
  private static final List<String> TEXTS = List.of("", "a", "A", "b", "ab", "1", "1.0", "-0", "true", "é", " ");
  private static final List<String> DATES =
      List.of("2024-01-01", "2024-01-01Z", "2024-01-01+14:00", "2023-12-31-10:00", "2023-12-31", "2024-02-29");
  private static final List<String> TIMES =
      List.of("2024-01-01T00:00:00", "2024-01-01T00:00:00Z", "2024-01-01T02:00:00+02:00", "2023-12-31T24:00:00Z",
          "2023-12-31T23:59:59.999Z", "2024-01-01T00:00:00.001", "2023-12-31T19:00:00-05:00");
  private static final List<String> DURATIONS =
      List.of("P1D", "PT24H", "-P1D", "-PT24H", "PT0S", "-PT0S", "PT36H", "-P2D", "PT86400.0S", "-PT1M");
  private static final List<String> NUMBER_LITERALS = List.of("0", "-0.0e0", "0.0", "0.5", "-0.5", "1", "1e0", "1.5",
      "xs:double('NaN')", "xs:double('INF')", "xs:double('-INF')", "xs:float('0.1')", "0.1", "0.1e0", "0.5e0", "1e21",
      "9007199254740993", "9007199254740992e0", "-1", "100000000000000000000000");
  private static final List<String> COMPARISONS = List.of("eq", "ne", "lt", "le", "gt", "ge");

  private static final Pattern ZERO = Pattern.compile("(?<![\\w.-])-0(?![\\d.])");

  /** The members of a record; each may be missing. */
  private static final List<String> MEMBERS = List.of("n", "i", "b", "s", "d", "t", "u");

  @Provide
  Arbitrary<Long> seeds() {
    return Arbitraries.longs();
  }

  @Property(tries = 20, shrinking = ShrinkingMode.OFF)
  @Verifies("QRY-940")
  @Verifies("QRY-942")
  @Label("every route gives the answer of the interpreter for values at the edges of their types")
  void everyRouteAnswersLikeTheInterpreter(@ForAll("seeds") final long seed) throws Exception {
    final Random random = new Random(seed);
    final Path directory = Files.createTempDirectory("sirix-value-routes-");
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var wired = SirixCompileChain.createWithJsonStore(store);
        var unwired = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      final String document = document(random);
      for (final String resource : List.of("plain", "cas", "projection")) {
        new Query(unwired, "jn:store('" + DB + "','" + resource + "','" + document + "')").evaluate(context);
        // The text of a document has no -0.0.
        new Query(unwired, "for $r in jn:doc('" + DB + "','" + resource
            + "')[] where $r.z eq true() return replace json value of $r.n with -0.0e0").evaluate(context);
      }
      index(unwired, context, "cas", """
          jn:create-cas-index($doc, 'xs:double', '/[]/n'), jn:create-cas-index($doc, 'xs:integer', '/[]/i'),
          jn:create-cas-index($doc, 'xs:boolean', '/[]/b'), jn:create-cas-index($doc, 'xs:string', '/[]/s'),
          jn:create-cas-index($doc, 'xs:date', '/[]/d'), jn:create-cas-index($doc, 'xs:dateTime', '/[]/t'),
          jn:create-cas-index($doc, 'xs:dayTimeDuration', '/[]/u')""");
      index(unwired, context, "projection", """
          jn:create-projection-index($doc, '/[]',
            ('/[]/id', '/[]/n', '/[]/i', '/[]/b', '/[]/s', '/[]/d', '/[]/t', '/[]/u'),
            ('long', 'double', 'long', 'boolean', 'string', 'string', 'string', 'string'))""");
      final List<String> differences = new ArrayList<>();
      for (int i = 0; i < QUERIES_PER_DOCUMENT; i++) {
        final String query = query(random);
        final boolean isOrdered = query.contains("order by");
        final List<String> expected = answer(new CompileChain(), context, query, "plain", isOrdered);
        for (final String resource : List.of("plain", "cas", "projection")) {
          compare(differences, resource, query, expected, answer(wired, context, query, resource, isOrdered));
          compare(differences, resource + " without executor", query, expected,
              answer(unwired, context, query, resource, isOrdered));
        }
      }
      assertEquals(List.of(), differences, () -> "seed " + seed + " " + document);
    } finally {
      SequentialPipelineStrategy.setVectorizedExecutor(null);
      Databases.removeDatabase(directory.resolve(DB));
    }
  }

  private static void compare(final List<String> differences, final String route, final String query,
      final List<String> expected, final List<String> actual) {
    if (!expected.equals(actual)) {
      differences.add("\n" + route + ": " + query + "\n  expected " + expected + "\n  but was " + actual);
    }
  }

  private static void index(final SirixCompileChain chain, final SirixQueryContext context, final String resource,
      final String definitions) {
    new Query(chain, "let $doc := jn:doc('" + DB + "','" + resource + "') let $all := (" + definitions
        + ") return sdb:commit($doc)").evaluate(context);
  }

  private static List<String> answer(final CompileChain chain, final SirixQueryContext context, final String query,
      final String resource, final boolean isOrdered) {
    SequentialPipelineStrategy.setVectorizedExecutor(null);
    final String text = query.replace("SRC", "jn:doc('" + DB + "','" + resource + "')[]");
    try {
      final List<String> rows = QryRows.unsortedTexts(new Query(chain, text).evaluate(context));
      // Which one of 0 and -0.0 is the extreme is left open (Functions and Operators 3.1, fn:max).
      rows.replaceAll(row -> ZERO.matcher(row).replaceAll("0"));
      if (!isOrdered) {
        Collections.sort(rows);
      }
      return rows;
    } catch (final QueryException e) {
      return List.of(QryRows.ERROR + e.getCode());
    }
  }

  private static String document(final Random random) {
    final List<String> records = new ArrayList<>();
    final int size = 1 + random.nextInt(random.nextInt(5) == 0
        ? 400
        : 25);
    // Few different values, so that they meet.
    final int gaps = random.nextInt(4);
    for (int i = 0; i < size; i++) {
      final StringBuilder record = new StringBuilder("{\"id\":").append(i);
      for (final String member : MEMBERS) {
        if (random.nextInt(8) >= gaps) {
          record.append(",\"").append(member).append("\":").append(value(member, random));
          if (member.equals("n") && random.nextInt(6) == 0) {
            record.append(",\"z\":true");
          }
        }
      }
      records.add(record.append('}').toString());
    }
    return "[" + String.join(",", records) + "]";
  }

  private static String value(final String member, final Random random) {
    return switch (member) {
      case "n" -> oneOf(NUMBERS, random);
      case "i" -> oneOf(INTEGERS, random);
      case "b" -> String.valueOf(random.nextBoolean());
      case "s" -> "\"" + oneOf(TEXTS, random) + "\"";
      case "d" -> "\"" + oneOf(DATES, random) + "\"";
      case "t" -> "\"" + oneOf(TIMES, random) + "\"";
      default -> "\"" + oneOf(DURATIONS, random) + "\"";
    };
  }

  private static String oneOf(final List<String> values, final Random random) {
    return values.get(random.nextInt(values.size()));
  }

  private static String query(final Random random) {
    final String where = random.nextInt(4) == 0
        ? ""
        : " where " + condition(random, 2);
    final String member = oneOf(List.of("n", "i", "b", "s"), random);
    final String key = oneOf(List.of("$r.n", "$r.i", "$r.b", "$r.s", "xs:date($r.d)", "xs:dateTime($r.t)",
        "xs:dayTimeDuration($r.u)", "xs:double($r.n)"), random);
    final String number = oneOf(List.of("n", "i"), random);
    return switch (random.nextInt(25)) {
      case 0 -> "for $r in SRC" + where + " return $r.id";
      case 1 -> "count(for $r in SRC" + where + " return $r)";
      case 2 -> oneOf(List.of("min", "max"), random) + "(for $r in SRC" + where + " return $r." + member + ")";
      case 3 -> oneOf(List.of("min", "max"), random) + "(for $r in SRC" + where + " return " + key + ")";
      case 4 -> oneOf(List.of("sum", "avg", "count"), random) + "(for $r in SRC" + where + " return $r.i)";
      // The key of a group is one of its equal values; which one is open.
      case 5 -> "for $r in SRC" + where + " let $k := " + key + " group by $k return count($r)";
      case 6 -> "for $r in SRC" + where + " let $k := $r." + member
          + " group by $k return {\"c\": count($r), \"m\": max($r." + number + ")}";
      case 7 -> "count(distinct-values(for $r in SRC" + where + " return " + key + "))";
      case 8 -> "for $r in SRC" + where + " order by " + key + direction(random) + ", $r.id return $r.id";
      case 9 -> "for $a in SRC, $b in SRC where " + key.replace("$r", "$a") + " eq " + key.replace("$r", "$b")
          + " and $a.id lt 9 return {\"a\": $a.id, \"b\": $b.id}";
      case 10 -> "SRC[?" + condition(random, 1).replace("$r", "$$") + "].id";
      // A group or a row of the outer sequence can be without a number.
      case 11,
          12 ->
        "for $r in SRC" + where + " let $k := $r." + oneOf(List.of("i", "b", "s"), random)
            + " group by $k return {\"k\": $k, \"a\": " + aggregate(random) + "($r.i), \"z\": " + aggregate(random)
            + "($r." + oneOf(List.of("i", "none"), random) + ")}";
      case 13 -> "for $r in SRC" + where + " let $a := " + aggregate(random) + "(for $x in SRC where $x." + member
          + " eq $r." + member + " return $x.i) where $r.id lt 9 return {\"id\": $r.id, \"a\": $a}";
      case 14 -> "for $r in SRC" + where + " let $a := (for $x in SRC where $x.s eq $r.s let $k := $x.b group by $k"
          + " order by $k return " + aggregate(random) + "($x.i)) where $r.id lt 9 return {\"id\": $r.id, \"a\": [$a]}";
      case 15 ->
        "for $o in (1, 2) return for $r in SRC" + where + " let $k := $r.b group by $k order by $k return {\"o\": $o,"
            + " \"k\": $k, \"a\": " + aggregate(random) + "($r.i)}";
      // A row without the member is left out, and the rows after it stay.
      case 16 -> "for $r in SRC" + where + " for $x in $r." + number + " return {\"id\": $r.id, \"x\": $x}";
      // The number of a row is given before the condition behind it, and anew for each outer row.
      case 17 -> "for $o in (1, 2) return for $r in SRC order by $r.id count $c" + where
          + " return {\"o\": $o, \"c\": $c, \"id\": $r.id}";
      case 18 -> "for $r in SRC" + where + " let $k := $r.s let $v := $r.i group by $k for $x in SRC where $x.s eq $k"
          + " and $x.id lt 9 return {\"id\": $x.id, \"a\": " + aggregate(random) + "($v), \"c\": count($r)}";
      case 19 -> "for $r in SRC" + where + " let $k := $r.b let $g := $r.s group by $k, $g group by $k order by $k"
          + " return {\"k\": $k, \"c\": count($r)}";
      // Each outer row is there once, whatever the inner loops give.
      case 20 -> "for $r in SRC" + where + " let $a := for $x in SRC where $x." + member + " eq $r." + member
          + " for $y in SRC where $y.s eq $x.s and $y.id lt 5 return $y.id where $r.id lt 9"
          + " return {\"id\": $r.id, \"c\": count($a), \"m\": max($a)}";
      case 21 -> "for $r in SRC" + where + " let $a := let $b := for $x in SRC where $x.i eq $r.i return $x.id"
          + " return count($b) return {\"id\": $r.id, \"a\": $a}";
      case 22 -> "for $r in SRC" + where + " return $r{" + oneOf(List.of("id", "id, n", "s, id", "id, id", "none"), random)
          + "}";
      case 23 -> "for $r in SRC" + where + " let $k := $r.s group by $k return {\"c\": count($r), \"a\": "
          + oneOf(List.of("sum", "min", "max"), random) + "($r." + oneOf(List.of("i", "none"), random) + ", 'none')}";
      default -> "subsequence(for $r in SRC" + where + " order by $r." + member + direction(random)
          + ", $r.id return $r.id, 1, 3)";
    };
  }

  private static String aggregate(final Random random) {
    return oneOf(List.of("sum", "avg", "min", "max", "count"), random);
  }

  private static String direction(final Random random) {
    return oneOf(List.of("", " descending", " empty least", " empty greatest", " descending empty least",
        " descending empty greatest"), random);
  }

  private static String condition(final Random random, final int depth) {
    if (depth > 0 && random.nextInt(3) == 0) {
      final String left = condition(random, depth - 1);
      return switch (random.nextInt(3)) {
        case 0 -> "not(" + left + ")";
        case 1 -> "(" + left + " and " + condition(random, depth - 1) + ")";
        default -> "(" + left + " or " + condition(random, depth - 1) + ")";
      };
    }
    final String comparison = " " + oneOf(COMPARISONS, random) + " ";
    return switch (random.nextInt(9)) {
      case 0, 1 -> "$r.n" + comparison + oneOf(NUMBER_LITERALS, random);
      case 2 -> "$r.i" + comparison + oneOf(NUMBER_LITERALS, random);
      case 3 -> "$r.b" + comparison + random.nextBoolean() + "()";
      case 4 -> "$r.s" + comparison + "'" + oneOf(TEXTS, random) + "'";
      case 5 -> "xs:date($r.d)" + comparison + "xs:date('" + oneOf(DATES, random) + "')";
      case 6 -> "xs:dateTime($r.t)" + comparison + "xs:dateTime('" + oneOf(TIMES, random) + "')";
      case 7 -> "xs:dayTimeDuration($r.u)" + comparison + "xs:dayTimeDuration('" + oneOf(DURATIONS, random) + "')";
      // The truth value of a member.
      default -> "boolean($r." + oneOf(List.of("n", "i", "b", "s"), random) + ")";
    };
  }
}
