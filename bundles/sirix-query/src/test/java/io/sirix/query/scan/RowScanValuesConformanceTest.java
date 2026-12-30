/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.Databases;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.page.ForcedForms;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-279, rules 3 to 5, 7 and 8: a scan answers the same from rows as from the slotted form for
 * values of every class, for fields that have several, that some objects do not have, and on pages
 * of which later revisions changed and removed records. The store without row pages says what is
 * right.
 */
@Verifies("FMT-279")
@Isolated
final class RowScanValuesConformanceTest {

  private static final int RECORDS = 900;
  /** How many histories each versioning type gets; a long run asks for more. */
  private static final int HISTORIES = Integer.getInteger("sirix.rowform.scanHistories", 1);
  private static final String DOCUMENT = "jn:doc('db','r')";
  private static final String RECORD = DOCUMENT + "[]";

  private static final String[] WHOLE = {"0", "1", "2", "3", "-1", "-7", "40", "1000"};
  private static final String[] LARGE = {"5", "2147483647", "2147483648", "-2147483648", "-2147483649",
      "9007199254740993", "9223372036854775807", "-9223372036854775808"};
  private static final String[] DECIMALS =
      {"1.5", "1.50", "-0.01", "0.0", "2.0", "2.25", "99999999999999999999.5", "40.125", "-7.75"};
  private static final String[] DOUBLES = {"1.5e0", "-0.0e0", "0.0e0", "2.0e0", "1.0e300", "-1.0e-300", "4.0e1"};
  private static final String[] TIMES = {"\"2024-02-28\"", "\"2024-02-29\"", "\"2024-03-01T10:15:30\"",
      "\"2024-03-01 10:15:30\"", "\"2024-03-01T10:15:30Z\"", "\"2024-03-01T10:15:30.125Z\"", "\"1969-12-31\"",
      "\"2024-02-30\"", "\"2024-03\""};
  private static final String[] TEXTS = {"\"\"", "\"a\"", "\"ab\"", "\"b\"", "\"z\u00FC\"", "\"\uFFFD\"",
      "\"\uD83D\uDE00\"", "\"name with more letters\""};
  private static final String[] OTHERS = {"true", "false", "null", "{\"n\":1}", "[1,\"a\"]", "{}", "[]"};

  /** The fields, and from which values each of them takes its own. */
  private static final List<String> FIELDS =
      List.of("whole", "large", "decimal", "double", "time", "text", "own", "flag", "number", "any");

  private static final List<String> LITERALS =
      List.of("2", "-1", "2147483648", "9223372036854775807", "2.0", "2.25", "-0.01", "1.5e0", "0.0e0", "1.0e300",
          "\"2024-02-29\"", "\"2024-03-01T10:15:30Z\"", "\"2024-03-01\"", "\"ab\"", "\"\"", "\"\uFFFD\"", "\"nobody\"");

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
  }

  private static String value(final String field, final int recordIndex, final Random random) {
    return switch (field) {
      case "whole" -> pick(WHOLE, random);
      case "large" -> pick(LARGE, random);
      case "decimal" -> pick(DECIMALS, random);
      case "double" -> pick(DOUBLES, random);
      case "time" -> pick(TIMES, random);
      case "text" -> pick(TEXTS, random);
      // Now and then one that is too large for its page and has an overflow page.
      case "own" -> random.nextInt(150) == 0
          ? '"' + "own large ".repeat(400) + recordIndex + '"'
          : "\"own " + recordIndex * 31 % 1_000 + '"';
      case "flag" -> pick(OTHERS, random, 3);
      case "number" -> number(random);
      default -> switch (random.nextInt(4)) {
        case 0 -> number(random);
        case 1 -> pick(TIMES, random);
        case 2 -> pick(TEXTS, random);
        default -> pick(OTHERS, random);
      };
    };
  }

  private static String number(final Random random) {
    return switch (random.nextInt(4)) {
      case 0 -> pick(WHOLE, random);
      case 1 -> pick(LARGE, random);
      case 2 -> pick(DECIMALS, random);
      default -> pick(DOUBLES, random);
    };
  }

  private static String pick(final String[] values, final Random random) {
    return pick(values, random, values.length);
  }

  private static String pick(final String[] values, final Random random, final int count) {
    return values[random.nextInt(count)];
  }

  /**
   * Runs of records with one shape, and others with a shape of their own, so that lanes are long and
   * short.
   */
  private static String document(final Random random) {
    final StringBuilder json = new StringBuilder(RECORDS * 200).append('[');
    int missing = 0;
    for (int recordIndex = 0; recordIndex < RECORDS; recordIndex++) {
      json.append(recordIndex == 0
          ? "{"
          : ",{").append("\"id\":").append(recordIndex);
      if (random.nextInt(12) == 0) {
        final int some = random.nextInt(1 << FIELDS.size());
        missing = some & random.nextInt(1 << FIELDS.size()); // a quarter of the fields
      }
      for (int field = 0; field < FIELDS.size(); field++) {
        if ((missing >>> field & 1) == 0) {
          final String name = FIELDS.get(field);
          json.append(",\"").append(name).append("\":").append(value(name, recordIndex, random));
        }
      }
      json.append(",\"in\":{\"whole\":").append(recordIndex % 5).append("}}");
    }
    return json.append(']').toString();
  }

  private static List<List<String>> history(final long seed) {
    final Random random = new Random(seed);
    final List<List<String>> history = new ArrayList<>();
    history.add(List.of("jn:store('db','r','" + document(random) + "')"));
    for (int revision = 0; revision < 4; revision++) {
      final List<String> changes = new ArrayList<>();
      for (int i = 0; i < 6; i++) {
        final int recordIndex = random.nextInt(RECORDS - 50);
        final String field = FIELDS.get(random.nextInt(FIELDS.size()));
        changes.add(switch (random.nextInt(3)) {
          case 0 -> "let $d := " + DOCUMENT + " return delete json $d[" + recordIndex + "]";
          case 1 -> "let $d := " + DOCUMENT + " return if (exists($d[" + recordIndex
              + "].id)) then replace json value of $d[" + recordIndex + "].id with " + random.nextInt(2_000)
              + " else ()";
          default -> "let $d := " + DOCUMENT + " return append json {\"id\":" + (5_000 + i) + ",\"" + field + "\":"
              + value(field, i, random).replace("null", "jn:null()")
                                       .replace("true", "true()")
                                       .replace("false", "false()")
              + "} into $d";
        });
      }
      // A number on an overflow page. The text of a load can have no number of this length (TXN-921).
      changes.add("let $d := " + DOCUMENT + " return append json {\"id\":" + (6_000 + revision) + ",\"number\":"
          + "12345678".repeat(400) + '.' + random.nextInt(9) + "} into $d");
      history.add(changes);
    }
    return history;
  }

  private static List<String> queries() {
    final List<String> queries = new ArrayList<>();
    final List<String> comparisons = List.of("lt", "le", "gt", "ge", "eq", "ne");
    int next = 0;
    for (final String field : FIELDS) {
      for (final String literal : LITERALS) {
        for (final String comparison : comparisons) {
          queries.add(count("$u." + field + ' ' + comparison + ' ' + literal));
        }
      }
      final String literal = LITERALS.get(next++ % LITERALS.size());
      queries.add(count("$u." + field));
      queries.add(count("not($u." + field + " gt " + literal + ')'));
      queries.add(count("contains($u." + field + ", \"a\")"));
      queries.add(count("$u." + field + " ge 1 and $u." + field + " le 40"));
      queries.add(count("$u." + field + " eq \"ab\" or $u.whole lt 2"));
      queries.add(count("not($u." + field + " ne 2) and $u.id gt 100"));
      queries.add(count("$u.id gt 100 and $u." + field + " lt 3"));
      queries.add(count("$u.id gt 100 and not($u." + field + " eq 1)"));
      queries.add(count("not($u." + field + " eq \"a\") and not($u.whole eq 1) and $u.id ge 0"));
      queries.add(count("$u.whole ge 0 and ($u." + field + " ge 1 or $u." + field + " eq \"b\")"));
      queries.add("for $u in " + RECORD + " where $u." + field + " ge 1 and $u.id lt 700 order by $u.id return $u.id");
      for (final String aggregate : List.of("sum", "avg", "min", "max")) {
        queries.add(aggregate + "(for $u in " + RECORD + " return $u." + field + ')');
        queries.add(aggregate + "(for $u in " + RECORD + " where $u.id gt 450 return $u." + field + ')');
      }
      queries.add("count(for $u in " + RECORD + " return $u." + field + ')');
      queries.add("count(for $v in distinct-values(for $u in " + RECORD + " return $u." + field + ") return $v)");
      queries.add("count(distinct-values(for $u in " + RECORD + " return $u." + field + "))");
      queries.add("for $u in " + RECORD + " let $k := $u." + field
          + " group by $k order by count($u), $k return {\"k\":$k,\"c\":count($u)}");
      queries.add("for $u in " + RECORD + " where $u.id lt 500 let $k := $u." + field
          + " group by $k order by count($u), $k return {\"k\":$k,\"c\":count($u)}");
      queries.add("for $u in " + RECORD + " where $u." + field + " ge 1 let $k := $u." + field
          + " group by $k order by count($u), $k return {\"k\":$k,\"c\":count($u)}");
      queries.add("for $u in " + RECORD + " let $k := $u." + field
          + ", $w := $u.whole group by $k, $w order by count($u), $k, $w "
          + "return {\"k\":$k,\"w\":$w,\"c\":count($u)}");
      queries.add("for $u in " + RECORD + " order by $u." + field + ", $u.id return $u.id");
    }
    return queries;
  }

  private static String count(final String predicate) {
    return "count(for $u in " + RECORD + " where " + predicate + " return $u)";
  }

  private static void write(final Path location, final VersioningType versioning, final List<List<String>> history) {
    for (final List<String> revision : history) {
      try (var store = BasicJsonDBStore.newBuilder().location(location).versioningType(versioning).build();
          var context =
              SirixQueryContext.createWithJsonStoreAndCommitStrategy(store, SirixQueryContext.CommitStrategy.AUTO);
          var chain = SirixCompileChain.createWithJsonStore(store)) {
        revision.forEach(query -> new Query(chain, query).evaluate(context));
      }
      ProjectionIndexCatalog.clearCache();
      Databases.clearGlobalCaches();
    }
  }

  private static List<String> answers(final Path location, final List<String> queries) {
    final List<String> answers = new ArrayList<>(queries.size());
    try (var store = BasicJsonDBStore.newBuilder().location(location).build();
        var context = SirixQueryContext.createWithJsonStore(store)) {
      for (final String query : queries) {
        final StringWriter answer = new StringWriter();
        try (var chain = SirixCompileChain.createWithJsonStore(store); PrintWriter out = new PrintWriter(answer)) {
          new StringSerializer(out).serialize(new Query(chain, query).execute(context));
        } catch (final QueryException refused) {
          answer.append(" refused: ").append(refused.getMessage());
        }
        answers.add(query + "\n  = " + answer);
      }
    }
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
    return answers;
  }

  private static void requireSameAnswers(final String form, final Path location, final List<String> queries,
      final List<String> expected) {
    final long expanded = ForcedForms.expandedPages();
    final List<String> answers = answers(location, queries);
    final List<String> wrong = new ArrayList<>();
    for (int i = 0; i < expected.size(); i++) {
      if (!expected.get(i).equals(answers.get(i))) {
        wrong.add(shortened(expected.get(i)) + "\n  but " + shortened(answers.get(i)));
      }
    }
    assertEquals(List.of(), wrong.subList(0, Math.min(wrong.size(), 25)), wrong.size() + " wrong answers of " + form);
    assertEquals(expanded, ForcedForms.expandedPages(), "a query of " + form + " made the slots of a row page");
  }

  /**
   * A store with rows wherever a page can have them, and one that takes either form for each page at
   * random.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void valuesOfEveryClassGiveTheSameAnswersFromRows(final VersioningType versioning) {
    final List<String> queries = queries();
    for (int history = 0; history < HISTORIES; history++) {
      final long seed = versioning.ordinal() + 17 + 100L * history;
      final Path home = directory.resolve("history" + history);
      final List<List<String>> changes = history(seed);
      try (final ForcedForms _ = ForcedForms.slotted()) {
        write(home.resolve("slotted"), versioning, changes);
      }
      final List<String> expected = answers(home.resolve("slotted"), queries);
      final long rowPages = ForcedForms.rowPages();
      try (final ForcedForms _ = ForcedForms.rows()) {
        write(home.resolve("rows"), versioning, changes);
      }
      final long afterRows = ForcedForms.rowPages();
      assertTrue(afterRows > rowPages + 5, "too few row pages: " + ForcedForms.declined());
      requireSameAnswers("rows, seed " + seed, home.resolve("rows"), queries, expected);
      final Random choice = new Random(seed);
      try (final ForcedForms _ = ForcedForms.on((_, _) -> choice.nextBoolean())) {
        write(home.resolve("mixed"), versioning, changes);
      }
      assertTrue(ForcedForms.rowPages() > afterRows + 2, "too few row pages: " + ForcedForms.declined());
      requireSameAnswers("both forms, seed " + seed, home.resolve("mixed"), queries, expected);
    }
  }

  private static String shortened(final String answer) {
    return answer.length() < 600
        ? answer
        : answer.substring(0, 600);
  }
}
