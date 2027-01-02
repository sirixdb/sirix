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

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.TreeMap;
import java.util.StringJoiner;
import java.util.SplittableRandom;
import java.util.Random;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, rule 11, and FMT-279, rules 1 and 3: a store with row pages answers each query as the
 * same store without, whichever of the executor's ways the query takes, and no scan makes the
 * slotted form of a row page.
 */
@Verifies("FMT-272")
@Verifies("FMT-279")
@Isolated
final class RowPageQueryConformanceTest {

  private static final int RECORDS = 1_500;
  private static final String DOCUMENT = "jn:doc('db','r')";
  private static final String RECORD = DOCUMENT + "[]";

  private static final List<String> QUERIES = List.of("count(for $u in " + RECORD + " return $u)",
      "count(for $u in " + RECORD + " where $u.id gt 700 return $u)",
      "count(for $u in " + RECORD + " where $u.id gt 100 and $u.price lt 50.5 return $u)",
      "count(for $u in " + RECORD + " where $u.on return $u)",
      "count(for $u in " + RECORD + " where $u.on and $u.id lt 900 return $u)",
      "count(for $u in " + RECORD + " where $u.name eq \"name 3\" return $u)",
      "count(for $u in " + RECORD + " where $u.name ne \"name 3\" return $u)",
      "count(for $u in " + RECORD + " where $u.name eq \"nobody\" return $u)",
      "count(for $u in " + RECORD + " where $u.at ge \"2024-03-10\" and $u.at lt \"2024-03-20\" return $u)",
      "count(for $u in " + RECORD + " where contains($u.at, \"T07\") return $u)",
      "count(for $u in " + RECORD + " where $u.sparse eq \"t1\" or $u.id lt 10 return $u)",
      "count(for $u in " + RECORD + " where not($u.sparse eq \"t1\") return $u)",
      "sum(for $u in " + RECORD + " return $u.id)", "avg(for $u in " + RECORD + " return $u.id)",
      "min(for $u in " + RECORD + " return $u.id)", "max(for $u in " + RECORD + " return $u.price)",
      "sum(for $u in " + RECORD + " where $u.id gt 700 return $u.id)",
      "for $u in " + RECORD + " let $n := $u.name group by $n order by $n return {\"n\":$n,\"c\":count($u)}",
      "for $u in " + RECORD + " let $n := $u.name group by $n order by $n return {\"n\":$n,\"s\":sum($u.id)}",
      "for $u in " + RECORD + " where $u.id gt 1000 let $o := $u.on group by $o order by $o "
          + "return {\"o\":$o,\"c\":count($u)}",
      "for $u in " + RECORD + " where $u.id lt 40 order by $u.price descending, $u.id return $u.id",
      "for $u in " + RECORD + " where $u.id mod 211 eq 0 return $u", DOCUMENT + "[17].at", DOCUMENT + "[1499]",
      "count(" + DOCUMENT + "[].list[])", "sum(" + DOCUMENT + "[].in.deep)",
      "count(for $u in " + RECORD + " where (some $t in $u.list[] satisfies $t eq \"tag 2\") return $u)",
      // A number or a null among the texts, and a condition in front that keeps the query away from it (QRY-208).
      "count(for $u in " + RECORD + " where $u.sparse ne \"t1\" return $u)",
      "count(for $u in " + RECORD + " where $u.name eq 3 return $u)",
      "count(for $u in " + RECORD + " where $u.id lt 0 and $u.name eq 3 return $u)",
      "count(for $u in " + RECORD + " where not($u.sparse) return $u)",
      "count(for $v in distinct-values(for $u in " + RECORD + " return $u.at) return $v)",
      "count(distinct-values(for $u in " + RECORD + " return $u.name))",
      "count(distinct-values(for $u in " + RECORD + " return $u.sparse))",
      "for $r in (1, 2, 3) return count(jn:doc('db','r',$r)[])",
      "for $r in (1, 2, 3) return sum(for $u in jn:doc('db','r',$r)[] return $u.id)", "jn:diff('db','r',1,3)",
      "for $o in jn:all-times(" + DOCUMENT + "[3].name) return $o");

  private static final List<String> UPDATES =
      List.of("let $d := " + DOCUMENT + " return replace json value of $d[3].name with \"another\"", "let $d := "
          + DOCUMENT + " return append json {\"id\":5000,\"name\":\"name 3\",\"price\":1.5,\"on\":true} into $d");

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
  }

  private static String document() {
    final StringBuilder json = new StringBuilder(RECORDS * 200).append('[');
    for (int i = 0; i < RECORDS; i++) {
      json.append(i == 0
          ? "{"
          : ",{");
      json.append("\"id\":")
          .append(i)
          .append(",\"at\":\"2024-03-")
          .append(i % 28 + 101)
          .deleteCharAt(json.length() - 3);
      json.append('T').append(i % 24 + 100).deleteCharAt(json.length() - 3).append(":15:00Z\"");
      json.append(",\"name\":\"name ").append(i % 9).append('"');
      json.append(",\"price\":").append(i % 97).append('.').append(i % 10);
      json.append(",\"on\":").append(i % 3 == 0);
      if (i % 5 != 0) {
        json.append(",\"sparse\":")
            .append(i % 11 == 0
                ? "null"
                : "\"t" + i % 4 + '"');
      }
      json.append(",\"list\":[\"tag ")
          .append(i % 6)
          .append("\",null],\"in\":{\"deep\":")
          .append(i * 2);
      json.append("}}");
    }
    return json.append(']').toString();
  }

  private static void run(final Path location, final VersioningType versioning, final List<String> queries) {
    try (var store = BasicJsonDBStore.newBuilder().location(location).versioningType(versioning).build();
        var context =
            SirixQueryContext.createWithJsonStoreAndCommitStrategy(store, SirixQueryContext.CommitStrategy.AUTO);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      queries.forEach(query -> new Query(chain, query).evaluate(context));
    }
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
  }

  /** Each query twice, first with cold caches and then with the pages that the first run left. */
  private static List<String> answers(final Path location) {
    final List<String> answers = new ArrayList<>();
    for (final String query : QUERIES) {
      Databases.clearGlobalCaches();
      try (var store = BasicJsonDBStore.newBuilder().location(location).build();
          var context = SirixQueryContext.createWithJsonStore(store)) {
        for (int i = 0; i < 2; i++) {
          final StringWriter answer = new StringWriter();
          // The executor of a chain keeps the results of its queries, so the second run needs one of its own
          // to scan.
          try (var chain = SirixCompileChain.createWithJsonStore(store); PrintWriter out = new PrintWriter(answer)) {
            new StringSerializer(out).serialize(new Query(chain, query).execute(context));
          } catch (final QueryException error) {
            answer.append("error ").append(String.valueOf(error.getCode()));
          }
          answers.add(query + "\n  = " + answer);
        }
      }
    }
    return answers;
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aStoreWithRowPagesAnswersEachQueryAsOneWithout(final VersioningType versioning) {
    final Path slotted = directory.resolve("slotted");
    final Path rows = directory.resolve("rows");
    final List<String> load = List.of("jn:store('db','r','" + document() + "')");
    try (final ForcedForms _ = ForcedForms.slotted()) {
      run(slotted, versioning, load);
      run(slotted, versioning, UPDATES.subList(0, 1));
      run(slotted, versioning, UPDATES.subList(1, 2));
    }
    final long rowPages = ForcedForms.rowPages();
    try (final ForcedForms _ = ForcedForms.rows()) {
      run(rows, versioning, load);
      run(rows, versioning, UPDATES.subList(0, 1));
      run(rows, versioning, UPDATES.subList(1, 2));
    }
    assertTrue(ForcedForms.rowPages() > rowPages + 10, "too few row pages: " + ForcedForms.declined());
    final List<String> expected = answers(slotted);
    final long expanded = ForcedForms.expandedPages();
    final List<String> answers = answers(rows);
    for (int i = 0; i < expected.size(); i++) {
      assertEquals(expected.get(i), answers.get(i));
    }
    assertEquals(expanded, ForcedForms.expandedPages(), "a query made the slots of a row page");
  }

  // ----- Chains of fragments in both forms

  /** What the model has of a record. */
  private static final class Record {
    final int id;
    String name;
    double price;

    Record(final int id, final String name, final double price) {
      this.id = id;
      this.name = name;
      this.price = price;
    }

    Record copy() {
      return new Record(id, name, price);
    }

    @Override
    public String toString() {
      return "{\"id\":" + id + ",\"name\":\"" + name + "\",\"price\":" + price + "}";
    }
  }

  private static final int MIXED_RECORDS = 2_500;
  private static final int MIXED_COMMITS = 9;

  /** Records change, go and come, each commit on other pages, and each page gets its form by chance. */
  private static List<List<Record>> writeMixed(final Path location, final VersioningType versioning, final long seed) {
    final Random random = new Random(seed);
    final List<Record> records = new ArrayList<>();
    for (int i = 0; i < MIXED_RECORDS; i++) {
      records.add(new Record(i, "name " + i % 9, i % 97 + 0.5));
    }
    final List<List<Record>> revisions = new ArrayList<>();
    run(location, versioning, List.of("jn:store('db','r','" + records + "')"));
    revisions.add(records.stream().map(Record::copy).toList());
    int next = MIXED_RECORDS;
    for (int commit = 0; commit < MIXED_COMMITS; commit++) {
      final int position = random.nextInt(records.size());
      final Record record = records.get(position);
      final String update = switch (commit % 4) {
        case 0 -> {
          record.price = random.nextInt(1_000) + 0.25;
          yield "replace json value of $d[" + position + "].price with " + record.price;
        }
        case 1 -> {
          record.name = "name " + random.nextInt(12);
          yield "replace json value of $d[" + position + "].name with \"" + record.name + "\"";
        }
        case 2 -> {
          records.remove(position);
          yield "delete json $d[" + position + "]";
        }
        default -> {
          final Record added = new Record(next++, "name 3", 1.5);
          records.add(added);
          yield "append json " + added + " into $d";
        }
      };
      run(location, versioning, List.of("let $d := " + DOCUMENT + " return " + update));
      revisions.add(records.stream().map(Record::copy).toList());
    }
    return revisions;
  }

  private static String answer(final Path location, final String query) {
    Databases.clearGlobalCaches();
    ProjectionIndexCatalog.clearCache();
    try (var store = BasicJsonDBStore.newBuilder().location(location).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store);
        StringWriter answer = new StringWriter();
        PrintWriter out = new PrintWriter(answer)) {
      new StringSerializer(out).serialize(new Query(chain, query).execute(context));
      return answer.toString();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The scans of a revision, and what the model says to them. */
  private static Map<String, String> scans(final int revision, final List<Record> records) {
    final String each = "for $u in jn:doc('db','r'," + revision + ")[] ";
    final Map<String, String> scans = new LinkedHashMap<>();
    scans.put("count(" + each + "return $u)", Integer.toString(records.size()));
    scans.put("sum(" + each + "return $u.id)", Long.toString(records.stream().mapToLong(r -> r.id).sum()));
    scans.put("max(" + each + "return $u.id)", Integer.toString(records.stream().mapToInt(r -> r.id).max().orElseThrow()));
    scans.put("count(" + each + "where $u.price gt 50 return $u)", Long.toString(records.stream().filter(r -> r.price > 50).count()));
    scans.put("count(" + each + "where $u.id lt 1000 and $u.name eq \"name 3\" return $u)",
        Long.toString(records.stream().filter(r -> r.id < 1000 && r.name.equals("name 3")).count()));
    scans.put("sum(" + each + "where $u.name eq \"name 3\" return $u.id)",
        Long.toString(records.stream().filter(r -> r.name.equals("name 3")).mapToLong(r -> r.id).sum()));
    final Map<String, Long> groups = new TreeMap<>();
    records.forEach(r -> groups.merge(r.name, 1L, Long::sum));
    final StringJoiner lines = new StringJoiner(" ");
    groups.forEach((name, count) -> lines.add("{\"n\":\"" + name + "\",\"c\":" + count + "}"));
    scans.put(each + "let $n := $u.name group by $n order by $n return {\"n\":$n,\"c\":count($u)}", lines.toString());
    return scans;
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void scansOfChainsInBothFormsAnswerAsTheModel(final VersioningType versioning) {
    for (long seed = 1; seed <= 3; seed++) {
      final Path location = directory.resolve("mixed-" + seed);
      final long seedOfForms = seed;
      final long rows = ForcedForms.rowPages();
      final long slotted = ForcedForms.slottedPages();
      final List<List<Record>> revisions;
      try (final ForcedForms _ = ForcedForms.on((page, revision) -> new SplittableRandom(31 * (31 * seedOfForms + page) + revision).nextBoolean())) {
        revisions = writeMixed(location, versioning, seed);
      }
      assertTrue(ForcedForms.rowPages() > rows + 5 && ForcedForms.slottedPages() > slotted + 5, "pages of one form only");
      for (int revision = 1; revision <= revisions.size(); revision++) {
        final String where = versioning + ", seed " + seed + ", revision " + revision + ": ";
        scans(revision, revisions.get(revision - 1)).forEach((query, answer) -> assertEquals(answer, answer(location, query), where + query));
      }
      // The same of the newest revision with a projection that is built from these pages.
      run(location, versioning, List.of("let $d := " + DOCUMENT + " let $made := jn:create-projection-index($d, '/[]', "
          + "('/[]/id','/[]/name','/[]/price'), ('long','string','double')) return {\"revision\": sdb:commit($d)}"));
      scans(revisions.size() + 1, revisions.getLast()).forEach((query, answer) -> assertEquals(answer, answer(location, query),
          versioning + ", seed " + seedOfForms + ", with a projection: " + query));
    }
  }
}
