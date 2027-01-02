/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.losssearch;

import io.brackit.query.Query;
import io.sirix.backup.BackupManager;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.settings.VersioningType;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;

/**
 * Random histories of records with a period of validity (VER-401, VER-402). Each revision is kept as a plain list; the functions
 * that ask for an instant, with and without the index, and the temporal aggregates have to say what the list says.
 *
 * <p>
 * Arguments: an empty directory and the seeds. {@code -Dloss.steps} sets the number of changes.
 */
public final class PeriodSearch {

  /** Close to each other, in forms that mean the same instant, and finer than the milliseconds of the index. */
  private static final String[] BOUNDS = {"2024-01-01T00:00:00Z", "2024-01-01T02:00:00+02:00", "2024-01-01T00:00:00.000001Z",
      "2024-01-01T00:00:00.000999Z", "2024-01-01T00:00:00.001Z", "2024-02-01T00:00:00Z", "2024-02-01T00:00:00.5Z",
      "2024-03-01T00:00:00Z", "2024-02-29T23:59:59.999999Z", "1969-12-31T23:59:59.999999Z", "1970-01-01T00:00:00Z",
      "0001-01-01T00:00:00Z", "9999-12-31T23:59:59.999999Z", "2024-04-01T00:00:00Z"};
  private static final String[] NO_BOUNDS = {"", "soon", "2024-01-01", "2024-13-01T00:00:00Z"};
  private static final String NULL = "null";

  /** A bound is absent ({@code null}), {@link #NULL} or a text. */
  private record Row(int id, @Nullable String from, @Nullable String to, int group, int value) {
    private boolean holds(final Instant at, final boolean endIncluded) {
      final Instant start = instant(from);
      final Instant end = instant(to);
      // VER-402: one bound alone is open at the other side, and a record without any is at no instant.
      return (start != null || end != null) && (start == null || !start.isAfter(at)) && (end == null || (endIncluded
          ? !end.isBefore(at)
          : end.isAfter(at)));
    }
  }

  /** What a revision holds, and whether it has the index. */
  private record Revision(List<Row> rows, boolean indexed, String time) {
  }

  /** One of so many steps starts a backup beside the changes; 0 for none. */
  private static final int COPIES = Integer.getInteger("loss.copies", 0);

  private final Random random;
  private final boolean json;
  private final SirixCompileChain chain;
  private final SirixQueryContext context;
  private final List<Revision> revisions = new ArrayList<>();
  private final List<String> queries = new ArrayList<>();
  private final boolean trace = Boolean.getBoolean("loss.trace");
  private List<Row> rows = new ArrayList<>();
  private boolean indexed;
  private boolean aggregated;
  private int ids;
  private int asked;
  private Path directory;
  private int copies;
  /** The revisions that there were when each backup was asked for. */
  private final List<Integer> atLeast = new ArrayList<>();
  private final AtomicReference<Throwable> backupFailure = new AtomicReference<>();
  private Thread backup;

  private PeriodSearch(final Random random, final boolean json, final SirixCompileChain chain, final SirixQueryContext context) {
    this.random = random;
    this.json = json;
    this.chain = chain;
    this.context = context;
  }

  public static void main(final String[] args) throws Exception {
    boolean failed = false;
    for (int i = 1; i < args.length; i++) {
      final long seed = Long.parseLong(args[i]);
      final Path directory = Files.createDirectories(Path.of(args[0], "p" + seed));
      final Random random = new Random(seed * 0x9E3779B97F4A7C15L + 7);
      final VersioningType versioning = VersioningType.valueOf(System.getProperty("loss.versioning",
          VersioningType.values()[random.nextInt(4)].name()));
      final boolean json = random.nextInt(4) != 0;
      final String plan = "seed " + seed + ' ' + versioning + (json
          ? " json"
          : " xml");
      final PeriodSearch[] search = new PeriodSearch[1];
      try {
        if (json) {
          try (var store = BasicJsonDBStore.newBuilder().location(directory).versioningType(versioning).build();
              var context = SirixQueryContext.createWithJsonStore(store);
              var chain = SirixCompileChain.createWithJsonStore(store)) {
            search[0] = new PeriodSearch(random, true, chain, context);
            search[0].directory = directory;
            search[0].live(Integer.getInteger("loss.steps", 60));
          }
          for (int copy = 0; copy < search[0].copies; copy++) {
            search[0].restored(copy, versioning);
          }
        } else {
          try (var store = BasicXmlDBStore.newBuilder().location(directory).versioningType(versioning).build();
              var context = SirixQueryContext.createWithNodeStore(store);
              var chain = SirixCompileChain.createWithNodeStore(store)) {
            search[0] = new PeriodSearch(random, false, chain, context);
            search[0].live(Integer.getInteger("loss.steps", 60));
          }
        }
        System.out.println("OK periods histories=1 commits=" + search[0].revisions.size() + " queries=" + search[0].queries.size()
 + " asked=" + search[0].asked + " copies=" + search[0].copies + " | " + plan + " indexed " + search[0].indexed);
      } catch (final Exception | AssertionError e) {
        failed = true;
        final StringWriter text = new StringWriter();
        e.printStackTrace(new PrintWriter(text));
        System.out.println("FAILED periods | " + plan + "\nlast queries:\n" + (search[0] == null
            ? ""
            : String.join("\n",
                search[0].queries.subList(Math.max(0, search[0].queries.size() - 4), search[0].queries.size())))
            + '\n' + text);
      }
    }
    System.exit(failed
        ? 1
        : 0);
  }

  /** Starts a backup, and the changes go on while it copies. */
  private void backup() {
    awaitBackup();
    atLeast.add(revisions.size());
    final Path target = directory.resolve("b" + copies++);
    backup = Thread.ofPlatform().name("backup").start(() -> {
      try {
        BackupManager.backupDatabase(directory.resolve("db"), target);
      } catch (final Throwable e) {
        backupFailure.compareAndSet(null, e);
      }
    });
  }

  private void awaitBackup() {
    if (backup != null) {
      try {
        backup.join();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      backup = null;
    }
    if (backupFailure.get() != null) {
      throw new AssertionError("backup " + copies + " beside the changes failed", backupFailure.get());
    }
  }

  /** What was restored from a backup answers as its source did, and its history goes on. */
  private void restored(final int copy, final VersioningType versioning) throws Exception {
    final Path place = Files.createDirectories(directory.resolve("c" + copy));
    BackupManager.restoreDatabase(directory.resolve("b" + copy), place.resolve("db"));
    try (var store = BasicJsonDBStore.newBuilder().location(place).versioningType(versioning).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      final PeriodSearch search = new PeriodSearch(random, true, chain, context);
      final int head = Integer.parseInt(search.run("sdb:most-recent-revision(" + document() + ")"));
      if (head < atLeast.get(copy) || head > revisions.size()) {
        throw new AssertionError("backup " + copy + " ends at revision " + head + ", at its start there were "
            + atLeast.get(copy));
      }
      search.revisions.addAll(revisions.subList(0, head));
      search.rows = new ArrayList<>(revisions.get(head - 1).rows);
      search.indexed = revisions.get(head - 1).indexed;
      search.ids = ids;
      try {
        for (int i = 0; i < 20; i++) {
          search.ask();
          if (i % 4 == 3) {
            search.change();
            search.committed();
          }
        }
      } catch (final Exception | AssertionError e) {
        throw new AssertionError("in backup " + copy + " after " + search.queries.getLast(), e);
      }
      asked += search.asked;
    }
  }

  private void live(final int steps) throws Exception {
    for (int i = random.nextInt(random.nextInt(5) == 0
        ? 2_000
        : 20); i >= 0; i--) {
      rows.add(row());
    }
    indexed = json && random.nextBoolean();
    run(json
        ? "jn:store('db','r','" + rows.stream().map(PeriodSearch::text).collect(Collectors.joining(",", "[", "]"))
            + "',{\"validFromPath\":\"validFrom\",\"validToPath\":\"validTo\",\"autoCreateValidTimeIndex\":" + indexed + "()})"
        : "xn:store('db','r'," + rows.stream().map(PeriodSearch::element).collect(Collectors.joining("", "<r>", "</r>"))
            + ",{\"validFromPath\":\"@validFrom\",\"validToPath\":\"@validTo\"})");
    committed();
    for (int i = 0; i < steps; i++) {
      if (COPIES > 0 && json && random.nextInt(COPIES) == 0) {
        backup();
      }
      final int kind = random.nextInt(10);
      if (kind == 0 && json) {
        declare();
      } else if (kind < 4) {
        ask();
      } else {
        change();
        committed();
      }
    }
    for (int i = 0; i < 10; i++) {
      ask();
    }
    awaitBackup();
  }

  private void committed() throws Exception {
    revisions.add(new Revision(List.copyOf(rows), indexed, run("xs:string(sdb:timestamp(" + document() + "))").replace("\"", "")));
  }

  private String document() {
    return json
        ? "jn:doc('db','r')"
        : "xn:doc('db','r')";
  }

  private void declare() throws Exception {
    if (random.nextBoolean() && !aggregated) {
      run("jn:create-projection-index(" + document() + ",'/[]',('/[]/g','/[]/v','/[]/validFrom','/[]/validTo'),"
          + "('long','long','string','string'))");
      run("jn:create-temporal-aggregate-index(" + document() + ",'/[]','g','sum(v)')");
      aggregated = true;
    } else if (!indexed) {
      run("let $d := " + document() + " let $i := jn:create-valid-time-index($d) return sdb:commit($d)");
      indexed = true;
    } else if (random.nextInt(4) == 0) {
      run("let $d := " + document() + " let $i := jn:drop-valid-time-index($d) return sdb:commit($d)");
      indexed = false;
    } else {
      return;
    }
    while (revisions.size() < Integer.parseInt(run("sdb:most-recent-revision(" + document() + ")"))) {
      committed();
    }
  }

  // ------------------------------------------------------------------------------------- the questions

  private void ask() throws Exception {
    final int number = 1 + random.nextInt(revisions.size());
    final Revision old = revisions.get(number - 1);
    final Instant bound = instant(BOUNDS[random.nextInt(BOUNDS.length)]);
    final Instant at = bound.atOffset(ZoneOffset.UTC).getYear() % 9_998 == 1
        ? bound // The instants next to the first and the last one have no text.
        : bound.plusNanos(1_000L * (random.nextInt(3) - 1));
    final String time = "xs:dateTime('" + at + "')";
    final String prefix = json
        ? "jn"
        : "xn";
    same(ids(rows, at, true), idsOf(prefix + ":valid-at('db','r'," + time + ")"));
    same(ids(old.rows, at, false),
        idsOf(prefix + ":open-bitemporal('db','r',xs:dateTime('" + old.time + "')," + time + ")"));
    if (!json) {
      return;
    }
    if (old.indexed) {
      same(ids(old.rows, at, true), idsOf("jn:scan-valid-time-index(jn:doc('db','r'," + number + ")," + time + ")"));
    }
    if (old.rows.stream().allMatch(row -> comparable(row.from) && comparable(row.to))) {
      same(ids(old.rows.stream().filter(row -> row.from != null && row.to != null).toList(), at, true),
          idsOf("for $x in jn:doc('db','r'," + number + ")[] where xs:dateTime($x.validFrom) <= " + time + " and " + time
              + " <= xs:dateTime($x.validTo) return $x"));
    }
    final TreeMap<Integer, long[]> groups = new TreeMap<>();
    for (final Row row : old.rows) {
      if (row.holds(at, false)) {
        final long[] sums = groups.computeIfAbsent(row.group, _ -> new long[2]);
        sums[0] += row.value;
        sums[1]++;
      }
    }
    final String grouped = run("for $x in jn:open-bitemporal('db','r',xs:dateTime('" + old.time + "')," + time
        + ") let $g := $x.g group by $g order by $g return {\"g\":$g,\"s\":sum($x.v),\"c\":count($x)}");
    same(groups.entrySet()
               .stream()
               .map(entry -> "{\"g\":" + entry.getKey() + ",\"s\":" + entry.getValue()[0] + ",\"c\":" + entry.getValue()[1] + '}')
               .collect(Collectors.joining(" ")),
        grouped);
  }

  private static String ids(final List<Row> rows, final Instant at, final boolean endIncluded) {
    return rows.stream()
               .filter(row -> row.holds(at, endIncluded))
               .map(Row::id)
               .sorted()
               .map(String::valueOf)
               .collect(Collectors.joining(" "));
  }

  /** The order of an index is not that of the document, so both sides are sorted. */
  private String idsOf(final String records) throws Exception {
    final String found = run("for $r in (" + records + ") return " + (json
        ? "$r.id"
        : "xs:integer($r/@id)")).strip();
    return found.isEmpty()
        ? ""
        : Arrays.stream(found.split("\\s+"))
                .map(Integer::valueOf)
                .sorted()
                .map(String::valueOf)
                .collect(Collectors.joining(" "));
  }

  private void same(final String expected, final String found) {
    asked++;
    if (!expected.equals(found)) {
      throw new AssertionError("\n expected " + expected + "\n found    " + found);
    }
  }

  // --------------------------------------------------------------------------------------- the changes

  private void change() throws Exception {
    final int at = rows.isEmpty()
        ? -1
        : random.nextInt(rows.size());
    final int kind = at < 0
        ? 0
        : random.nextInt(8);
    if (kind < 2) {
      final Row row = row();
      if (at < 0 || random.nextBoolean()) {
        rows.add(row);
        update(json
            ? "append json " + text(row) + " into $d"
            : "insert nodes " + element(row) + " as last into $d/r");
      } else {
        rows.add(at, row);
        update(json
            ? "insert json " + text(row) + " into $d at position " + at
            : "insert nodes " + element(row) + " before " + path(at));
      }
    } else if (kind == 2) {
      rows.remove(at);
      update(json
          ? "delete json $d[" + at + ']'
          : "delete nodes " + path(at));
    } else if (kind == 3) {
      final Row row = row();
      rows.set(at, row);
      update(json
          ? "replace json value of $d[" + at + "] with " + text(row)
          : "replace node " + path(at) + " with " + element(row));
    } else {
      bound(at, random.nextBoolean());
    }
  }

  /** Sets, adds or takes away one bound of a record. */
  private void bound(final int at, final boolean start) throws Exception {
    final Row row = rows.get(at);
    final String before = start
        ? row.from
        : row.to;
    final String after = random.nextInt(5) == 0
        ? null
        : wanted();
    final String name = start
        ? "validFrom"
        : "validTo";
    if (before == null && after == null) {
      change();
      return;
    }
    rows.set(at, start
        ? new Row(row.id, after, row.to, row.group, row.value)
        : new Row(row.id, row.from, after, row.group, row.value));
    if (json) {
      update(after == null
          ? "delete json $d[" + at + "]." + name
          : before == null
              ? "insert json {\"" + name + "\":" + literal(after) + "} into $d[" + at + ']'
              : "replace json value of $d[" + at + "]." + name + " with " + literal(after));
    } else {
      update(after == null
          ? "delete nodes " + path(at) + "/@" + name
          : before == null
              ? "insert nodes attribute " + name + " {'" + after + "'} into " + path(at)
              : "replace value of node " + path(at) + "/@" + name + " with '" + after + '\'');
    }
  }

  private void update(final String change) throws Exception {
    run("let $d := " + document() + " return " + change.replace(":null", ":jn:null()").replace("with null", "with jn:null()"));
  }

  private static String path(final int at) {
    return "$d/r/node()[?position()=" + (at + 1) + ']';
  }

  private Row row() {
    return new Row(ids++, random.nextInt(6) == 0
        ? null
        : wanted(), random.nextInt(4) == 0
            ? null
            : wanted(), random.nextInt(4), random.nextInt(100));
  }

  private String wanted() {
    final int kind = random.nextInt(40);
    return kind == 0
        ? NO_BOUNDS[random.nextInt(NO_BOUNDS.length)]
        : kind == 1 && json
            ? NULL
            : BOUNDS[random.nextInt(BOUNDS.length)];
  }

  private static String literal(final String bound) {
    return NULL.equals(bound)
        ? NULL
        : '"' + bound + '"';
  }

  private static String text(final Row row) {
    return "{\"id\":" + row.id + (row.from == null
        ? ""
        : ",\"validFrom\":" + literal(row.from)) + (row.to == null
            ? ""
            : ",\"validTo\":" + literal(row.to)) + ",\"g\":" + row.group + ",\"v\":" + row.value + '}';
  }

  private static String element(final Row row) {
    return "<e id=\"" + row.id + '"' + (row.from == null
        ? ""
        : " validFrom=\"" + row.from + '"') + (row.to == null
            ? ""
            : " validTo=\"" + row.to + '"') + "/>";
  }

  private static boolean comparable(final @Nullable String bound) {
    return bound == null || instant(bound) != null;
  }

  private static @Nullable Instant instant(final @Nullable String bound) {
    if (bound == null) {
      return null;
    }
    try {
      return OffsetDateTime.parse(bound).toInstant();
    } catch (final DateTimeException e) {
      return null;
    }
  }

  private String run(final String query) throws Exception {
    queries.add(query);
    if (trace) {
      System.err.println(query);
    }
    final StringWriter text = new StringWriter();
    try (PrintWriter out = new PrintWriter(text)) {
      new Query(chain, query).serialize(context, out);
    }
    return text.toString();
  }
}
