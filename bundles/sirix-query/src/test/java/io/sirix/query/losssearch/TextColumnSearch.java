/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.losssearch;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.google.gson.JsonStreamParser;
import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.io.StorageType;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.scan.SirixVectorizedExecutor;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.LongSummaryStatistics;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Groups, distinct values, filters and orders over texts that the pages also hold as columns, with and
 * without a symbol table, in every revision of a random history. All records have the same fields, which
 * is what the readers of columns ask for. The right answer is worked out here from the values that were
 * written, not from the store.
 *
 * <p>
 * Arguments: a directory and the seeds.
 */
public final class TextColumnSearch {

  private static final String DATABASE = "db";
  private static final List<String> TEXTS = List.of("city", "note");
  private static final String[] WORDS = {"customer", "order", "shipment", "delivered", "warehouse", "https://www.",
      ".example/", "invoice", "the", "of", "and", "number", "street", "reference-", "pending", "é", "€", "0000"};

  /** A record: the texts {@code city} and {@code note}, the number {@code n} and the key of its object. */
  private record Row(String city, String note, long n, long key) {

    String text(final String field) {
      return field.equals("city")
          ? city
          : note;
    }
  }

  private final File directory;
  private final Random random;
  /** Without a projection index, the answers come from the columns of the record pages. */
  private final boolean indexed;
  private final List<String> pool = new ArrayList<>();
  private final List<List<Row>> revisions = new ArrayList<>();
  private final String settings;
  private List<Row> rows = new ArrayList<>();
  private int queries;
  private int edits;
  private int projections;

  private TextColumnSearch(final File directory, final long seed) throws IOException {
    this.directory = directory;
    // The first numbers of seeds next to each other are alike, so the seed is spread first.
    random = new Random(seed * 0x9E3779B97F4A7C15L);
    indexed = random.nextBoolean();
    final boolean compressed = random.nextInt(4) > 0;
    final VersioningType versioning = VersioningType.values()[random.nextInt(VersioningType.values().length)];
    final int window = List.of(1, 2, 3, 8, 32).get(random.nextInt(5));
    final StorageType storage = random.nextInt(3) == 0
        ? StorageType.MEMORY_MAPPED
        : StorageType.FILE_CHANNEL;
    settings = versioning + "/" + window + " " + storage + " fsst " + compressed;
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.toPath().resolve(DATABASE)));
    try (Database<JsonResourceSession> database = open()) {
      database.createResource(ResourceConfiguration.newBuilder("r")
                                                   .storageType(storage)
                                                   .stringCompressionType(compressed
                                                       ? StringCompressionType.FSST
                                                       : StringCompressionType.NONE)
                                                   .buildPathSummary(true)
                                                   .hashType(HashType.NONE)
                                                   .storeNodeHistory(false)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(window)
                                                   .build());
    }
    final int texts = 1 + random.nextInt(random.nextBoolean()
        ? 5
        : 80);
    for (int i = 0; i < texts; i++) {
      pool.add(newText());
    }
  }

  public static void main(final String[] args) throws IOException {
    boolean failed = false;
    for (int i = 1; i < args.length; i++) {
      final long seed = Long.parseLong(args[i]);
      final File directory = new File(args[0], "t" + seed);
      final TextColumnSearch search = new TextColumnSearch(directory, seed);
      try {
        search.run();
        System.out.println("OK textqueries histories=1 commits=" + search.revisions.size() + " edits=" + search.edits
            + " queries=" + search.queries + " projections=" + search.projections + " pagesGrouped="
            + SirixVectorizedExecutor.regionGroupByPagesServed() + " groupsServed="
            + SirixVectorizedExecutor.groupAggServedCount() + " distinctServed="
            + SirixVectorizedExecutor.projectionCountDistinctServedCount() + " predicatesServed="
            + SirixVectorizedExecutor.predicateScanServedCount() + " | seed " + seed + ' ' + search.settings);
        delete(directory);
      } catch (final IOException | RuntimeException | AssertionError e) {
        failed = true;
        final StringWriter trace = new StringWriter();
        e.printStackTrace(new PrintWriter(trace));
        System.out.println("FAILED textqueries | seed " + seed + ' ' + search.settings + " revisions "
            + search.revisions.size() + '\n' + trace);
      }
    }
    System.exit(failed
        ? 1
        : 0);
  }

  private static void delete(final File directory) throws IOException {
    try (Stream<java.nio.file.Path> files = Files.walk(directory.toPath())) {
      for (final java.nio.file.Path file : files.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(file);
      }
    }
  }

  private Database<JsonResourceSession> open() {
    return Databases.openJsonDatabase(directory.toPath().resolve(DATABASE));
  }

  private void run() throws IOException {
    final int rounds = 2 + random.nextInt(4);
    for (int round = 0; round < rounds; round++) {
      try (Database<JsonResourceSession> database = open();
          JsonResourceSession session = database.beginResourceSession("r");
          JsonNodeTrx trx = session.beginNodeTrx()) {
        if (round == 0) {
          load(trx);
          commit(trx);
        }
        for (int commits = random.nextInt(8); commits >= 0; commits--) {
          if (random.nextInt(12) == 0) {
            final int revision = 1 + random.nextInt(revisions.size());
            trx.revertTo(revision);
            rows = new ArrayList<>(revisions.get(revision - 1));
          }
          if (indexed && projections == 0 && random.nextInt(4) == 0) {
            index(session, trx);
          }
          for (int count = random.nextInt(30); count >= 0; count--) {
            edit(trx);
          }
          commit(trx);
        }
      }
      if (random.nextBoolean()) {
        Databases.clearGlobalCaches();
      }
      ask(20);
    }
  }

  private void load(final JsonNodeTrx trx) {
    final int size = 1 + random.nextInt(random.nextInt(3) == 0
        ? 20
        : 4_000);
    for (int i = 0; i < size; i++) {
      rows.add(newRow());
    }
    final String json = rows.stream().map(TextColumnSearch::json).collect(Collectors.joining(",", "[", "]"));
    if (random.nextBoolean()) {
      ParallelBulkJsonImporter.assemble(trx, new StringReader(json), 50 + random.nextInt(20_000), 1 + random.nextInt(4));
    } else {
      trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
    }
  }

  private void commit(final JsonNodeTrx trx) {
    trx.commit();
    final List<Row> keyed = new ArrayList<>(rows.size());
    trx.moveToDocumentRoot();
    trx.moveToFirstChild();
    boolean more = trx.moveToFirstChild();
    for (final Row row : rows) {
      if (!more) {
        throw new IllegalStateException("only " + keyed.size() + " records, not " + rows.size());
      }
      keyed.add(new Row(row.city(), row.note(), row.n(), trx.getNodeKey()));
      more = trx.moveToRightSibling();
    }
    if (more) {
      throw new IllegalStateException("more than " + rows.size() + " records");
    }
    rows = keyed;
    revisions.add(List.copyOf(keyed));
  }

  private void index(final JsonResourceSession session, final JsonNodeTrx trx) {
    final List<Path<QNm>> paths = Stream.of("city", "note", "n").map(field -> path("/[]/" + field)).toList();
    final IndexDef index = IndexDefs.createProjectionIdxDef(path("/[]"), paths, List.of(Type.STR, Type.STR, Type.LON),
        projections++, IndexDef.DbType.JSON);
    session.getWtxIndexController(trx.getRevisionNumber()).createIndexes(Set.of(index), trx);
  }

  private static Path<QNm> path(final String text) {
    return Path.parse(text, PathParser.Type.JSON);
  }

  private void edit(final JsonNodeTrx trx) {
    edits++;
    final int kind = random.nextInt(12);
    final int which = random.nextInt(rows.size());
    final Row row = rows.get(which);
    if (kind == 0 || row.key() < 0) {
      final Row added = newRow();
      trx.moveToDocumentRoot();
      trx.moveToFirstChild();
      if (kind < 6) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json(added)), JsonNodeTrx.Commit.NO);
        rows.addFirst(new Row(added.city(), added.note(), added.n(), -1));
      } else {
        trx.insertSubtreeAsLastChild(JsonShredder.createStringReader(json(added)), JsonNodeTrx.Commit.NO);
        rows.add(new Row(added.city(), added.note(), added.n(), -1));
      }
      return;
    }
    if (kind == 1 && rows.size() > 1) {
      trx.moveTo(row.key());
      trx.remove();
      rows.remove(which);
      return;
    }
    final String field = kind < 7
        ? "city"
        : kind < 10
            ? "note"
            : "n";
    trx.moveTo(row.key());
    trx.moveToFirstChild();
    while (!field.equals(trx.getName().getLocalName())) {
      if (!trx.moveToRightSibling()) {
        throw new IllegalStateException("record " + row + " has no field " + field);
      }
    }
    if (field.equals("n")) {
      final long number = random.nextInt(50);
      trx.setNumberValue(number);
      rows.set(which, new Row(row.city(), row.note(), number, row.key()));
      return;
    }
    final String text = text();
    if (kind == 2) {
      trx.replaceObjectRecordValue(new StringValue(text));
    } else {
      trx.setStringValue(text);
    }
    rows.set(which, field.equals("city")
        ? new Row(text, row.note(), row.n(), row.key())
        : new Row(row.city(), text, row.n(), row.key()));
  }

  // -------------------------------------------------------------------------------------- values

  private Row newRow() {
    return new Row(text(), text(), random.nextInt(50), -1);
  }

  private static String json(final Row row) {
    return "{\"city\":" + new JsonPrimitive(row.city()) + ",\"note\":" + new JsonPrimitive(row.note()) + ",\"n\":"
        + row.n() + '}';
  }

  private String text() {
    if (random.nextInt(15) == 0) {
      return newText();
    }
    return pool.get(random.nextInt(pool.size()));
  }

  private String newText() {
    final int words = random.nextInt(random.nextInt(4) == 0
        ? 2
        : 14);
    final StringBuilder text = new StringBuilder();
    for (int i = 0; i < words; i++) {
      text.append(WORDS[random.nextInt(WORDS.length)]).append(' ');
    }
    if (random.nextInt(25) == 0) {
      // The bytes that stand in front of a stored text say whether it is compressed.
      text.insert(0, (char) random.nextInt(3));
    }
    return text.append(random.nextInt(500)).toString();
  }

  // ------------------------------------------------------------------------------------- reading

  private void ask(final int count) throws IOException {
    try (var store = BasicJsonDBStore.newBuilder().location(directory.toPath()).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      final Function<String, String> answers = query -> {
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream(); PrintStream out = new PrintStream(bytes)) {
          new Query(chain, query).serialize(context, out);
          out.flush();
          return bytes.toString(StandardCharsets.UTF_8);
        } catch (final IOException | RuntimeException e) {
          throw new IllegalStateException(query, e);
        }
      };
      for (int i = 0; i < count; i++) {
        final boolean newest = random.nextInt(3) == 0;
        final int revision = newest
            ? revisions.size()
            : 1 + random.nextInt(revisions.size());
        ask(answers, revisions.get(revision - 1), "jn:doc('" + DATABASE + "','r'" + (newest
            ? ""
            : "," + revision) + ")[]");
      }
    }
  }

  private void ask(final Function<String, String> answers, final List<Row> records, final String source) {
    final String field = TEXTS.get(random.nextInt(2));
    final String value = " $r." + field;
    final String each = "for $r in " + source;
    final String grouped = each + " let $g :=" + value + " group by $g return {\"g\":$g,";
    final Map<String, LongSummaryStatistics> groups = records.stream().collect(
        Collectors.groupingBy(row -> row.text(field), Collectors.summarizingLong(Row::n)));
    switch (random.nextInt(13)) {
      case 12 -> groups(answers, grouped + "\"v\":count($r)}", groups, LongSummaryStatistics::getCount);
      case 0 -> same(answers, "count(distinct-values(" + each + " return" + value + "))", groups.size());
      // With these names, and only with them, the store groups from the columns of the record pages.
      case 1 -> groups(answers, each + " let $g :=" + value + " group by $g return {\"" + field
          + "\":$g,\"count\":count($r)}", groups, LongSummaryStatistics::getCount);
      case 2 -> groups(answers, grouped + "\"v\":sum($r.n)}", groups, LongSummaryStatistics::getSum);
      case 3 -> groups(answers, grouped + "\"v\":max($r.n)}", groups, LongSummaryStatistics::getMax);
      case 4 -> {
        final Map<Long, Long> numbers = records.stream().collect(
            Collectors.groupingBy(Row::n, Collectors.mapping(row -> row.text(field),
                Collectors.collectingAndThen(Collectors.toSet(), set -> (long) set.size()))));
        groups(answers, each + " let $g := $r.n group by $g return {\"g\":$g,\"v\":count(distinct-values(" + value
            + "))}", numbers, Function.identity());
      }
      case 5, 6 -> filter(answers, records, field, each + " where" + value);
      case 7 -> same(answers, each + " where $r.n eq 7 return" + value,
          records.stream().filter(row -> row.n() == 7).map(row -> row.text(field)).toList());
      case 8 -> {
        same(answers, "min(" + each + " return" + value + ")",
            records.stream().map(row -> row.text(field)).min(String::compareTo).orElseThrow());
        same(answers, "max(" + each + " return" + value + ")",
            records.stream().map(row -> row.text(field)).max(String::compareTo).orElseThrow());
      }
      case 9 -> same(answers, each + " order by" + value + ", $r.n return $r.n", records.stream().sorted(
          Comparator.<Row, String>comparing(row -> row.text(field)).thenComparing(Row::n)).map(Row::n).toList());
      case 10 -> same(answers, "sum(" + each + " return string-length(" + value + "))",
          records.stream().mapToLong(row -> row.text(field).length()).sum());
      default -> {
        final Map<String, Long> pairs = records.stream().collect(
            Collectors.groupingBy(row -> row.city() + '|' + row.note(), Collectors.counting()));
        groups(answers, each + " let $a := $r.city, $b := $r.note group by $a, $b return {\"g\":concat($a,\"|\",$b),"
            + "\"v\":count($r)}", pairs, Function.identity());
      }
    }
  }

  private void filter(final Function<String, String> answers, final List<Row> records, final String field,
      final String start) {
    final String text = random.nextInt(8) == 0
        ? newText()
        : records.get(random.nextInt(records.size())).text(field);
    if (text.chars().anyMatch(c -> c < ' ')) {
      return; // The spelling of literals is not the question here.
    }
    final String part = text.substring(0, random.nextInt(text.length() + 1));
    final String condition;
    final Predicate<String> test;
    switch (random.nextInt(6)) {
      case 0 -> {
        condition = " ne \"" + text + '"';
        test = found -> !found.equals(text);
      }
      case 1 -> {
        condition = " lt \"" + text + '"';
        test = found -> found.compareTo(text) < 0;
      }
      case 2 -> {
        condition = " ge \"" + text + '"';
        test = found -> found.compareTo(text) >= 0;
      }
      case 3 -> {
        final String end = text.substring(part.length());
        final String from = start.substring(0, start.lastIndexOf(" where"));
        final List<Row> chosen = records.stream().filter(row -> row.text(field).contains(end)).toList();
        same(answers, "count(" + from + " where contains($r." + field + ",\"" + end + "\") return $r)", chosen.size());
        same(answers, "sum(" + from + " where starts-with($r." + field + ",\"" + part + "\") return $r.n)",
            records.stream().filter(row -> row.text(field).startsWith(part)).mapToLong(Row::n).sum());
        return;
      }
      default -> {
        condition = " eq \"" + text + '"';
        test = found -> found.equals(text);
      }
    }
    final List<Row> chosen = records.stream().filter(row -> test.test(row.text(field))).toList();
    same(answers, "count(" + start + condition + " return $r)", chosen.size());
    same(answers, "sum(" + start + condition + " return $r.n)", chosen.stream().mapToLong(Row::n).sum());
    same(answers, start + condition + " return $r.n", chosen.stream().map(Row::n).toList());
  }

  private <K, V> void groups(final Function<String, String> answers, final String query, final Map<K, V> expected,
      final Function<V, Long> value) {
    queries++;
    final Map<String, Long> right = new HashMap<>();
    expected.forEach((key, group) -> right.put(String.valueOf(key), value.apply(group)));
    final Map<String, Long> found = new HashMap<>();
    final JsonStreamParser stream = new JsonStreamParser(answers.apply(query));
    while (stream.hasNext()) {
      final JsonObject group = stream.next().getAsJsonObject();
      final String[] members = group.keySet().toArray(String[]::new);
      final String key = group.get(members[0]).getAsString();
      if (found.put(key, group.get(members[1]).getAsLong()) != null) {
        throw new IllegalStateException(query + "\n  two groups for " + brief(key));
      }
    }
    if (!right.equals(found)) {
      final Map<String, Long> missing = new HashMap<>(right);
      missing.entrySet().removeAll(found.entrySet());
      final Map<String, Long> wrong = new HashMap<>(found);
      wrong.entrySet().removeAll(right.entrySet());
      throw new IllegalStateException(query + "\n  not there " + brief(missing.toString()) + "\n  wrong     "
          + brief(wrong.toString()));
    }
  }

  private void same(final Function<String, String> answers, final String query, final Object expected) {
    queries++;
    final List<String> right = new ArrayList<>();
    if (expected instanceof final Collection<?> list) {
      list.forEach(value -> right.add(String.valueOf(value)));
    } else {
      right.add(String.valueOf(expected));
    }
    final List<String> found = new ArrayList<>();
    final String answer = answers.apply(query);
    final JsonStreamParser stream = new JsonStreamParser(answer);
    while (!answer.isBlank() && stream.hasNext()) {
      final JsonElement value = stream.next();
      found.add(value.getAsString());
    }
    if (!right.equals(found)) {
      throw new IllegalStateException(query + "\n  expected " + right.size() + ' ' + brief(right.toString())
          + "\n  found    " + found.size() + ' ' + brief(found.toString()));
    }
  }

  private static String brief(final String text) {
    return text.length() > 400
        ? text.substring(0, 400) + "... " + text.length() + " characters"
        : text;
  }
}
