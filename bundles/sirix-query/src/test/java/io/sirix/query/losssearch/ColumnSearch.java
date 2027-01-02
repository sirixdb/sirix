/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.losssearch;

import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.google.gson.JsonStreamParser;
import io.brackit.query.Query;
import io.sirix.access.Databases;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.scan.SirixVectorizedExecutor;
import org.jspecify.annotations.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Filters and aggregates over the records of a {@code LossSearch write} history, whose pages also hold
 * the values as columns. The right answer is worked out here from the records, one by one.
 *
 * <p>
 * Arguments: the directory of {@code LossSearch write} and the seeds, of JSON histories with
 * {@code -Dloss.records=true}. {@code -Dloss.queries} sets the number of queries for each resource.
 */
public final class ColumnSearch {

  private static final String DATABASE = "db";
  private static final List<String> FIELDS = List.of("id", "n", "s", "b", "from", "to");
  /** A value of a kind that is not asked for here. */
  private static final Object OTHER = new Object();

  private record Condition(String text, Predicate<Map<String, Object>> test) {
  }

  private final SirixCompileChain chain;
  private final SirixQueryContext context;
  private final Random random;
  private int queries;
  private int matches;
  private int distinctQueries;

  private ColumnSearch(final SirixCompileChain chain, final SirixQueryContext context, final Random random) {
    this.chain = chain;
    this.context = context;
    this.random = random;
  }

  public static void main(final String[] args) {
    boolean failed = false;
    for (int i = 1; i < args.length; i++) {
      final long seed = Long.parseLong(args[i]);
      final File directory = new File(args[0], "s" + seed);
      try (var store = BasicJsonDBStore.newBuilder().location(directory.toPath()).build();
          var context = SirixQueryContext.createWithJsonStore(store);
          var chain = SirixCompileChain.createWithJsonStore(store);
          var database = Databases.openJsonDatabase(directory.toPath().resolve(DATABASE))) {
        final ColumnSearch search = new ColumnSearch(chain, context, new Random(seed));
        for (final var resource : database.listResources()) {
          final String name = resource.getFileName().toString();
          try (JsonResourceSession session = database.beginResourceSession(name)) {
            search.resource(session, name);
          }
        }
        System.out.println(
            "OK columns histories=1 queries=" + search.queries + " matches=" + search.matches + " distinct="
                + search.distinctQueries + " aggregateScans="
                + SirixVectorizedExecutor.predicatedAggScanCount() + " groupPages="
                + SirixVectorizedExecutor.regionGroupByPagesServed() + " groups="
                + SirixVectorizedExecutor.groupAggServedCount() + " predicateScans="
                + SirixVectorizedExecutor.predicateScanServedCount() + " | seed " + seed);
      } catch (final IOException | RuntimeException e) {
        failed = true;
        final StringWriter trace = new StringWriter();
        e.printStackTrace(new PrintWriter(trace));
        System.out.println("FAILED columns | seed " + seed + '\n' + trace);
      }
    }
    System.exit(failed
        ? 1
        : 0);
  }

  private void resource(final JsonResourceSession session, final String name) throws IOException {
    final int newest = session.getMostRecentRevisionNumber();
    final int count = Integer.getInteger("loss.queries", 40);
    for (int i = 0; newest > 0 && i < count; i += 5) {
      final int revision = 1 + random.nextInt(newest);
      final List<Map<String, Object>> records = records(session, revision);
      for (int k = 0; k < 5 && records != null && !records.isEmpty(); k++) {
        final String source = "jn:doc('" + DATABASE + "','" + name + "'," + revision + ")[]";
        query(records, source);
        distinct(records, source);
      }
    }
  }

  /** The records of a revision, or null when the document is not an array of objects. */
  @Nullable
  private static List<Map<String, Object>> records(final JsonResourceSession session, final int revision) {
    final List<Map<String, Object>> records = new ArrayList<>();
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      reader.moveToDocumentRoot();
      if (!reader.moveToFirstChild() || !reader.isArray() || reader.getName() != null) {
        return null;
      }
      if (!reader.moveToFirstChild()) {
        return records;
      }
      do {
        if (!reader.isObject()) {
          return null;
        }
        final long record = reader.getNodeKey();
        final Map<String, Object> fields = new HashMap<>();
        if (reader.moveToFirstChild()) {
          do {
            fields.putIfAbsent(reader.getName().getLocalName(), value(reader));
          } while (reader.moveToRightSibling());
        }
        records.add(fields);
        reader.moveTo(record);
      } while (reader.moveToRightSibling());
    }
    return records;
  }

  private static Object value(final JsonNodeReadOnlyTrx reader) {
    if (reader.isNumberValue()) {
      final Number number = reader.getNumberValue();
      return number instanceof Integer || number instanceof Long
          ? (Object) number.longValue()
          : OTHER;
    }
    if (reader.isStringValue()) {
      return reader.getValue();
    }
    return reader.isBooleanValue()
        ? (Object) reader.getBooleanValue()
        : OTHER;
  }

  /** The values of a field, or null when they are not all of one kind. */
  @Nullable
  private static List<Object> values(final List<Map<String, Object>> records, final String field) {
    final List<Object> values =
        records.stream().map(record -> record.get(field)).filter(Objects::nonNull).toList();
    return values.stream().map(Object::getClass).distinct().count() == 1 && values.getFirst() != OTHER
        && !values.contains(OTHER)
            ? values
            : null;
  }

  @Nullable
  private Condition condition(final List<Map<String, Object>> records) {
    final String field = FIELDS.get(random.nextInt(FIELDS.size()));
    final List<Object> values = values(records, field);
    if (values == null) {
      return null;
    }
    final Object chosen = values.get(random.nextInt(values.size()));
    if (chosen instanceof Long number) {
      final long bound = random.nextInt(3) == 0 && Math.abs(number) < 1_000_000
          ? number + random.nextInt(3) - 1
          : number;
      if (bound == Long.MIN_VALUE) {
        return null;
      }
      return switch (random.nextInt(5)) {
        case 0 -> new Condition("$r." + field + " eq " + bound, record -> record.get(field) instanceof Long l && l == bound);
        case 1 -> new Condition("$r." + field + " gt " + bound, record -> record.get(field) instanceof Long l && l > bound);
        case 2 -> new Condition("$r." + field + " ge " + bound, record -> record.get(field) instanceof Long l && l >= bound);
        case 3 -> new Condition("$r." + field + " lt " + bound, record -> record.get(field) instanceof Long l && l < bound);
        default -> new Condition("$r." + field + " le " + bound,
            record -> record.get(field) instanceof Long l && l <= bound);
      };
    }
    if (chosen instanceof Boolean) {
      return new Condition("$r." + field, record -> Boolean.TRUE.equals(record.get(field)));
    }
    final String text = (String) chosen;
    // The spelling of literals is not the question here.
    return text.matches("[A-Za-z0-9:. -]{0,60}")
        ? new Condition("$r." + field + " eq \"" + text + '"', record -> text.equals(record.get(field)))
        : null;
  }

  private void query(final List<Map<String, Object>> records, final String source) throws IOException {
    final Condition one = condition(records);
    final Condition two = random.nextInt(3) == 0
        ? condition(records)
        : null;
    if (one == null) {
      return;
    }
    final Predicate<Map<String, Object>> test = two == null
        ? one.test()
        : one.test().and(two.test());
    final String where = " where " + one.text() + (two == null
        ? ""
        : " and " + two.text());
    final List<Map<String, Object>> found = records.stream().filter(test).toList();
    final String number = random.nextBoolean()
        ? "id"
        : "n";
    final boolean numbers = values(records, number) instanceof final List<Object> values && values.getFirst() instanceof Long;
    final List<Long> chosen = numbers
        ? found.stream().map(record -> (Long) record.get(number)).filter(Objects::nonNull).toList()
        : List.of();
    final String rows = "for $r in " + source + where + " return $r";
    switch (random.nextInt(6)) {
      case 0 -> same("count(" + rows + ")", String.valueOf(found.size()));
      case 1 -> {
        if (numbers) {
          same("sum(" + rows + "." + number + ")",
              chosen.stream().map(BigInteger::valueOf).reduce(BigInteger.ZERO, BigInteger::add).toString());
        }
      }
      case 2 -> {
        if (numbers) {
          same("min(" + rows + "." + number + ")", chosen.stream().min(Long::compare).map(String::valueOf).orElse(""));
          same("max(" + rows + "." + number + ")", chosen.stream().max(Long::compare).map(String::valueOf).orElse(""));
        }
      }
      case 3 -> {
        if (numbers) {
          same(rows + "." + number, chosen.stream().map(String::valueOf).collect(Collectors.joining(" ")));
        }
      }
      case 4 -> {
        if (numbers) {
          final TreeMap<Long, Integer> groups = new TreeMap<>();
          records.stream().map(record -> (Long) record.get(number)).filter(Objects::nonNull).forEach(
              value -> groups.merge(value, 1, Integer::sum));
          same("for $r in " + source + " let $g := $r." + number + " where exists($g) group by $g order by $g"
              + " return ($g, count($r))", groups.entrySet()
                                                 .stream()
                                                 .map(group -> group.getKey() + " " + group.getValue())
                                                 .collect(Collectors.joining(" ")));
        }
      }
      default -> {
        if (numbers) {
          // Without a condition, over the whole column.
          same("sum(for $r in " + source + " return $r." + number + ")",
              records.stream()
                     .map(record -> (Long) record.get(number))
                     .filter(Objects::nonNull)
                     .map(BigInteger::valueOf)
                     .reduce(BigInteger.ZERO, BigInteger::add)
                     .toString());
        }
      }
    }
    matches += found.size();
  }

  /** How many values a field has, and how many records each of them has. */
  private void distinct(final List<Map<String, Object>> records, final String source) throws IOException {
    final String field = FIELDS.get(random.nextInt(FIELDS.size()));
    final Map<Object, Integer> expected = new HashMap<>();
    for (final Map<String, Object> record : records) {
      final Object value = record.get(field);
      if (value == null || value == OTHER) {
        return;
      }
      expected.merge(value, 1, Integer::sum);
    }
    distinctQueries++;
    same("count(distinct-values(for $r in " + source + " return $r." + field + "))", String.valueOf(expected.size()));
    final String query = "for $r in " + source + " let $g := $r." + field
        + " group by $g return {\"value\":$g,\"records\":count($r)}";
    final Map<Object, Integer> found = new HashMap<>();
    final JsonStreamParser groups = new JsonStreamParser(answer(query));
    while (groups.hasNext()) {
      final JsonObject group = groups.next().getAsJsonObject();
      final JsonPrimitive value = group.getAsJsonPrimitive("value");
      final Object key;
      if (value.isString()) {
        key = value.getAsString();
      } else if (value.isBoolean()) {
        key = value.getAsBoolean();
      } else {
        key = value.getAsLong();
      }
      if (found.put(key, group.get("records").getAsInt()) != null) {
        throw new IllegalStateException(query + "\n  two groups for " + brief(String.valueOf(key)));
      }
    }
    if (!expected.equals(found)) {
      throw new IllegalStateException(query + "\n  expected " + brief(expected.toString()) + "\n  found    "
          + brief(found.toString()));
    }
  }

  private void same(final String query, final String expected) throws IOException {
    final String found = answer(query);
    if (!expected.equals(found.strip().replaceAll("\\s+", " "))) {
      throw new IllegalStateException(query + "\n  expected " + brief(expected) + "\n  found    " + brief(found));
    }
  }

  private String answer(final String query) throws IOException {
    queries++;
    try (ByteArrayOutputStream bytes = new ByteArrayOutputStream(); PrintStream out = new PrintStream(bytes)) {
      new Query(chain, query).serialize(context, out);
      out.flush();
      return bytes.toString(StandardCharsets.UTF_8);
    } catch (final RuntimeException e) {
      throw new IllegalStateException(query, e);
    }
  }

  private static String brief(final String text) {
    return text.length() > 400
        ? text.substring(0, 400) + "... " + text.length() + " characters"
        : text;
  }
}
