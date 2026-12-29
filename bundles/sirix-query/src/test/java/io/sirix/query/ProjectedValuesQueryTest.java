/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import io.brackit.query.Query;
import io.brackit.query.compiler.translator.SequentialPipelineStrategy;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.scan.SirixVectorizedExecutor;
import io.sirix.spec.Verifies;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.SplittableRandom;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Random records are read by queries exactly as they were given, from the document, by the scan
 * executor and through a projection (TXN-921). The expected answers come from the records alone.
 */
final class ProjectedValuesQueryTest {

  private static final String[] WHOLE = {"0", "-1", "2147483647", "-2147483648", "2147483648", "9007199254740993",
      "9223372036854775807", "-9223372036854775808", "9223372036854775808", "123456789012345678901234567890"};
  private static final String[] REAL = {"0.1", "1e10", "1e23", "3.5E50", "-2.5E-40", "1E60", "12345678901234567.25",
      "4.9E-324", "1.7976931348623157E308", "0.30000000000000004", "1234567.5", "0.000001", "9007199254740993", "7"};
  private static final String[] TEXT = {"", "?", "\\u0000", "\\u0000a", "é", "日本", "😀", "a\\\"\\\\\\n\\u2028", "a",
      "7", "true", "null", "x".repeat(3_000), "é".repeat(700)};

  @TempDir
  Path directory;

  private SplittableRandom random;

  @BeforeEach
  @AfterEach
  void clear() {
    SequentialPipelineStrategy.setVectorizedExecutor(null);
    ProjectionIndexRegistry.clear();
    ProjectionIndexCatalog.clearCache();
  }

  private String number(final String[] edges, final boolean whole) {
    return switch (random.nextInt(4)) {
      case 0 -> edges[random.nextInt(edges.length)];
      case 1 -> Integer.toString(random.nextInt(-100, 100));
      case 2 -> whole
          ? Long.toString(random.nextLong())
          : Double.toString(random.nextDouble() * Math.pow(10, random.nextInt(-30, 30)));
      default -> whole
          ? new BigInteger(70, new Random(random.nextLong())).toString()
          : new BigDecimal(new BigInteger(80, new Random(random.nextLong())), random.nextInt(-5, 40)).toString();
    };
  }

  private String record() {
    final StringBuilder record = new StringBuilder("{");
    if (random.nextInt(20) != 0) {
      record.append("\"w\":").append(number(WHOLE, true)).append(',');
    }
    if (random.nextInt(20) != 0) {
      record.append("\"r\":").append(number(REAL, false)).append(',');
    }
    record.append("\"t\":\"").append(TEXT[random.nextInt(TEXT.length)]).append("\",\"b\":");
    return record.append(random.nextInt(8) == 0
        ? "null"
        : random.nextBoolean()).append('}').toString();
  }

  @ParameterizedTest
  @ValueSource(longs = {1, 2, 3, 4})
  @Verifies("TXN-921")
  void everyFieldIsReadAsGiven(final long seed) throws Exception {
    random = new SplittableRandom(seed);
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < 1_500; i++) {
      json.append(i == 0
          ? ""
          : ",").append(record());
    }
    final JsonArray records = JsonParser.parseString(json.append(']').toString()).getAsJsonArray();
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, "jn:store('db','r','" + json + "')").evaluate(context);
      check(chain, context, records, "document");
      executor(store, chain, context, records, "executor");
      new Query(chain, "let $doc := jn:doc('db','r') let $made := jn:create-projection-index($doc, '/[]', "
          + "('/[]/w','/[]/r','/[]/t','/[]/b'), ('long','double','string','boolean')) return sdb:commit($doc)").evaluate(
              context);
      check(chain, context, records, "projection");
      executor(store, chain, context, records, "executor and projection");
    }
  }

  private static void executor(final BasicJsonDBStore store, final SirixCompileChain chain,
      final SirixQueryContext context, final JsonArray records, final String how) throws Exception {
    try (final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession("r")) {
      final SirixVectorizedExecutor executor =
          new SirixVectorizedExecutor(session, session.getMostRecentRevisionNumber(), 2);
      SequentialPipelineStrategy.setVectorizedExecutor(executor);
      try {
        check(chain, context, records, how);
      } finally {
        SequentialPipelineStrategy.setVectorizedExecutor(null);
        executor.close();
      }
    }
  }

  private static void check(final SirixCompileChain chain, final SirixQueryContext context, final JsonArray records,
      final String how) {
    final String all = "for $r in jn:doc('db','r')[] ";
    for (final String field : List.of("w", "r", "t", "b")) {
      final List<String> given = new ArrayList<>();
      final List<String> equal = new ArrayList<>();
      final String wanted = switch (field) {
        case "t" -> "\"é\"";
        case "b" -> "true";
        default -> "7";
      };
      for (final JsonElement record : records) {
        final JsonElement value = record.getAsJsonObject().get(field);
        if (value != null) {
          given.add(text(value));
          if (text(value).equals(text(JsonParser.parseString(wanted)))) {
            equal.add(text(value));
          }
        }
      }
      final String literal = wanted.equals("true")
          ? "true()"
          : wanted;
      same(given, answer(chain, context, "[" + all + "return $r." + field + "]"), how + " " + field);
      same(equal,
          answer(chain, context, "[" + all + "where $r." + field + " eq " + literal + " return $r." + field + "]"),
          how + " " + field + " = " + wanted);
    }
    final List<String> rows = new ArrayList<>();
    records.forEach(record -> rows.add(text(record)));
    same(rows, answer(chain, context, "[" + all + "return $r]"), how);
    final List<String> pairs = new ArrayList<>();
    for (final JsonElement record : records) {
      pairs.add(text(record.getAsJsonObject().get("t")) + text(record.getAsJsonObject().get("b")));
    }
    final List<String> read = new ArrayList<>();
    for (final JsonElement pair : parse(chain, context, "[" + all + "return {\"t\":$r.t,\"b\":$r.b}]")) {
      read.add(text(pair.getAsJsonObject().get("t")) + text(pair.getAsJsonObject().get("b")));
    }
    same(pairs, read, how);
  }

  private static void same(final List<String> expected, final List<String> actual, final String how) {
    for (int i = 0; i < Math.min(expected.size(), actual.size()); i++) {
      assertEquals(expected.get(i), actual.get(i), how + " " + i);
    }
    assertEquals(expected.size(), actual.size(), how);
  }

  private static List<String> answer(final SirixCompileChain chain, final SirixQueryContext context,
      final String query) {
    final List<String> values = new ArrayList<>();
    parse(chain, context, query).forEach(value -> values.add(text(value)));
    return values;
  }

  private static JsonArray parse(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    new Query(chain, query).serialize(context, new PrintStream(out, true, StandardCharsets.UTF_8));
    return JsonParser.parseString(out.toString(StandardCharsets.UTF_8)).getAsJsonArray();
  }

  /** Two values have one text exactly if they are the same value. */
  private static String text(final JsonElement value) {
    if (value.isJsonObject()) {
      final StringBuilder text = new StringBuilder("{");
      value.getAsJsonObject().asMap().forEach((name, member) -> text.append(name).append(':').append(text(member)));
      return text.append('}').toString();
    }
    return value.isJsonPrimitive() && value.getAsJsonPrimitive().isNumber()
        ? new BigDecimal(value.getAsString()).stripTrailingZeros().toString()
        : value.toString();
  }
}
