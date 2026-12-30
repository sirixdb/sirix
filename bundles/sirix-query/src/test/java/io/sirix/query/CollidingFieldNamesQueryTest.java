/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.brackit.query.Query;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.brackit.query.compiler.translator.SequentialPipelineStrategy;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.util.ExprUtil;
import io.sirix.JsonTestHelper;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.scan.SirixVectorizedExecutor;
import io.sirix.spec.Verifies;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * A query reads the field it names (TXN-921, clause 4), with and without the scan executor and a
 * projection, when another field has the same hash or a name that looks like a path.
 */
final class CollidingFieldNamesQueryTest {

  private static final int RECORDS = 3_000;

  @BeforeEach
  @AfterEach
  void clear() {
    SequentialPipelineStrategy.setVectorizedExecutor(null);
    ProjectionIndexRegistry.clear();
    ProjectionIndexCatalog.clearCache();
    JsonTestHelper.deleteEverything();
  }

  /** The first field is stored first, so it owns the key that is the hash both have. */
  @ParameterizedTest
  @CsvSource({"Aa,BB,false", "BB,Aa,false", "AaBB,BBAa,false", "Aa,BB,true", "BB,Aa,true", "?,'',false", "a/b,a,false"})
  @Verifies("TXN-921")
  void eachQueryReadsItsOwnField(final String first, final String second, final boolean projection) {
    final StringBuilder json = new StringBuilder("[");
    long firstSum = 0;
    long secondSum = 0;
    int firstAbove = 0;
    int secondAbove = 0;
    for (int i = 0; i < RECORDS; i++) {
      final int a = i % 7;
      final int b = 100 + i % 11;
      json.append(i == 0
          ? ""
          : ",")
          .append("{\"")
          .append(first)
          .append("\":")
          .append(a)
          .append(",\"")
          .append(second)
          .append("\":")
          .append(b)
          .append('}');
      firstSum += a;
      secondSum += b;
      firstAbove += a > 3
          ? 1
          : 0;
      secondAbove += b > 105
          ? 1
          : 0;
    }
    final Map<String, String> answers = new LinkedHashMap<>();
    final String records = "for $r in jn:doc('json-path1','names.jn')[] ";
    answers.put("sum(" + records + "return $r.\"" + first + "\")", Long.toString(firstSum));
    answers.put("sum(" + records + "return $r.\"" + second + "\")", Long.toString(secondSum));
    answers.put("count(" + records + "where $r.\"" + first + "\" gt 3 return $r)", Integer.toString(firstAbove));
    answers.put("count(" + records + "where $r.\"" + second + "\" gt 105 return $r)", Integer.toString(secondAbove));
    answers.put("max(" + records + "return $r.\"" + first + "\")", "6");
    answers.put("min(" + records + "return $r.\"" + second + "\")", "100");

    try (
        final BasicJsonDBStore store =
            BasicJsonDBStore.newBuilder().location(JsonTestHelper.PATHS.PATH1.getFile().getParent()).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, "jn:store('json-path1','names.jn','" + json.append(']') + "')").evaluate(context);
      if (projection) {
        new Query(chain, "let $doc := jn:doc('json-path1','names.jn') let $made := jn:create-projection-index($doc, "
            + "'/[]', ('/[]/" + first + "', '/[]/" + second + "'), ('long', 'long')) return sdb:commit($doc)").evaluate(
                context);
      }
      check(chain, context, answers);
      final JsonDBCollection collection = store.lookup("json-path1");
      try (final JsonResourceSession session = collection.getDatabase().beginResourceSession("names.jn")) {
        final SirixVectorizedExecutor executor =
            new SirixVectorizedExecutor(session, session.getMostRecentRevisionNumber(), 2);
        SequentialPipelineStrategy.setVectorizedExecutor(executor);
        try {
          check(chain, context, answers);
          final String[] source = {"[]"};
          checkScans(executor, source, first, firstSum, firstAbove, 3, 7);
          checkScans(executor, source, second, secondSum, secondAbove, 105, 11);
        } finally {
          SequentialPipelineStrategy.setVectorizedExecutor(null);
          executor.close();
        }
      }
    }
  }

  /** The projection has the names of both fields, and the records of another array. */
  @ParameterizedTest
  @CsvSource({"Aa,BB", "BB,Aa"})
  @Verifies("TXN-921")
  void aProjectionOfOtherRecordsLeavesEachFieldItsOwnValues(final String first, final String second) {
    final StringBuilder indexed = new StringBuilder();
    final StringBuilder asked = new StringBuilder();
    long firstSum = 0;
    long secondSum = 0;
    int firstAbove = 0;
    int secondAbove = 0;
    for (int i = 0; i < RECORDS; i++) {
      final String separator = i == 0
          ? ""
          : ",";
      final int a = i % 7;
      final int b = 100 + i % 11;
      indexed.append(separator).append(object(first, 1_000 + i, second, 9_000 + i));
      asked.append(separator).append(object(first, a, second, b));
      firstSum += a;
      secondSum += b;
      firstAbove += a > 3
          ? 1
          : 0;
      secondAbove += b > 105
          ? 1
          : 0;
    }
    try (
        final BasicJsonDBStore store =
            BasicJsonDBStore.newBuilder().location(JsonTestHelper.PATHS.PATH1.getFile().getParent()).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain,
          "jn:store('json-path1','names.jn','{\"indexed\":[" + indexed + "],\"asked\":[" + asked + "]}')").evaluate(
              context);
      new Query(chain,
          "let $doc := jn:doc('json-path1','names.jn') let $made := jn:create-projection-index($doc, "
              + "'/indexed/[]', ('/indexed/[]/" + first + "', '/indexed/[]/" + second
              + "'), ('long', 'long')) return sdb:commit($doc)").evaluate(context);
      try (final JsonResourceSession session =
          store.lookup("json-path1").getDatabase().beginResourceSession("names.jn")) {
        final SirixVectorizedExecutor executor =
            new SirixVectorizedExecutor(session, session.getMostRecentRevisionNumber(), 2);
        try {
          final String[] records = {"asked", "[]"};
          checkScans(executor, records, first, firstSum, firstAbove, 3, 7);
          checkScans(executor, records, second, secondSum, secondAbove, 105, 11);
        } finally {
          executor.close();
        }
      }
    }
  }

  private static String object(final String first, final int a, final String second, final int b) {
    return "{\"" + first + "\":" + a + ",\"" + second + "\":" + b + "}";
  }

  /** The scans a query is given to when its plan has the shape for one. */
  private static void checkScans(final SirixVectorizedExecutor executor, final String[] records, final String field,
      final long sum, final int above, final long bound, final int distinct) {
    assertEquals(Long.toString(sum), text(executor.executeAggregate(null, records, "sum", field)), field);
    assertEquals(Integer.toString(above),
        text(executor.executePredicateCount(null, records, new PredicateNode.NumCmp(field, "gt", bound))), field);
    assertEquals(Integer.toString(distinct), text(executor.executeCountDistinct(null, records, field)), field);
  }

  private static String text(final Sequence value) {
    return ((Atomic) ExprUtil.asItem(value)).stringValue();
  }

  private static void check(final SirixCompileChain chain, final SirixQueryContext context,
      final Map<String, String> answers) {
    for (final Map.Entry<String, String> answer : answers.entrySet()) {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      new Query(chain, answer.getKey()).serialize(context, new PrintStream(out, true, StandardCharsets.UTF_8));
      assertEquals(answer.getValue(), out.toString(StandardCharsets.UTF_8).strip(), answer.getKey());
    }
  }
}
