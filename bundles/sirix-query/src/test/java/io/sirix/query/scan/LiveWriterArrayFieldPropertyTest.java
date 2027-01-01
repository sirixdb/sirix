/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Int64;
import io.brackit.query.compiler.translator.SequentialPipelineStrategy;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.brackit.query.jdm.Item;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonItemFactory;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.ShrinkingMode;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-914 on a live writer: whatever its uncommitted records hold under a field that a projection
 * covers, each query answers what the interpreter answers over the same transaction, or fails with
 * the interpreter's error.
 */
@Isolated
@Verifies("TXN-914")
final class LiveWriterArrayFieldPropertyTest {

  private static final String DATABASE = "live-arrays";
  private static final String RESOURCE = "records";

  /** The revision that holds the first records and their projection. */
  private static final int FIRST_INDEXED_REVISION = 2;

  private static final String THREE = "$r.a gt 0 and $r.b lt 5 and $r.d eq \"x\"";

  /** Queries over the records {@code SRC}: no, one and three comparisons for each kind of answer. */
  private static final String[] QUERIES = {"count(SRC)", "count(for $r in SRC return $r)",
      "count(for $r in SRC return $r.a)", "count(for $r in SRC return $r.d)", "min(for $r in SRC return $r.d)",
      "count(distinct-values(for $r in SRC return $r.d))", "count(for $r in SRC where $r.b return $r)",
      "count(distinct-values(for $r in SRC where $r.a eq 1 return $r.d))",
      "count(for $r in SRC where some $x in $r.a[] satisfies $x eq 1 return $r)",
      "count(for $r in SRC where contains($r.d, \"x\") return $r)", "sum(for $r in SRC return $r.a)",
      "min(for $r in SRC return $r.a)", "max(for $r in SRC return $r.a)", "avg(for $r in SRC return $r.b)",
      "sum(for $r in SRC return $r.b)", "count(for $r in SRC where $r.a eq 1 return $r)",
      "count(for $r in SRC where $r.a gt 1 return $r)", "count(for $r in SRC where $r.d eq \"x\" return $r)",
      "count(for $r in SRC where not($r.a eq 1) return $r)",
      "count(for $r in SRC where $r.a eq 1 or $r.a eq 2 return $r)",
      "count(for $r in SRC where $r.a eq 1 or $r.d eq \"y\" return $r)",
      "count(for $r in SRC where " + THREE + " return $r)", "sum(for $r in SRC where $r.a eq 1 return $r.b)",
      "sum(for $r in SRC where $r.d eq \"x\" return $r.b)", "min(for $r in SRC where $r.a ge 1 return $r.b)",
      "sum(for $r in SRC where " + THREE + " return $r.b)", "sum(for $r in SRC return $r.a * $r.b)",
      "sum(for $r in SRC where $r.a eq 1 return $r.a * $r.b)", "sum(for $r in SRC where " + THREE + " return $r.a + 1)",
      "count(for $r in SRC let $d := $r.d group by $d return $d)",
      "for $r in SRC let $d := $r.d group by $d return {\"d\":$d,\"count\":count($r)}",
      "for $r in SRC let $a := $r.a group by $a return {\"a\":$a,\"count\":count($r)}",
      "for $r in SRC let $a := $r.a, $d := $r.d group by $a, $d return {\"a\":$a,\"d\":$d,\"count\":count($r)}",
      "for $r in SRC where $r.a eq 1 let $d := $r.d group by $d return {\"d\":$d,\"count\":count($r)}",
      "for $r in SRC let $d := $r.d group by $d let $c := count($r), $s := sum($r.b) order by $d "
          + "return {\"d\":$d,\"c\":$c,\"s\":$s}",
      "for $r in SRC where $r.a gt 0 let $d := $r.d group by $d let $c := count($r), $s := sum($r.b) order by $d "
          + "return {\"d\":$d,\"c\":$c,\"s\":$s}",
      "for $r in SRC where " + THREE + " let $d := $r.d group by $d let $c := count($r), $s := sum($r.b) order by $d "
          + "return {\"d\":$d,\"c\":$c,\"s\":$s}",
      "for $r in SRC return $r.a", "for $r in SRC where $r.a eq 1 return $r.b",
      "for $r in SRC where " + THREE + " return $r.b", "for $r in SRC where $r.a gt 0 return {\"b\":$r.b,\"d\":$r.d}",
      "for $r in SRC order by $r.a return $r.b", "for $r in SRC where $r.a gt 0 order by $r.b return $r.b",
      "subsequence(for $r in SRC where " + THREE + " order by $r.b descending return $r.d, 1, 2)"};

  /** What a field may hold. The first ones are scalars that the projection represents. */
  private static final String[] VALUES = {"1", "2", "0", "4", "\"x\"", "\"y\"", "null", "true", "2.5", "[]", "[1]",
      "[\"x\"]", "[1,2,[3]]", "[[1]]", "[1,\"x\"]", "{\"a\":1}", "{\"a\":[1]}"};
  private static final int FIRST_STRING = 4;
  private static final int FIRST_ARRAY = 9;

  /** Where the records are. The second document has records of the same shape elsewhere, too. */
  private enum Source {
    ROOT("$doc[]", "", "RECORDS"), NAMED("$doc.recs[]", "/recs", "{\"recs\":RECORDS,\"other\":[{\"a\":50,\"b\":60}]}");

    private final String expression;
    private final String path;
    private final String document;

    Source(final String expression, final String path, final String document) {
      this.expression = expression;
      this.path = path;
      this.document = document;
    }
  }

  @Example
  void theProjectionAnswersALiveWriterWhoseFieldsHoldScalars() throws Exception {
    for (final Source source : Source.values()) {
      try (Writer writer = new Writer(source)) {
        writer.insert("{\"a\":4,\"b\":2,\"d\":\"y\"}");
        final long aggregates = SirixVectorizedExecutor.projectionAggregatesServed();
        final long groups = SirixVectorizedExecutor.groupAggServedCount();
        writer.compare();
        assertTrue(SirixVectorizedExecutor.projectionAggregatesServed() > aggregates, source + " aggregates");
        assertTrue(SirixVectorizedExecutor.groupAggServedCount() > groups, source + " groups");
      }
    }
  }

  /** A bound writer must not change the standard count of a single item. */
  void anOrdinaryCountOnALiveWriterReturnsOne() throws Exception {
    try (Writer writer = new Writer(Source.ROOT)) {
      assertEquals("1", writer.run(writer.served, writer.kept, "count($doc)"));
    }
  }

  /** The SPI must distinguish a served fold from a request that needs the document. */
  void liveWriterSpiKeepsItsRefusalContract() throws Exception {
    try (Writer fixture = new Writer(Source.ROOT)) {
      assertTrue(fixture.kept.readsLiveWriter());
      final String[] source = {"[]"};
      final PredicateNode predicate = new PredicateNode.NumCmp("a", "eq", 1L);
      assertNotNull(fixture.kept.executeConstGroupAggregate(fixture.context, source, null, new String[] {"sum"},
          new String[] {"a"}, new long[] {0L}, new String[] {"s"}));
      assertNotNull(fixture.kept.executeGroupByCount(fixture.context, source, "d"));
      assertNull(fixture.kept.executeConstGroupAggregate(fixture.context, source, predicate, new String[] {"sum"},
          new String[] {"a"}, new long[] {0L}, new String[] {"s"}));
      final long declined = SirixVectorizedExecutor.groupAggregateDeclinedCount();
      assertNull(fixture.kept.executeGroupByAggregate(fixture.context, source, predicate, new String[] {"d"},
          new String[] {"d"}, new String[] {"sum"}, new String[] {"a"}, new String[] {"s"}, null, null, null,
          Long.MAX_VALUE, null, null, null, null, null, null, null, null, null, null));
      assertEquals(declined + 1L, SirixVectorizedExecutor.groupAggregateDeclinedCount(),
          "one refused grouped SPI request contributes one decline");
      assertThrows(VectorizedRouteRefusedException.class,
          () -> fixture.kept.executeAggregate(fixture.context, source, "sum", "missing"));
      assertThrows(VectorizedRouteRefusedException.class,
          () -> fixture.kept.executeGroupByCount(fixture.context, source, "missing"));
    }
  }

  /** A non-integral edit cannot be silently folded as a long projection value. */
  void aFractionalEditAnswersLikeTheDocument() throws Exception {
    for (final Source source : Source.values()) {
      try (Writer writer = new Writer(source)) {
        writer.insert("{\"a\":2.5,\"b\":2,\"d\":\"x\"}");
        writer.compare();
      }
    }
  }

  /** Summary answers belong to an exact source; ambiguous membership must use the document. */
  void committedScopesKeepAbsenceAndAmbiguityDistinct() throws Exception {
    try (Writer fixture = new Writer(Source.NAMED)) {
      final SirixVectorizedExecutor committed =
          new SirixVectorizedExecutor(fixture.session, fixture.session.getMostRecentRevisionNumber(), 2);
      try {
        assertFalse(committed.readsLiveWriter());
        final String[] records = {"recs", "[]"};
        final String[] other = {"other", "[]"};
        assertEquals(0L,
            ((Int64) committed.executeAggregate(fixture.context, records, "count", "missing")).longValue());
        assertEquals(1L, ((Int64) committed.executeAggregate(fixture.context, other, "count", "a")).longValue());
        assertEquals(3L, ((Int64) committed.executeAggregate(fixture.context, records, "count", "a")).longValue());
        final String[] absent = {"absent", "[]"};
        assertEquals(0L, ((Int64) committed.executeAggregate(fixture.context, absent, "sum", "a")).longValue());
        // A missing source has a supported empty answer even when a predicate cannot anchor a scan.
        final PredicateNode allRecords = new PredicateNode.AlwaysTrue();
        assertEquals("0", fixture.run(fixture.generic, null, "count(for $r in $doc.absent[] where true() return $r)"));
        assertEquals(0L, ((Int64) committed.executePredicateCount(fixture.context, absent, allRecords)).longValue());
        assertNull(committed.executePredicateCount(fixture.context, records, allRecords),
            "a present source without a predicate field must leave the count to the document");
      } finally {
        committed.close();
      }
    }
    try (Writer fixture = new Writer(Source.ROOT)) {
      fixture.replaceSource("[{\"a\":[\"x\"]},[{\"a\":[\"y\"]}]]");
      fixture.commit();
      final SirixVectorizedExecutor committed =
          new SirixVectorizedExecutor(fixture.session, fixture.session.getMostRecentRevisionNumber(), 2);
      try {
        assertFalse(committed.acceptsPredicate(new String[] {"[]"}, new PredicateNode.ArrayContains("a", "x")));
      } finally {
        committed.close();
      }
    }
  }

  /** A known empty array is a supported zero-total complement, rather than an unknown total. */
  void emptyArrayNegatedCountsRemainServable() throws Exception {
    try (Writer fixture = new Writer(Source.ROOT)) {
      fixture.replaceSource("[]");
      fixture.commit();
      final SirixVectorizedExecutor committed =
          new SirixVectorizedExecutor(fixture.session, fixture.session.getMostRecentRevisionNumber(), 2);
      try {
        final String[] source = {"[]"};
        final PredicateNode predicate = new PredicateNode.Not(new PredicateNode.NumCmp("a", "eq", 1L));
        assertTrue(committed.acceptsPredicate(source, predicate));
        assertEquals(0L, ((Int64) committed.executePredicateCount(fixture.context, source, predicate)).longValue());
      } finally {
        committed.close();
      }
    }
  }

  void aDoubleProjectionServesItsLiveWriterFieldCount() throws Exception {
    try (Writer fixture = new Writer(Source.ROOT, true)) {
      assertEquals(3L,
          ((Int64) fixture.kept.executeAggregate(fixture.context, new String[] {"[]"}, "count", "a")).longValue());
      assertEquals(fixture.run(fixture.generic, null, "count(for $r in SRC return $r.a)"),
          fixture.run(fixture.served, fixture.kept, "count(for $r in SRC return $r.a)"));
    }
  }

  /** TXN-914: a fixed array-valued edit must preserve document answers and errors. */
  void anUncommittedArrayFieldAnswersLikeTheDocument() throws Exception {
    for (final Source source : Source.values()) {
      try (Writer writer = new Writer(source)) {
        writer.insert("{\"a\":[1,2],\"b\":2,\"d\":\"x\"}");
        writer.compare();
      }
    }
  }

  @Example
  void uncommittedArraysAnswerLikeTheDocument() throws Exception {
    for (final Source source : Source.values()) {
      for (int value = FIRST_ARRAY; value < VALUES.length; value++) {
        for (final String record : new String[] {"{\"a\":" + VALUES[value] + ",\"b\":2,\"d\":\"x\"}",
            "{\"a\":1,\"b\":" + VALUES[value] + ",\"d\":\"x\"}", "{\"a\":1,\"b\":2,\"d\":" + VALUES[value] + "}"}) {
          try (Writer writer = new Writer(source)) {
            writer.insert(record);
            writer.compare();
            writer.insert("{\"a\":1,\"b\":3,\"d\":\"y\"}");
            writer.insert(record);
            writer.compare();
            writer.rollback();
            writer.compare();
            writer.insert(record);
            writer.compare();
            writer.commit();
            writer.compare();
            writer.revert();
            writer.compare();
            writer.insert(record);
            writer.compare();
          }
        }
      }
    }
  }

  /** The source itself stops being an array, or being there, and becomes one again. */
  @Example
  void aSourceWithoutRecordsAnswersLikeTheDocument() throws Exception {
    for (final Source source : Source.values()) {
      for (final String replacement : new String[] {"{\"a\":5,\"b\":6,\"d\":\"x\"}", "[]",
          "[{\"a\":[5],\"b\":6,\"d\":\"x\"}]"}) {
        try (Writer writer = new Writer(source)) {
          writer.replaceSource(replacement);
          writer.compare();
          writer.replaceSource("[{\"a\":5,\"b\":6,\"d\":\"x\"}]");
          writer.compare();
          writer.rollback();
          writer.compare();
          writer.replaceSource(replacement);
          writer.commit();
          writer.compare();
          writer.revert();
          writer.compare();
        }
      }
    }
  }

  @Property(tries = 60, shrinking = ShrinkingMode.OFF)
  void randomHistoriesAnswerLikeTheDocument(@ForAll final long seed, @ForAll final Source source) throws Exception {
    final Random random = new Random(seed);
    try (Writer writer = new Writer(source)) {
      for (int step = 0; step < 8; step++) {
        switch (random.nextInt(12)) {
          case 0 -> writer.rollback();
          case 1 -> writer.commit();
          case 2 -> writer.revert();
          case 3 -> writer.insert(VALUES[random.nextInt(VALUES.length)]);
          case 4 -> writer.removeFirst();
          default -> writer.insert("{\"a\":" + value(random, 0) + ",\"b\":" + value(random, 0) + ",\"d\":"
              + value(random, FIRST_STRING) + "}");
        }
        writer.compare();
      }
    }
  }

  private static String value(final Random random, final int scalar) {
    return random.nextInt(4) != 0
        ? VALUES[scalar + random.nextInt(2)]
        : VALUES[random.nextInt(VALUES.length)];
  }

  /** A writer over three committed records and their projection, and what it did so far. */
  private static final class Writer implements AutoCloseable {
    private final Source source;
    private final Path root;
    private final BasicJsonDBStore store;
    private final SirixQueryContext context;
    private final SirixCompileChain served;
    private final SirixCompileChain generic;
    private final JsonDBCollection collection;
    private final JsonResourceSession session;
    private final JsonNodeTrx writer;
    /** Kept over commits, rollbacks and reverts, whereas each comparison opens another one as well. */
    private final SirixVectorizedExecutor kept;
    private final StringBuilder history = new StringBuilder();

    private Writer(final Source source) throws Exception {
      this(source, false);
    }

    private Writer(final Source source, final boolean doubleProjection) throws Exception {
      this.source = source;
      root = Files.createTempDirectory("sirix-live-arrays-");
      store = BasicJsonDBStore.newBuilder().location(root).buildPathStatistics(true).build();
      try (var setup = SirixQueryContext.createWithJsonStore(store);
          var chain = SirixCompileChain.createWithJsonStore(store)) {
        new Query(chain,
            "jn:store('" + DATABASE + "','" + RESOURCE + "','"
                + source.document.replace("RECORDS",
                    "[{\"a\":1,\"b\":2,\"d\":\"x\"},{\"a\":2,\"b\":3,\"d\":\"y\"},{\"a\":1,\"b\":9,\"d\":\"x\"}]")
                + "')").evaluate(setup);
        new Query(chain,
            "let $d := jn:doc('" + DATABASE + "','" + RESOURCE + "') "
                + "let $i := jn:create-projection-index($d,'PATH/[]',('PATH/[]/a','PATH/[]/b','PATH/[]/d'),".replace(
                    "PATH", source.path)
                + (doubleProjection
                    ? "('double','long','string'))"
                    : "('long','long','string'))")
                + " return sdb:commit($d)").evaluate(setup);
      }
      context = SirixQueryContext.createWithJsonStore(store);
      served = SirixCompileChain.createWithJsonStore(store);
      generic = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store);
      collection = (JsonDBCollection) store.lookup(DATABASE);
      session = collection.getDatabase().beginResourceSession(RESOURCE);
      assertEquals(FIRST_INDEXED_REVISION, session.getMostRecentRevisionNumber());
      writer = session.beginNodeTrx();
      kept = new SirixVectorizedExecutor(writer, 2);
    }

    private void toRecords() {
      writer.moveToDocumentRoot();
      assertTrue(writer.moveToFirstChild());
      if (source == Source.NAMED) {
        assertTrue(writer.moveToFirstChild());
      }
    }

    private void insert(final String record) {
      history.append(' ').append(record);
      toRecords();
      switch (record.charAt(0)) {
        case '{', '[' ->
          writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(record), JsonNodeTrx.Commit.NO);
        case 'n' -> writer.insertNullValueAsLastChild();
        case 't' -> writer.insertBooleanValueAsLastChild(true);
        case '"' -> writer.insertStringValueAsLastChild(record.substring(1, record.length() - 1));
        default -> writer.insertNumberValueAsLastChild(Double.valueOf(record));
      }
    }

    private void replaceSource(final String value) {
      history.append(" source=").append(value);
      toRecords();
      writer.remove();
      writer.moveToDocumentRoot();
      if (source == Source.NAMED) {
        assertTrue(writer.moveToFirstChild());
        writer.insertObjectRecordAsFirstChild("recs", value.charAt(0) == '['
            ? new ArrayValue()
            : new ObjectValue());
        if (value.equals("[]")) {
          return;
        }
        final String member = value.substring(1, value.length() - 1);
        if (value.charAt(0) == '[') {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(member), JsonNodeTrx.Commit.NO);
        } else {
          writer.insertObjectRecordAsFirstChild("a", new NumberValue(5));
        }
      } else {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(value), JsonNodeTrx.Commit.NO);
      }
    }

    private void removeFirst() {
      toRecords();
      if (writer.moveToFirstChild()) {
        history.append(" remove");
        writer.remove();
      }
    }

    private void rollback() {
      history.append(" rollback");
      writer.rollback();
    }

    private void commit() {
      history.append(" commit");
      writer.commit();
    }

    private void revert() {
      history.append(" revert");
      writer.rollback();
      writer.revertTo(FIRST_INDEXED_REVISION);
    }

    private void compare() throws Exception {
      final Map<String, String> differences = new LinkedHashMap<>();
      final SirixVectorizedExecutor fresh = new SirixVectorizedExecutor(writer, 2);
      try {
        for (final String query : QUERIES) {
          final String expected = run(generic, null, query);
          final String answer = run(served, fresh, query);
          if (!expected.equals(answer)) {
            differences.put(query, expected + " but was " + answer);
          }
          final String again = run(served, kept, query);
          if (!expected.equals(again)) {
            differences.put("kept executor: " + query, expected + " but was " + again);
          }
        }
      } finally {
        fresh.close();
      }
      assertEquals(Map.of(), differences, () -> source + " after" + history);
    }

    private String run(final SirixCompileChain chain, final SirixVectorizedExecutor executor, final String query)
        throws Exception {
      writer.moveToDocumentRoot();
      assertTrue(writer.moveToFirstChild());
      final Item document = JsonItemFactory.INSTANCE.getSequence(writer, collection);
      context.bind(new QNm("doc"), document);
      SequentialPipelineStrategy.setVectorizedExecutor(executor);
      try (ByteArrayOutputStream output = new ByteArrayOutputStream();
          PrintWriter printer = new PrintWriter(output, false, StandardCharsets.UTF_8)) {
        new Query(chain, "declare variable $doc external; " + query.replace("SRC", source.expression)).serialize(
            context, printer);
        printer.flush();
        return output.toString(StandardCharsets.UTF_8);
      } catch (final QueryException e) {
        return "error " + e.getCode();
      } finally {
        SequentialPipelineStrategy.setVectorizedExecutor(null);
      }
    }

    @Override
    public void close() throws Exception {
      kept.close();
      writer.rollback();
      writer.close();
      session.close();
      generic.close();
      served.close();
      context.close();
      store.close();
      ProjectionIndexRegistry.clear();
      ProjectionIndexCatalog.clearCache();
      Databases.removeDatabase(root.resolve(DATABASE));
      Files.deleteIfExists(root);
    }
  }
}
