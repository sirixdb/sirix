/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import io.brackit.query.atomic.QNm;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-902 (per-operation maintenance in ordinary transactions), table-driven: one row per mutation
 * kind of the requirement's table, for JSON and XML, at anchor depths 1, 2 and 8, with counts on
 * and {@code hashKind} NONE and ROLLING.
 *
 * <p>
 * After each operation returns, every container in the writer's view is compared with the TXN-901
 * oracle ({@link CountOracle}). With NONE, the record-modification counter for counts
 * ({@link CountSeam#containerCountModifiedKeys()}) must show that exactly the pre-existing
 * containers whose net count changed were modified for counts, each exactly once; rows with zero
 * net delta on every ancestor must show no modification. The set of containers whose net count
 * changes is derived from the oracle before and after the operation, and the anchor's delta is also
 * stated by hand per row from the table. A rollback right after each row must restore the previous
 * counts. The XML normalization rows are the requirement's own examples. The numeric work bounds
 * belong to TXN-907 ({@code io.sirix.budget.DescendantCountWorkBudgetTest}).
 *
 * <p>
 * Not covered: TXN-902's refusal of an operation whose delta would drive a count below zero. No
 * public operation can produce such a delta on an exact resource (every count it starts from is
 * exact), so the refusal is unreachable without corrupting a record, and the oracle's exactness
 * after every row already asserts that no count becomes negative.
 *
 * <p>
 * Written from {@code spec/TXN-transactions-durability.md} alone, before the implementation
 * (CONV-103); planned at descendant-count step 2 ({@link CountSteps#COUNTS}).
 */
final class DescendantCountMaintenanceConformanceTest {

  private static final int[] DEPTHS = {1, 2, 8};

  @TempDir
  Path temporary;

  /** One operation of the table: runs on the writer, positioned by the row itself. */
  @FunctionalInterface
  interface Operation {
    /**
     * @param writer the write transaction
     * @param source a reader on revision 1 of the same resource, for copy and replace sources
     * @param depth the anchor depth
     * @return the key of the record whose count delta the row states, or -1
     */
    long apply(NodeTrx writer, NodeReadOnlyTrx source, int depth);
  }

  /**
   * One row: a name, the model, the fixture for a depth, the operation, and the hand-stated count
   * delta of the anchor container ({@link Long#MIN_VALUE} when the row states none).
   */
  record Row(String name, CountModel model, IntFunction<String> fixture, Operation operation, long anchorDelta) {
    @Override
    public String toString() {
      return model + " " + name;
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Fixtures
  // ---------------------------------------------------------------------------------------------

  /**
   * JSON level i: {@code [i, LEVEL(i+1), {"s":[1,2],"k":1}]}; the array at level i sits at depth i.
   */
  static String jsonLevels(final int depth) {
    final StringBuilder json = new StringBuilder();
    final int levels = depth + 1;
    for (int i = 1; i <= levels; i++) {
      json.append('[').append(i).append(',');
    }
    json.append("[]");
    for (int i = levels; i >= 1; i--) {
      json.append(",{\"s\":[1,2],\"k\":1}]");
    }
    return json.toString();
  }

  /** XML level i: {@code <e_i a="1">x<m/>LEVEL(i+1)<s><u/>w</s></e_i>}; e_i sits at depth i. */
  static String xmlLevels(final int depth) {
    final StringBuilder xml = new StringBuilder();
    final int levels = depth + 1;
    for (int i = 1; i <= levels; i++) {
      xml.append("<e").append(i).append(" a=\"1\">x<m/>");
    }
    xml.append("<end/>");
    for (int i = levels; i >= 1; i--) {
      xml.append("<s><u/>w</s></e").append(i).append('>');
    }
    return xml.toString();
  }

  /** {@code inner} wrapped so that its outermost element sits at {@code depth}. */
  static String wrapped(final int depth, final String inner) {
    return "<w>".repeat(depth - 1) + inner + "</w>".repeat(depth - 1);
  }

  /** Moves to the level container at {@code depth} (the anchor). */
  static long moveToAnchor(final CountModel model, final NodeCursor cursor, final int depth) {
    cursor.moveToDocumentRoot();
    assertTrue(cursor.moveToFirstChild());
    for (int level = 1; level < depth; level++) {
      assertTrue(cursor.moveToFirstChild());
      assertTrue(cursor.moveToRightSibling());
      if (model == CountModel.XML) {
        assertTrue(cursor.moveToRightSibling(), "x, m, then the next level");
      }
    }
    return cursor.getNodeKey();
  }

  /** Moves to the {@code index}-th child (0-based) of the cursor. */
  static long child(final NodeCursor cursor, final int index) {
    assertTrue(cursor.moveToFirstChild());
    for (int i = 0; i < index; i++) {
      assertTrue(cursor.moveToRightSibling());
    }
    return cursor.getNodeKey();
  }

  /** In a wrapped normalization fixture, moves to the element {@code r} at {@code depth}. */
  static long moveToWrapped(final NodeCursor cursor, final int depth) {
    cursor.moveToDocumentRoot();
    assertTrue(cursor.moveToFirstChild());
    for (int level = 1; level < depth; level++) {
      assertTrue(cursor.moveToFirstChild());
    }
    return cursor.getNodeKey();
  }

  // ---------------------------------------------------------------------------------------------
  // The table
  // ---------------------------------------------------------------------------------------------

  static List<Row> rows() {
    final List<Row> rows = new ArrayList<>();
    final CountModel json = CountModel.JSON;
    final CountModel xml = CountModel.XML;
    // insert a counted leaf or an empty container: +1
    rows.add(
        new Row("insert a counted leaf", json, DescendantCountMaintenanceConformanceTest::jsonLevels, (w, s, d) -> {
          final long anchor = moveToAnchor(json, (NodeCursor) w, d);
          ((JsonNodeTrx) w).insertNumberValueAsFirstChild(7);
          return anchor;
        }, 1));
    rows.add(
        new Row("insert an empty container", json, DescendantCountMaintenanceConformanceTest::jsonLevels, (w, s, d) -> {
          final long anchor = moveToAnchor(json, (NodeCursor) w, d);
          ((JsonNodeTrx) w).insertArrayAsFirstChild();
          return anchor;
        }, 1));
    rows.add(new Row("insert a fused primitive member", json, DescendantCountMaintenanceConformanceTest::jsonLevels,
        (w, s, d) -> {
          moveToAnchor(json, (NodeCursor) w, d);
          final long object = child((NodeCursor) w, 2);
          ((JsonNodeTrx) w).insertObjectRecordWithPrimitiveAsFirstChild("p", new NumberValue(3));
          return object;
        }, 1));
    // insert or copy a subtree rooted at a counted record: +(s + 1)
    rows.add(new Row("copy a subtree", json, DescendantCountMaintenanceConformanceTest::jsonLevels, (w, s, d) -> {
      moveToAnchor(json, (NodeCursor) s, 1);
      child((NodeCursor) s, 2);
      final long anchor = moveToAnchor(json, (NodeCursor) w, d);
      ((JsonNodeTrx) w).copySubtreeAsFirstChild((JsonNodeReadOnlyTrx) s);
      return anchor;
    }, 5));
    // remove a counted record or a subtree rooted at one: -(s + 1)
    rows.add(
        new Row("remove a counted leaf", json, DescendantCountMaintenanceConformanceTest::jsonLevels, (w, s, d) -> {
          final long anchor = moveToAnchor(json, (NodeCursor) w, d);
          child((NodeCursor) w, 0);
          w.remove();
          return anchor;
        }, -1));
    rows.add(new Row("remove a subtree", json, DescendantCountMaintenanceConformanceTest::jsonLevels, (w, s, d) -> {
      final long anchor = moveToAnchor(json, (NodeCursor) w, d);
      child((NodeCursor) w, 2);
      w.remove();
      return anchor;
    }, -5));
    // move a subtree rooted at a counted record: -(s + 1) old chain, +(s + 1) new chain, common
    // unchanged
    rows.add(new Row("move a subtree to another chain", json, DescendantCountMaintenanceConformanceTest::jsonLevels,
        (w, s, d) -> {
          final long anchor = moveToAnchor(json, (NodeCursor) w, d);
          final long moved = child((NodeCursor) w, 2);
          moveToAnchor(json, (NodeCursor) w, 1);
          ((JsonNodeTrx) w).moveSubtreeToFirstChild(moved);
          return d == 1
              ? anchor
              : Long.MIN_VALUE;
        }, 0));
    // replace a subtree / change a JSON value's type: (s_new + 1) - (s_old + 1)
    rows.add(new Row("replace an array value by a number", json, DescendantCountMaintenanceConformanceTest::jsonLevels,
        (w, s, d) -> {
          moveToAnchor(json, (NodeCursor) w, d);
          final long object = child((NodeCursor) w, 2);
          child((NodeCursor) w, 0);
          ((JsonNodeTrx) w).replaceObjectRecordValue(new NumberValue(3));
          return object;
        }, -2));
    // value update, same-kind scalar replacement, name change: 0, none
    rows.add(new Row("value update", json, DescendantCountMaintenanceConformanceTest::jsonLevels, (w, s, d) -> {
      final long anchor = moveToAnchor(json, (NodeCursor) w, d);
      child((NodeCursor) w, 0);
      ((JsonNodeTrx) w).setNumberValue(42);
      return anchor;
    }, 0));
    rows.add(new Row("same-kind scalar replacement", json, DescendantCountMaintenanceConformanceTest::jsonLevels,
        (w, s, d) -> {
          moveToAnchor(json, (NodeCursor) w, d);
          final long object = child((NodeCursor) w, 2);
          child((NodeCursor) w, 1);
          ((JsonNodeTrx) w).replaceObjectRecordValue(new NumberValue(9));
          return object;
        }, 0));
    rows.add(new Row("name change", json, DescendantCountMaintenanceConformanceTest::jsonLevels, (w, s, d) -> {
      moveToAnchor(json, (NodeCursor) w, d);
      final long object = child((NodeCursor) w, 2);
      child((NodeCursor) w, 1);
      ((JsonNodeTrx) w).setObjectKeyName("renamed");
      return object;
    }, 0));

    // ----- XML -----
    rows.add(new Row("insert an element leaf", xml, DescendantCountMaintenanceConformanceTest::xmlLevels, (w, s, d) -> {
      final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
      ((XmlNodeTrx) w).insertElementAsFirstChild(new QNm("n"));
      return anchor;
    }, 1));
    rows.add(new Row("insert a comment", xml, DescendantCountMaintenanceConformanceTest::xmlLevels, (w, s, d) -> {
      final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
      ((XmlNodeTrx) w).insertCommentAsFirstChild("c");
      return anchor;
    }, 1));
    rows.add(new Row("insert a processing instruction", xml, DescendantCountMaintenanceConformanceTest::xmlLevels,
        (w, s, d) -> {
          final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
          ((XmlNodeTrx) w).insertPIAsFirstChild("t", "c");
          return anchor;
        }, 1));
    rows.add(new Row("insert a text leaf between elements", xml, DescendantCountMaintenanceConformanceTest::xmlLevels,
        (w, s, d) -> {
          final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
          child((NodeCursor) w, 1);
          ((XmlNodeTrx) w).insertTextAsRightSibling("y");
          return anchor;
        }, 1));
    rows.add(new Row("copy a subtree", xml, DescendantCountMaintenanceConformanceTest::xmlLevels, (w, s, d) -> {
      moveToAnchor(xml, (NodeCursor) s, 1);
      child((NodeCursor) s, 3);
      final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
      child((NodeCursor) w, 1);
      ((XmlNodeTrx) w).copySubtreeAsRightSibling((XmlNodeReadOnlyTrx) s);
      return anchor;
    }, 3));
    rows.add(new Row("remove an element leaf between non-text siblings", xml,
        DescendantCountMaintenanceConformanceTest::xmlLevels, (w, s, d) -> {
          final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
          child((NodeCursor) w, 1);
          w.remove();
          return anchor;
        }, -1));
    rows.add(new Row("remove a subtree", xml, DescendantCountMaintenanceConformanceTest::xmlLevels, (w, s, d) -> {
      final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
      child((NodeCursor) w, 3);
      w.remove();
      return anchor;
    }, -3));
    rows.add(new Row("move a subtree to another chain", xml, DescendantCountMaintenanceConformanceTest::xmlLevels,
        (w, s, d) -> {
          final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
          final long moved = child((NodeCursor) w, 3);
          moveToAnchor(xml, (NodeCursor) w, 1);
          ((XmlNodeTrx) w).moveSubtreeToFirstChild(moved);
          return d == 1
              ? anchor
              : Long.MIN_VALUE;
        }, 0));
    rows.add(new Row("value update", xml, DescendantCountMaintenanceConformanceTest::xmlLevels, (w, s, d) -> {
      final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
      child((NodeCursor) w, 0);
      ((XmlNodeTrx) w).setValue("changed");
      return anchor;
    }, 0));
    rows.add(new Row("name change", xml, DescendantCountMaintenanceConformanceTest::xmlLevels, (w, s, d) -> {
      final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
      child((NodeCursor) w, 1);
      ((XmlNodeTrx) w).setName(new QNm("renamed"));
      return anchor;
    }, 0));
    rows.add(new Row("attribute insert", xml, DescendantCountMaintenanceConformanceTest::xmlLevels, (w, s, d) -> {
      final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
      ((XmlNodeTrx) w).insertAttribute(new QNm("z"), "1");
      return anchor;
    }, 0));
    rows.add(new Row("attribute remove", xml, DescendantCountMaintenanceConformanceTest::xmlLevels, (w, s, d) -> {
      final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
      assertTrue(((XmlNodeTrx) w).moveToAttribute(0));
      w.remove();
      return anchor;
    }, 0));
    rows.add(new Row("attribute value change", xml, DescendantCountMaintenanceConformanceTest::xmlLevels, (w, s, d) -> {
      final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
      assertTrue(((XmlNodeTrx) w).moveToAttribute(0));
      ((XmlNodeTrx) w).setValue("2");
      return anchor;
    }, 0));
    rows.add(new Row("namespace insert", xml, DescendantCountMaintenanceConformanceTest::xmlLevels, (w, s, d) -> {
      final long anchor = moveToAnchor(xml, (NodeCursor) w, d);
      ((XmlNodeTrx) w).insertNamespace(new QNm("urn:z", "pz", ""));
      return anchor;
    }, 0));
    rows.add(new Row("namespace remove", xml, d -> wrapped(d, "<r xmlns:p=\"urn:p\">a<x/></r>"), (w, s, d) -> {
      final long anchor = moveToWrapped((NodeCursor) w, d);
      assertTrue(((XmlNodeTrx) w).moveToNamespace(0));
      w.remove();
      return anchor;
    }, 0));
    // XML normalization rows: the requirement's own examples
    rows.add(new Row("text insert merged into an adjacent text", xml, d -> wrapped(d, "<r>a<x/></r>"), (w, s, d) -> {
      final long r = moveToWrapped((NodeCursor) w, d);
      child((NodeCursor) w, 0);
      ((XmlNodeTrx) w).insertTextAsRightSibling("b");
      return r;
    }, 0));
    rows.add(
        new Row("text copy merged into an adjacent text", xml, d -> wrapped(d, "<r>a<x/><q>c</q></r>"), (w, s, d) -> {
          moveToWrapped((NodeCursor) s, d);
          child((NodeCursor) s, 2);
          child((NodeCursor) s, 0);
          final long r = moveToWrapped((NodeCursor) w, d);
          child((NodeCursor) w, 0);
          ((XmlNodeTrx) w).copySubtreeAsRightSibling((XmlNodeReadOnlyTrx) s);
          return r;
        }, 0));
    rows.add(new Row("replace x in <r>a<x/>b</r> with text (two records removed)", xml,
        d -> wrapped(d, "<o><r>a<x/>b</r><q>c</q></o>"), (w, s, d) -> {
          moveToWrapped((NodeCursor) s, d);
          child((NodeCursor) s, 1);
          child((NodeCursor) s, 0);
          moveToWrapped((NodeCursor) w, d);
          final long r = child((NodeCursor) w, 0);
          child((NodeCursor) w, 1);
          ((XmlNodeTrx) w).replaceNode((XmlNodeReadOnlyTrx) s);
          return r;
        }, -2));
    rows.add(new Row("setValue(\"\") on text removes its record", xml, d -> wrapped(d, "<r>a<x/></r>"), (w, s, d) -> {
      final long r = moveToWrapped((NodeCursor) w, d);
      child((NodeCursor) w, 0);
      ((XmlNodeTrx) w).setValue("");
      return r;
    }, -1));
    rows.add(
        new Row("move x into dst in <r>a<x/>b<dst/></r>", xml, d -> wrapped(d, "<r>a<x/>b<dst/></r>"), (w, s, d) -> {
          final long r = moveToWrapped((NodeCursor) w, d);
          final long x = child((NodeCursor) w, 1);
          assertTrue(w.moveTo(r));
          child((NodeCursor) w, 3);
          ((XmlNodeTrx) w).moveSubtreeToFirstChild(x);
          return r;
        }, -1));
    rows.add(
        new Row("remove between two texts merges them", xml, d -> wrapped(d, "<r>a<x><y/></x>b</r>"), (w, s, d) -> {
          final long r = moveToWrapped((NodeCursor) w, d);
          child((NodeCursor) w, 1);
          w.remove();
          return r;
        }, -3));
    return rows;
  }

  static Stream<Arguments> cases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final Row row : rows()) {
      for (final int depth : DEPTHS) {
        for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
          cases.add(Arguments.of(row, depth, settings));
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} at depth {1}, {2}")
  @MethodSource("cases")
  @CountPlanned(step = CountSteps.COUNTS, value = {"TXN-902", "TXN-901"})
  @DisplayName("TXN-902: each table row leaves every count exact, modifies only containers whose count changes, rolls back")
  void rowKeepsCountsExact(final Row row, final int depth, final CountModel.Settings settings) throws Exception {
    final CountModel model = row.model();
    CountSeam.requireDiagnostics("TXN-902");
    final Path directory = Files.createDirectories(temporary.resolve("d" + depth));
    final Path database = model.create(directory, settings);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, row.fixture().apply(depth));
        writer.commit();
      }
      try (final NodeReadOnlyTrx source = session.beginNodeReadOnlyTrx(1);
          final NodeTrx writer = session.beginNodeTrx()) {
        model.assertExact(writer, row + ": the fixture");
        final Long2LongOpenHashMap before = model.expectedCounts(writer);
        final Long2LongOpenHashMap pathsBefore = CountOracle.expectedPathCounts(writer.getPathSummary());

        CountSeam.resetDiagnostics();
        final long anchor = row.operation().apply(writer, source, depth);
        final long[] modified = CountSeam.containerCountModifiedKeys();
        final long[] pathsModified = CountSeam.pathCountModifiedKeys();
        assertEquals(pathsModified.length, CountSeam.pathCountModifications());

        model.assertExact(writer, row + " at depth " + depth + " (" + settings + ")");
        final Long2LongOpenHashMap after = model.expectedCounts(writer);
        assertModifiedExactlyTheChangedContainers(row + ": path summary", pathsBefore,
            CountOracle.expectedPathCounts(writer.getPathSummary()), pathsModified);
        if (anchor >= 0 && row.anchorDelta() != Long.MIN_VALUE) {
          assertEquals(row.anchorDelta(), after.get(anchor) - before.get(anchor),
              row + ": the table's count delta at the anchor");
        }
        if (settings.hashKind == HashType.NONE) {
          assertModifiedExactlyTheChangedContainers(row, before, after, modified);
        }

        writer.rollback();
        model.assertExact(writer, row + ": rollback");
        assertEquals(pathsBefore, CountOracle.expectedPathCounts(writer.getPathSummary()));
        final Long2LongOpenHashMap restored = model.storedCounts(writer, before);
        for (final long key : before.keySet()) {
          assertEquals(before.get(key), restored.get(key), row + ": rollback restores the count of " + key);
        }
      }
    }
  }

  /** Exactly the pre-existing containers whose count changed, each modified once, nothing else. */
  static void assertModifiedExactlyTheChangedContainers(final Object row, final Long2LongOpenHashMap before,
      final Long2LongOpenHashMap after, final long[] modified) {
    final LongOpenHashSet expected = new LongOpenHashSet();
    for (final long key : before.keySet()) {
      if (after.containsKey(key) && after.get(key) != before.get(key)) {
        expected.add(key);
      }
    }
    final LongArrayList preExisting = new LongArrayList();
    for (final long key : modified) {
      if (before.containsKey(key)) {
        preExisting.add(key);
      }
    }
    final LongOpenHashSet distinct = new LongOpenHashSet(preExisting);
    assertEquals(preExisting.size(), distinct.size(),
        row + ": at most one count modification per container, was " + preExisting);
    assertEquals(expected, distinct, row + ": exactly the containers whose net count changes are modified for counts");
  }

  // ---------------------------------------------------------------------------------------------
  // Counts off: no operation modifies a count, including the merging remove
  // ---------------------------------------------------------------------------------------------

  static Stream<Arguments> countsOffCases() {
    return IntStream.of(DEPTHS).mapToObj(Arguments::of);
  }

  @ParameterizedTest(name = "depth {0}")
  @MethodSource("countsOffCases")
  @CountPlanned(step = CountSteps.COUNTS, value = "TXN-902")
  @DisplayName("TXN-902: with counts off and NONE, removing a node between two texts merges them and modifies no count")
  void countsOffMergingRemoveModifiesNoCount(final int depth) throws Exception {
    CountSeam.requireDiagnostics("TXN-902");
    final Path directory = Files.createDirectories(temporary.resolve("off" + depth));
    final Path database = CountModel.XML.create(directory, CountModel.Settings.NO_COUNTS);
    try (final Database<?> db = CountModel.XML.open(database);
        final ResourceSession<?, ?> session = CountModel.XML.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        CountModel.XML.importAsFirstChild(writer, wrapped(depth, "<r>a<x/>b</r>"));
        writer.commit();
      }
      try (final NodeTrx writer = session.beginNodeTrx()) {
        final long r = moveToWrapped((NodeCursor) writer, depth);
        child((NodeCursor) writer, 1);
        CountSeam.resetDiagnostics();
        writer.remove();
        assertEquals(0, CountSeam.containerCountModifications(),
            "a resource without counts MUST NOT modify a count, also when texts merge");
        assertEquals(0, CountSeam.pathCountModifications());
        assertTrue(writer.moveTo(r));
        assertTrue(((NodeCursor) writer).moveToFirstChild());
        assertEquals("ab", writer.getValue(), "the texts merged");
        assertFalse(((NodeCursor) writer).moveToRightSibling(), "one text record remains");
        writer.commit();
      }
    }
  }
}
