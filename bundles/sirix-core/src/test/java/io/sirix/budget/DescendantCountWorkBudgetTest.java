/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.brackit.query.atomic.QNm;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.counts.CountModel;
import io.sirix.counts.CountPlanned;
import io.sirix.counts.CountSeam;
import io.sirix.counts.CountSteps;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * TXN-907 clauses 1 to 3 (count maintenance work budgets), with counts on and {@code hashKind}
 * NONE, on FILE_CHANNEL, for JSON and XML, cold ({@code Databases.clearGlobalCaches()}). Bounds are
 * in counted work, never in time (CONV-301).
 *
 * <ol>
 * <li>Inserting or removing a counted leaf at depth <i>d</i> without normalization modifies exactly
 * <i>d</i> container records for counts and reads at most <i>d</i> + <i>c</i> records; with counts
 * off it makes zero count modifications. The fixture gives every level 50 siblings, so a count path
 * that reads a sibling or descendant to compute a delta exceeds the read bound.</li>
 * <li>Removing a subtree rooted at a counted record at depth <i>d</i> makes exactly <i>d</i> count
 * modifications, whatever its size (10 and 1,000 records); a move without normalization modifies
 * exactly the ancestors of only one of its two positions; an XML text merge after a move also
 * modifies the common ancestors whose counts change.</li>
 * <li>Value updates, same-kind scalar replacements, name changes and XML attribute and namespace
 * operations make zero count modifications; an empty-text value update obeys clause 2.</li>
 * </ol>
 *
 * <p>
 * The positive control the requirement asks for is clause 1 itself: with counts on, inserting a
 * counted leaf at depth <i>d</i> must show <i>d</i> count modifications, not zero. Reads are the
 * engine's {@code lifecycle.documentVisits} counter
 * ({@link EngineWorkCounters#LIFECYCLE_DOCUMENT_VISITS}); count modifications are the seam counter
 * of {@link CountSeam#containerCountModifications()}.
 *
 * <p>
 * The constant <i>c</i> is fixed by the first measurement and is never widened afterwards (TXN-907,
 * CONV-301). Until it is recorded, {@link #C} is {@link #UNMEASURED} and the read clause fails with
 * the measured excess, so the implementation PR records it consciously.
 *
 * <p>
 * Written from {@code spec/TXN-transactions-durability.md} alone, before the implementation
 * (CONV-103); planned at descendant-count step 2 ({@link CountSteps#COUNTS}).
 */
@Isolated
final class DescendantCountWorkBudgetTest {

  /** Marks {@link #C} as not yet measured. */
  static final long UNMEASURED = -1;

  /**
   * TXN-907's constant read allowance beyond the ancestor chain; recorded by the first measurement.
   *
   * <p>
   * First measurement (descendant-count step 2, depths 2, 4 and 8, the same at every depth): a JSON
   * insert read <i>d</i> + 4 records and an XML insert <i>d</i> + 5; a JSON remove read <i>d</i> + 11
   * and an XML remove <i>d</i> + 21. The allowance is the largest of the four. Each figure includes
   * the operation's own navigation and pointer surgery, which is why a removal costs more than an
   * insert; none grows with the 50 siblings of a level.
   */
  static final long C = 21;

  private static final int[] DEPTHS = {2, 4, 8};

  private static final int SIBLINGS = 50;

  private static final WorkCounter COUNT_MODIFICATIONS =
      WorkCounter.gated("counts.containerModifications", "one container record modified for its descendant count",
          CountSeam::containerCountModifications, CountSeam.DIAG_ARGUMENT, CountSeam::diagnosticsEnabled);

  private static final WorkCounter READS = EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS;

  @TempDir
  Path temporary;

  /**
   * Nested containers to depth {@code levels}, each with {@link #SIBLINGS} leaves before the next
   * level.
   */
  static String fixture(final CountModel model, final int levels) {
    final StringBuilder document = new StringBuilder();
    for (int level = 0; level < levels; level++) {
      document.append(model == CountModel.JSON
          ? "[" + "0,".repeat(SIBLINGS)
          : "<e>" + "<s/>".repeat(SIBLINGS));
    }
    document.append(model == CountModel.JSON
        ? "[]"
        : "<z/>");
    for (int level = 0; level < levels; level++) {
      document.append(model == CountModel.JSON
          ? "]"
          : "</e>");
    }
    return document.toString();
  }

  /** Moves to the container at {@code depth} (the top-level container has depth 1). */
  static long container(final NodeTrx writer, final int depth) {
    final NodeCursor cursor = (NodeCursor) writer;
    cursor.moveToDocumentRoot();
    assertTrue(cursor.moveToFirstChild());
    for (int level = 1; level < depth; level++) {
      assertTrue(cursor.moveToLastChild());
    }
    return cursor.getNodeKey();
  }

  private Path create(final CountModel model, final CountModel.Settings settings, final String document,
      final String name) throws Exception {
    final Path database = model.create(Files.createDirectories(temporary.resolve(name)), settings);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      model.importAsFirstChild(writer, document);
      writer.commit();
    }
    Databases.clearGlobalCaches();
    return database;
  }

  /**
   * Runs {@code position} untimed, then captures {@code operation} cold; the writer is rolled back.
   */
  private WorkReport capture(final CountModel model, final Path database, final Consumer<NodeTrx> position,
      final Consumer<NodeTrx> operation) throws Exception {
    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      position.accept(writer);
      CountSeam.resetDiagnostics();
      final WorkReport work = WorkCapture.of(COUNT_MODIFICATIONS, READS).run(() -> operation.accept(writer));
      writer.rollback();
      return work;
    }
  }

  static Stream<Arguments> cases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final CountModel model : CountModel.values()) {
      for (final int depth : DEPTHS) {
        cases.add(Arguments.of(model, depth));
      }
    }
    return cases.stream();
  }

  // ---------------------------------------------------------------------------------------------
  // Clause 1
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest(name = "{0} depth {1}")
  @MethodSource("cases")
  @CountPlanned(step = CountSteps.COUNTS, value = "TXN-907")
  @DisplayName("TXN-907 clause 1: a counted leaf inserted or removed at depth d modifies exactly d containers, reads <= d + c")
  void leafInsertAndRemoveModifyExactlyTheChain(final CountModel model, final int depth) throws Exception {
    CountSeam.requireDiagnostics("TXN-907");
    final Path database = create(model, CountModel.Settings.COUNTS_NONE, fixture(model, 9), model + "-c1-" + depth);
    // The new leaf sits at depth d: it becomes the first child of the container at depth d - 1.
    final WorkReport insert = capture(model, database, writer -> container(writer, depth - 1), writer -> {
      if (model == CountModel.JSON) {
        ((JsonNodeTrx) writer).insertNumberValueAsFirstChild(7);
      } else {
        ((XmlNodeTrx) writer).insertElementAsFirstChild(new QNm("n"));
      }
    });
    insert.assertExactly(COUNT_MODIFICATIONS, depth,
        "a leaf at depth d has d ancestors; each is modified once for counts (positive control: not zero)");
    assertReadsWithinChain(insert, depth, "insert");

    final WorkReport remove = capture(model, database, writer -> {
      container(writer, depth - 1);
      assertTrue(((NodeCursor) writer).moveToFirstChild());
    }, NodeTrx::remove);
    remove.assertExactly(COUNT_MODIFICATIONS, depth, "removing a counted leaf at depth d modifies its d ancestors");
    assertReadsWithinChain(remove, depth, "remove");
  }

  private static void assertReadsWithinChain(final WorkReport work, final int depth, final String what) {
    final long reads = work.of(READS);
    if (C == UNMEASURED) {
      fail("TXN-907 clause 1: record c from the first measurement (" + what + " at depth " + depth + " read " + reads
          + " records, c = " + (reads - depth) + "); never widen it afterwards");
    }
    work.assertAtMost(READS, depth + C, "count work read a sibling or descendant to compute its delta");
  }

  @ParameterizedTest(name = "{0} depth {1}")
  @MethodSource("cases")
  @CountPlanned(step = CountSteps.COUNTS, value = "TXN-907")
  @DisplayName("TXN-907 clause 1: with counts off the same insert and remove make zero count modifications")
  void countsOffMakesZeroCountModifications(final CountModel model, final int depth) throws Exception {
    CountSeam.requireDiagnostics("TXN-907");
    final Path database = create(model, CountModel.Settings.NO_COUNTS, fixture(model, 9), model + "-off-" + depth);
    capture(model, database, writer -> container(writer, depth - 1), writer -> {
      if (model == CountModel.JSON) {
        ((JsonNodeTrx) writer).insertNumberValueAsFirstChild(7);
      } else {
        ((XmlNodeTrx) writer).insertElementAsFirstChild(new QNm("n"));
      }
    }).assertZero(COUNT_MODIFICATIONS, "a resource without counts modified a count");
    capture(model, database, writer -> {
      container(writer, depth - 1);
      assertTrue(((NodeCursor) writer).moveToFirstChild());
    }, NodeTrx::remove).assertZero(COUNT_MODIFICATIONS, "a resource without counts modified a count");
  }

  // ---------------------------------------------------------------------------------------------
  // Clause 2
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest(name = "{0} depth {1}")
  @MethodSource("cases")
  @CountPlanned(step = CountSteps.COUNTS, value = "TXN-907")
  @DisplayName("TXN-907 clause 2: removing a subtree at depth d makes exactly d count modifications, whatever its size")
  void subtreeRemovalIsIndependentOfItsSize(final CountModel model, final int depth) throws Exception {
    CountSeam.requireDiagnostics("TXN-907");
    final long[] modifications = new long[2];
    final int[] sizes = {10, 1_000};
    for (int i = 0; i < 2; i++) {
      final String subtree = model == CountModel.JSON
          ? "[" + "1,".repeat(sizes[i] - 2) + "1]"
          : "<t>" + "<u/>".repeat(sizes[i] - 1) + "</t>";
      final String document = fixture(model, 9).replaceFirst(model == CountModel.JSON
          ? "\\[\\]"
          : "<z/>", Matcher.quoteReplacement(subtree));
      final Path database = create(model, CountModel.Settings.COUNTS_NONE, document, model + "-c2-" + depth + "-" + i);
      // Put the subtree root at depth d: copy it as the first child of the container at depth d - 1.
      final WorkReport work = capture(model, database, writer -> {
        final NodeCursor cursor = (NodeCursor) writer;
        container(writer, 9);
        assertTrue(cursor.moveToLastChild());
        final long subtreeRoot = cursor.getNodeKey();
        container(writer, depth - 1);
        if (model == CountModel.JSON) {
          ((JsonNodeTrx) writer).moveSubtreeToFirstChild(subtreeRoot);
        } else {
          ((XmlNodeTrx) writer).moveSubtreeToFirstChild(subtreeRoot);
        }
        assertTrue(writer.moveTo(subtreeRoot));
      }, NodeTrx::remove);
      work.assertExactly(COUNT_MODIFICATIONS, depth, "a subtree root at depth d has d ancestors to adjust once each");
      modifications[i] = work.of(COUNT_MODIFICATIONS);
    }
    assertEquals(modifications[0], modifications[1], "count work for a removal has no term in the subtree's size");
  }

  @ParameterizedTest(name = "{0} depth {1}")
  @MethodSource("cases")
  @CountPlanned(step = CountSteps.COUNTS, value = "TXN-907")
  @DisplayName("TXN-907 clause 2: a move without normalization modifies exactly the ancestors of only one position")
  void moveModifiesTheSymmetricDifferenceOfTheChains(final CountModel model, final int depth) throws Exception {
    CountSeam.requireDiagnostics("TXN-907");
    final Path database = create(model, CountModel.Settings.COUNTS_NONE, (model == CountModel.JSON
        ? "["
        : "<w>") + fixture(model, 9)
        + (model == CountModel.JSON
            ? ","
            : "")
        + fixture(model, 9) + (model == CountModel.JSON
            ? "]"
            : "</w>"),
        model + "-move-" + depth);
    final LongOpenHashSet expected = new LongOpenHashSet();
    final long[] modified = new long[1];
    Databases.clearGlobalCaches();
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      final NodeCursor cursor = (NodeCursor) writer;
      // The moved subtree: the last child chain of the first copy, rooted at depth d + 1.
      cursor.moveToDocumentRoot();
      assertTrue(cursor.moveToFirstChild());
      assertTrue(cursor.moveToFirstChild());
      for (int level = 1; level < depth; level++) {
        assertTrue(cursor.moveToLastChild());
      }
      assertTrue(cursor.moveToLastChild());
      final long moved = cursor.getNodeKey();
      final LongArrayList oldChain = chain(cursor);
      // The target: the container at depth d of the second copy.
      cursor.moveToDocumentRoot();
      assertTrue(cursor.moveToFirstChild());
      assertTrue(cursor.moveToLastChild());
      for (int level = 1; level < depth; level++) {
        assertTrue(cursor.moveToLastChild());
      }
      final long target = cursor.getNodeKey();
      final LongArrayList newChain = chain(cursor);
      newChain.add(target);
      for (final long key : oldChain) {
        if (!newChain.contains(key)) {
          expected.add(key);
        }
      }
      for (final long key : newChain) {
        if (!oldChain.contains(key)) {
          expected.add(key);
        }
      }
      assertTrue(writer.moveTo(target));
      CountSeam.resetDiagnostics();
      if (model == CountModel.JSON) {
        ((JsonNodeTrx) writer).moveSubtreeToFirstChild(moved);
      } else {
        ((XmlNodeTrx) writer).moveSubtreeToFirstChild(moved);
      }
      final long[] keys = CountSeam.containerCountModifiedKeys();
      modified[0] = keys.length;
      assertEquals(expected, new LongOpenHashSet(keys),
          "exactly the ancestors of only one of the two positions; common ancestors are not modified");
      writer.rollback();
    }
    assertEquals(expected.size(), modified[0], "one modification per such ancestor");
  }

  /** The ancestors of the cursor's node, from its parent through the document root. */
  private static LongArrayList chain(final NodeCursor cursor) {
    final long start = cursor.getNodeKey();
    final LongArrayList ancestors = new LongArrayList();
    while (cursor.moveToParent()) {
      ancestors.add(cursor.getNodeKey());
    }
    cursor.moveTo(start);
    return ancestors;
  }

  @ParameterizedTest(name = "depth {0}")
  @MethodSource("xmlDepths")
  @CountPlanned(step = CountSteps.COUNTS, value = "TXN-907")
  @DisplayName("TXN-907 clause 2: a text merge after a move also modifies the common ancestors whose counts change")
  void textMergeAfterMoveModifiesCommonAncestors(final int depth) throws Exception {
    CountSeam.requireDiagnostics("TXN-907");
    final String document = "<w>".repeat(depth - 1) + "<r>a<x/>b<dst/></r>" + "</w>".repeat(depth - 1);
    final Path database = create(CountModel.XML, CountModel.Settings.COUNTS_NONE, document, "merge-" + depth);
    final WorkReport work = capture(CountModel.XML, database, writer -> {
      final NodeCursor cursor = (NodeCursor) writer;
      cursor.moveToDocumentRoot();
      for (int level = 0; level < depth; level++) {
        assertTrue(cursor.moveToFirstChild());
      }
    }, writer -> {
      final NodeCursor cursor = (NodeCursor) writer;
      final long r = cursor.getNodeKey();
      assertTrue(cursor.moveToFirstChild());
      assertTrue(cursor.moveToRightSibling());
      final long x = cursor.getNodeKey();
      assertTrue(writer.moveTo(r));
      assertTrue(cursor.moveToLastChild());
      ((XmlNodeTrx) writer).moveSubtreeToFirstChild(x);
    });
    // r loses one record (a and b merge), dst gains one, and r's depth ancestors lose one each: depth +
    // 2.
    work.assertExactly(COUNT_MODIFICATIONS, depth + 2,
        "dst, r and r's ancestors change; the common ancestor r MUST be modified because the merge removed a record");
  }

  static Stream<Arguments> xmlDepths() {
    return Stream.of(Arguments.of(1), Arguments.of(2), Arguments.of(8));
  }

  // ---------------------------------------------------------------------------------------------
  // Clause 3
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest(name = "{0} depth {1}")
  @MethodSource("cases")
  @CountPlanned(step = CountSteps.COUNTS, value = "TXN-907")
  @DisplayName("TXN-907 clause 3: value, same-kind, name, attribute and namespace operations modify no count")
  void countNeutralOperationsModifyNothing(final CountModel model, final int depth) throws Exception {
    CountSeam.requireDiagnostics("TXN-907");
    final String document = model == CountModel.JSON
        ? fixture(model, 9).replaceFirst("\\[\\]", "{\"k\":1}")
        : fixture(model, 9).replaceFirst("<z/>", "<z a=\"1\" xmlns:p=\"urn:p\">t</z>");
    final Path database = create(model, CountModel.Settings.COUNTS_NONE, document, model + "-c3-" + depth);
    final Consumer<NodeTrx> toLeafContainer = writer -> {
      container(writer, depth);
      assertTrue(((NodeCursor) writer).moveToFirstChild());
    };
    if (model == CountModel.JSON) {
      capture(model, database, toLeafContainer, writer -> ((JsonNodeTrx) writer).setNumberValue(9)).assertZero(
          COUNT_MODIFICATIONS, "a value update modified a count");
      final Consumer<NodeTrx> toMember = writer -> {
        container(writer, 9);
        assertTrue(((NodeCursor) writer).moveToLastChild());
        assertTrue(((NodeCursor) writer).moveToFirstChild());
      };
      capture(model, database, toMember,
          writer -> ((JsonNodeTrx) writer).replaceObjectRecordValue(new NumberValue(2))).assertZero(COUNT_MODIFICATIONS,
              "a same-kind scalar replacement modified a count");
      capture(model, database, toMember, writer -> ((JsonNodeTrx) writer).setObjectKeyName("renamed")).assertZero(
          COUNT_MODIFICATIONS, "a name change modified a count");
      return;
    }
    final Consumer<NodeTrx> toZ = writer -> {
      container(writer, 9);
      assertTrue(((NodeCursor) writer).moveToLastChild());
    };
    capture(model, database, toZ, writer -> ((XmlNodeTrx) writer).setName(new QNm("renamed"))).assertZero(
        COUNT_MODIFICATIONS, "a name change modified a count");
    capture(model, database, toZ, writer -> ((XmlNodeTrx) writer).insertAttribute(new QNm("b"), "2")).assertZero(
        COUNT_MODIFICATIONS, "an attribute insert modified a count");
    capture(model, database, toZ, writer -> {
      assertTrue(((XmlNodeTrx) writer).moveToAttribute(0));
      writer.remove();
    }).assertZero(COUNT_MODIFICATIONS, "an attribute removal modified a count");
    capture(model, database, toZ, writer -> {
      assertTrue(((XmlNodeTrx) writer).moveToAttribute(0));
      ((XmlNodeTrx) writer).setValue("3");
    }).assertZero(COUNT_MODIFICATIONS, "an attribute value change modified a count");
    capture(model, database, toZ,
        writer -> ((XmlNodeTrx) writer).insertNamespace(new QNm("urn:q", "q", ""))).assertZero(COUNT_MODIFICATIONS,
            "a namespace insert modified a count");
    capture(model, database, toZ, writer -> {
      assertTrue(((XmlNodeTrx) writer).moveToNamespace(0));
      writer.remove();
    }).assertZero(COUNT_MODIFICATIONS, "a namespace removal modified a count");
    capture(model, database, toZ, writer -> {
      assertTrue(((NodeCursor) writer).moveToFirstChild());
      ((XmlNodeTrx) writer).setValue("changed");
    }).assertZero(COUNT_MODIFICATIONS, "a non-empty text update modified a count");
    // An empty-text update removes a record and obeys clause 2: z sits at depth 10, its text at 11.
    capture(model, database, toZ, writer -> {
      assertTrue(((NodeCursor) writer).moveToFirstChild());
      ((XmlNodeTrx) writer).setValue("");
    }).assertExactly(COUNT_MODIFICATIONS, 11, "removing the text at depth 11 modifies its 11 ancestors once each");
  }
}
