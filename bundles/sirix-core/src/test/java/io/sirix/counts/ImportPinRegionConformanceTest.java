/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.counts.CountReference.Position;
import io.sirix.service.json.shredder.JsonShredder;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-904's intent-log mechanics (ImportPinRegionConformance of the Verify entry): pages holding
 * active-path frontier records join the pinned region ({@code PINNED_GENERATION}) at background or
 * storage-epoch flushes and survive them unwritten; a boundary leaf's page stays pinned until its
 * last relink; the C/D fixture keeps C's page resident across an auto-commit and writer
 * reinstantiation; a count-only pre-existing ancestor stays pinned across flushes and commit
 * boundaries; every supported insertion mode keeps the complete active path; pins and unpins are
 * O(flushes x maximum depth); released slots and forwarding entries are bounded by the maximum
 * depth, independent of the object count.
 *
 * <p>
 * Page references taken before an unpin are internal to the writer and have no public handle; their
 * resolution through the forwarding link is observed through what it guarantees: every record the
 * import wrote reads back, through the writer before commit and through a reader after cold reopen,
 * equal to the one-at-a-time reference. The exclusion of structural pins (IndirectPages, HOT pages,
 * overflow-blocked KeyValueLeafPages) from the cap is observed as the frontier peak staying within
 * the reservation while such pages exist; the test does not force a structural pin.
 *
 * <p>
 * Written from {@code spec/TXN-transactions-durability.md} alone, before the implementation
 * (CONV-103); planned at descendant-count step 3 ({@link CountSteps#STREAMING}).
 */
@Isolated
final class ImportPinRegionConformanceTest {

  @TempDir
  Path temporary;

  @AfterEach
  void restore() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
  }

  /**
   * Builds {@code host}, runs {@code importer} in a writer with the given auto-commit threshold under
   * a small storage-epoch bound, and asserts a fitting import (zero re-reads, no warning), exact
   * counts in every revision after cold reopen, and the final revision equal to the one-at-a-time
   * reference built by {@code reference} on a second copy of the host.
   */
  private void runFitting(final CountModel model, final CountModel.Settings settings, final String host,
      final int autoCommit, final Consumer<NodeTrx> importer, final Consumer<NodeTrx> reference, final String name)
      throws Exception {
    CountSeam.requireDiagnostics("TXN-904");
    final Path actual = model.create(Files.createDirectories(temporary.resolve(name)), settings);
    final Path expected = model.create(Files.createDirectories(temporary.resolve(name + "-ref")), settings);
    for (final Path database : List.of(actual, expected)) {
      try (final Database<?> db = model.open(database);
          final ResourceSession<?, ?> session = model.session(db);
          final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, host);
        writer.commit();
      }
    }
    StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    try (final Database<?> db = model.open(actual);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = model.writer(session, autoCommit, AfterCommitState.KEEP_OPEN);
        final ImportProbe probe = ImportProbe.start()) {
      importer.accept(writer);
      writer.commit();
      probe.assertFits(name);
      assertTrue(CountSeam.importPinEvents() > 0, name + ": frontier pages were pinned at flushes");
    }
    StorageEpochTestSupport.setPlainTransactionBound(0);
    try (final Database<?> db = model.open(expected);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      reference.accept(writer);
      writer.commit();
    }
    model.assertEveryRevisionExactAfterColdReopen(actual, name);
    Databases.clearGlobalCaches();
    try (final Database<?> a = model.open(actual);
        final ResourceSession<?, ?> as = model.session(a);
        final NodeReadOnlyTrx imported = as.beginNodeReadOnlyTrx();
        final Database<?> e = model.open(expected);
        final ResourceSession<?, ?> es = model.session(e);
        final NodeReadOnlyTrx replayed = es.beginNodeReadOnlyTrx()) {
      CountReference.assertSameCountsAndHashes(model, imported, replayed, settings.hashKind == HashType.ROLLING,
          name + ": final revision against one-at-a-time insertion");
    }
  }

  /**
   * Replays {@code document}'s roots (skipping its wrapper when asked) at {@code position} of the
   * cursor.
   */
  private Consumer<NodeTrx> replayOf(final CountModel model, final String document, final boolean skip,
      final Position position, final Consumer<NodeTrx> moveToAnchor, final String name) throws Exception {
    final Path corpus =
        model.create(Files.createDirectories(temporary.resolve(name + "-corpus")), CountModel.Settings.COUNTS_NONE);
    try (final Database<?> db = model.open(corpus);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      model.importAsFirstChild(writer, document);
      writer.commit();
    }
    return writer -> {
      try (final Database<?> db = model.open(corpus);
          final ResourceSession<?, ?> session = model.session(db);
          final NodeReadOnlyTrx source = session.beginNodeReadOnlyTrx()) {
        moveToAnchor.accept(writer);
        CountReference.replay(model, writer, source, roots(source, skip), position);
      }
    };
  }

  private static LongArrayList roots(final NodeReadOnlyTrx source, final boolean skip) {
    final NodeCursor cursor = (NodeCursor) source;
    cursor.moveToDocumentRoot();
    assertTrue(cursor.moveToFirstChild());
    final LongArrayList roots = new LongArrayList();
    if (!skip) {
      roots.add(cursor.getNodeKey());
      return roots;
    }
    if (cursor.moveToFirstChild()) {
      do {
        roots.add(cursor.getNodeKey());
      } while (cursor.moveToRightSibling());
    }
    return roots;
  }

  // ---------------------------------------------------------------------------------------------
  // A boundary leaf B before which a forest is inserted
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(value = CountModel.Settings.class, names = {"COUNTS_NONE", "COUNTS_ROLLING"})
  @CountPlanned(step = CountSteps.STREAMING, value = "TXN-904")
  @DisplayName("TXN-904: a forest inserted before leaf B keeps B's page pinned until its final relink, zero re-reads")
  void boundaryLeafStaysPinnedUntilItsLastRelink(final CountModel.Settings settings) throws Exception {
    // B is the last leaf of a page holding no open container: the host's array holds 2,000 leaves.
    final String host = "[" + "0,".repeat(1_999) + "\"B\"]";
    final String forest = "[" + CountCorpora.arrayOfObjects(CountModel.JSON, 30_000) + ",1,{\"z\":[]}]";
    final Consumer<NodeTrx> moveToB = writer -> {
      CountModel.moveToTopLevel(writer);
      assertTrue(((NodeCursor) writer).moveToLastChild());
    };
    runFitting(CountModel.JSON, settings, host, 0, writer -> {
      moveToB.accept(writer);
      ((JsonNodeTrx) writer).insertSubtreeAsLeftSibling(JsonShredder.createStringReader(forest), JsonNodeTrx.Commit.NO,
          JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.YES);
    }, replayOf(CountModel.JSON, forest, true, Position.LEFT_SIBLING, moveToB, "B-" + settings),
        "boundary-B-" + settings);
  }

  // ---------------------------------------------------------------------------------------------
  // The C/D fixture: C closes as the auto-commit threshold is reached, D's preflight commits
  // ---------------------------------------------------------------------------------------------

  static Stream<Arguments> cdCases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
      // C holds 4,000 fused members plus itself; thresholds around its size make one of them land the
      // auto-commit exactly between C's close and D's insertion preflight.
      for (final int threshold : new int[] {4_000, 4_001, 4_002}) {
        cases.add(Arguments.of(settings, threshold));
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} threshold={1}")
  @MethodSource("cdCases")
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-904", "TXN-905", "TXN-903"})
  @DisplayName("TXN-904: C's page stays resident across D's preflight commit and writer reinstantiation, zero re-reads")
  void cdFixtureKeepsTheLeftNeighbourResident(final CountModel.Settings settings, final int threshold)
      throws Exception {
    final StringBuilder c = new StringBuilder("{");
    for (int i = 0; i < 4_000; i++) {
      c.append(i == 0
          ? ""
          : ",")
       .append("\"m")
       .append(i)
       .append("\":")
       .append(i);
    }
    final String forest = "[" + c.append('}') + ",{\"d\":1}]";
    final Consumer<NodeTrx> moveToP = writer -> {
      CountModel.moveToTopLevel(writer);
      assertTrue(((NodeCursor) writer).moveToFirstChild());
    };
    runFitting(CountModel.JSON, settings, "[[]]", threshold, writer -> {
      moveToP.accept(writer);
      ((JsonNodeTrx) writer).insertSubtreeAsFirstChild(JsonShredder.createStringReader(forest), JsonNodeTrx.Commit.NO,
          JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.YES);
    }, replayOf(CountModel.JSON, forest, true, Position.FIRST_CHILD, moveToP, "CD-" + settings + threshold),
        "cd-" + settings + "-" + threshold);
  }

  // ---------------------------------------------------------------------------------------------
  // A count-only pre-existing ancestor A above P, across flushes and intermediate commits
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-904", "TXN-905"})
  @DisplayName("TXN-904: a count-only ancestor's page stays pinned across flushes and commits; exact; zero re-reads")
  void countOnlyAncestorStaysPinnedAcrossCommits(final CountModel model) throws Exception {
    // A (the top-level container) fills its own pages with leaves before P, so P sits on another page.
    final String host = model == CountModel.JSON
        ? "[" + "0,".repeat(2_000) + "[]]"
        : "<A>" + "<l/>".repeat(2_000) + "<P/></A>";
    // JSON imports the array's objects as a skipped-root forest; XML imports one wide element.
    final String forest = CountCorpora.arrayOfObjects(model, 40_000);
    final Consumer<NodeTrx> moveToP = writer -> {
      CountModel.moveToTopLevel(writer);
      assertTrue(((NodeCursor) writer).moveToLastChild());
    };
    runFitting(model, CountModel.Settings.COUNTS_NONE, host, 10_000, writer -> {
      moveToP.accept(writer);
      if (model == CountModel.JSON) {
        ((JsonNodeTrx) writer).insertSubtreeAsFirstChild(JsonShredder.createStringReader(forest), JsonNodeTrx.Commit.NO,
            JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.YES);
      } else {
        model.importAsFirstChild(writer, forest);
      }
    }, replayOf(model, forest, model == CountModel.JSON, Position.FIRST_CHILD, moveToP, "A-" + model),
        "count-only-A-" + model);
  }

  // ---------------------------------------------------------------------------------------------
  // Every supported insertion mode keeps the complete active path
  // ---------------------------------------------------------------------------------------------

  static Stream<Arguments> modeCases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final CountModel model : CountModel.values()) {
      for (final Position position : model == CountModel.JSON
          ? Position.values()
          : new Position[] {Position.FIRST_CHILD, Position.LEFT_SIBLING, Position.RIGHT_SIBLING}) {
        cases.add(Arguments.of(model, position));
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("modeCases")
  @CountPlanned(step = CountSteps.STREAMING, value = "TXN-904")
  @DisplayName("TXN-904: every insertion mode keeps the active path; pins and unpins are O(flushes x maximum depth)")
  void everyModeKeepsTheActivePath(final CountModel model, final Position position) throws Exception {
    final String chain = CountCorpora.chain(model, 16, 1_200);
    final String name = "mode-" + model + "-" + position;
    final int[] flushes = new int[1];
    runFitting(model, CountModel.Settings.COUNTS_ROLLING, CountReference.host(model), 0, writer -> {
      CountReference.moveToHostAnchor(writer);
      StreamingImportEquivalenceConformanceTest.streamAt(model, writer, chain, position, false);
      flushes[0] = StorageEpochTestSupport.rotatedEpochs(writer);
      final long maximumDepth = 3 + 16 + 2;
      assertTrue(flushes[0] > 0, "the import spilled");
      assertTrue(CountSeam.importPinEvents() <= (flushes[0] + 1L) * maximumDepth,
          "pin events are O(flushes x maximum depth): " + CountSeam.importPinEvents());
      assertTrue(CountSeam.importUnpinEvents() <= (flushes[0] + 1L) * maximumDepth,
          "unpin events are O(flushes x maximum depth): " + CountSeam.importUnpinEvents());
      assertTrue(CountSeam.importUnpinEvents() > 0, "pages that no longer hold a frontier record leave the region");
    }, replayOf(model, chain, false, position, CountReference::moveToHostAnchor, name), name);
  }

  // ---------------------------------------------------------------------------------------------
  // Bookkeeping bounded by the maximum depth, independent of the object count
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest(name = "flushes={0}")
  @ValueSource(booleans = {false, true})
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-904", "TXN-907"})
  @DisplayName("TXN-904: pinned-region slots and forwarding entries stay O(maximum depth), independent of object count")
  void bookkeepingIsIndependentOfTheObjectCount(final boolean flushes) throws Exception {
    CountSeam.requireDiagnostics("TXN-904");
    final int[] slots = new int[2];
    final int[] forwarding = new int[2];
    final int[] objects = {200, 800};
    for (int i = 0; i < 2; i++) {
      final Path database = CountModel.JSON.create(
          Files.createDirectories(temporary.resolve("wide-" + flushes + objects[i])), CountModel.Settings.COUNTS_NONE);
      if (flushes) {
        StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
      }
      try (final Database<?> db = CountModel.JSON.open(database);
          final ResourceSession<?, ?> session = CountModel.JSON.session(db);
          final NodeTrx writer = session.beginNodeTrx();
          final ImportProbe probe = ImportProbe.start()) {
        // Each object spans several record pages: 3,000 fused members.
        CountModel.JSON.importAsFirstChild(writer, CountCorpora.shallowWideObjects(objects[i], 3_000));
        slots[i] = CountSeam.importPinnedSlotsLive();
        forwarding[i] = CountSeam.importForwardingEntriesLive();
        writer.commit();
        probe.assertFits("shallow wide objects, " + objects[i]);
      }
      StorageEpochTestSupport.setPlainTransactionBound(0);
    }
    final int maximumDepth = 3 + 2;
    assertTrue(slots[0] <= maximumDepth + 2 && slots[1] <= maximumDepth + 2,
        "pinned slots are O(maximum depth): " + slots[0] + ", " + slots[1]);
    assertTrue(forwarding[0] <= maximumDepth + 2 && forwarding[1] <= maximumDepth + 2,
        "forwarding entries are O(maximum depth): " + forwarding[0] + ", " + forwarding[1]);
    assertEquals(slots[0], slots[1], "four times the objects keeps the same pinned-slot bookkeeping");
    assertEquals(forwarding[0], forwarding[1], "four times the objects keeps the same forwarding bookkeeping");
  }
}
