/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.counts.CountReference.Position;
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
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * TXN-905 (commit boundaries inside an import): JSON and XML imports that auto-commit every 1,000
 * and every 7 records, and under KEEP_OPEN_ASYNC_COMMIT, with {@code hashKind} NONE and ROLLING.
 * After the import, and again after a cold reopen, every intermediate revision is opened read-only:
 * each container's count must equal the oracle on that revision's content and, with ROLLING, each
 * hash must equal a per-operation reference that inserted the same prefix and committed
 * ({@link CountReference#assertRevisionEqualsOneAtATime}). The record-modification counter must
 * show at most one count modification per container of the affected chain at each
 * boundary.
 *
 * <p>
 * Cases: child mode into an existing empty container and into the depth-3 host anchor, sibling
 * modes in both directions, skipped-root forests with scalar and container roots (a commit between
 * roots, a commit while a root is still open, an empty forest), frontier cases with fused primitive
 * members committed after a child closes and after its next sibling changes its links, and an XML
 * boundary published after attribute or namespace insertion before any structural child closes. The
 * C/D and count-only-ancestor fixtures of TXN-904 are in {@link ImportPinRegionConformanceTest},
 * the tiny-reservation boundaries in {@link ImportReservationExhaustionConformanceTest}.
 *
 * <p>
 * Written from {@code spec/TXN-transactions-durability.md} alone, before the implementation
 * (CONV-103); planned at descendant-count step 3 ({@link CountSteps#STREAMING}).
 */
final class ImportCommitBoundaryConformanceTest {

  @TempDir
  Path temporary;

  /** How the import publishes intermediate revisions. */
  enum Publishing {
    EVERY_1000(1_000, AfterCommitState.KEEP_OPEN), EVERY_7(7, AfterCommitState.KEEP_OPEN), ASYNC_COMMIT(1_000,
        AfterCommitState.KEEP_OPEN_ASYNC_COMMIT);

    final int maxNodeCount;

    final AfterCommitState state;

    Publishing(final int maxNodeCount, final AfterCommitState state) {
      this.maxNodeCount = maxNodeCount;
      this.state = state;
    }
  }

  /**
   * One import shape: a document, whether its wrapper is skipped, and a position at the host anchor.
   */
  record Shape(String name, CountModel model, String document, boolean skipRoot, Position position) {
    @Override
    public String toString() {
      return model + " " + name + " " + position;
    }
  }

  static List<Shape> shapes() {
    final List<Shape> shapes = new ArrayList<>();
    final String json =
        "[" + "{\"a\":{},\"s\":\"x\",\"n\":1,\"t\":true,\"z\":null,\"arr\":[1,[2],{}]},".repeat(400) + "1]";
    final String xml = "<w>" + "<r a=\"1\" xmlns:p=\"urn:p\"><p:c b=\"2\"/>t<!--k--><e/></r>".repeat(400) + "</w>";
    for (final Position position : Position.values()) {
      shapes.add(new Shape("objects", CountModel.JSON, json, false, position));
      shapes.add(new Shape("forest", CountModel.JSON, json, true, position));
    }
    shapes.add(new Shape("scalar forest", CountModel.JSON, "[" + "1,\"s\",true,null,".repeat(600) + "2]", true,
        Position.FIRST_CHILD));
    shapes.add(new Shape("empty forest", CountModel.JSON, "[]", true, Position.LAST_CHILD));
    shapes.add(new Shape("empty skipped roots", CountModel.JSON, "[" + "{},[],".repeat(600) + "{}]", true,
        Position.RIGHT_SIBLING));
    for (final Position position : new Position[] {Position.FIRST_CHILD, Position.LEFT_SIBLING,
        Position.RIGHT_SIBLING}) {
      shapes.add(new Shape("attributes and namespaces before children", CountModel.XML, xml, false, position));
    }
    shapes.add(new Shape("attributes only", CountModel.XML,
        "<r a=\"1\" b=\"2\" c=\"3\" xmlns:p=\"urn:p\" xmlns:q=\"urn:q\" d=\"4\" e=\"5\" f=\"6\" g=\"7\"><x/></r>",
        false, Position.FIRST_CHILD));
    return shapes;
  }

  static Stream<Arguments> cases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final Shape shape : shapes()) {
      for (final Publishing publishing : Publishing.values()) {
        for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
          cases.add(Arguments.of(shape, publishing, settings));
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("cases")
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-905", "TXN-901", "TXN-903"})
  @DisplayName("TXN-905: every intermediate revision of an import holds exact counts and per-operation hashes")
  void everyIntermediateRevisionIsExact(final Shape shape, final Publishing publishing,
      final CountModel.Settings settings) throws Exception {
    CountSeam.requireDiagnostics("TXN-905");
    final CountModel model = shape.model();
    final Path directory = Files.createDirectories(temporary.resolve("actual"));
    final Path database = model.create(directory, settings);
    final int boundaries;
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, CountReference.host(model));
        writer.commit();
      }
      try (final NodeTrx writer = session.beginNodeTrx(publishing.maxNodeCount, publishing.state)) {
        CountReference.moveToHostAnchor(writer);
        CountSeam.resetDiagnostics();
        StreamingImportEquivalenceConformanceTest.streamAt(model, writer, shape.document(), shape.position(),
            shape.skipRoot());
        writer.commit();
        writer.awaitPendingAsyncCommit();
        final long[] modified = CountSeam.containerCountModifiedKeys();
        boundaries = session.getMostRecentRevisionNumber() - 1;
        if (shape.name().equals("empty forest")
            || shape.name().equals("attributes only") && publishing != Publishing.EVERY_7) {
          assertEquals(1, boundaries, "the tiny import publishes only its final revision");
        } else {
          assertTrue(boundaries > 1, "the import crossed " + publishing.maxNodeCount + " mutations");
        }
        final long[][] modifications = CountSeam.containerCountModifiedKeysByImportBoundary();
        assertEquals(boundaries, modifications.length, "one diagnostic group per published import boundary");
        final LongArrayList recorded = new LongArrayList();
        for (int boundary = 0; boundary < modifications.length; boundary++) {
          final long[] keys = modifications[boundary];
          assertEquals(keys.length, new LongOpenHashSet(keys).size(),
              shape + ": each container is modified at most once at boundary " + (boundary + 1));
          recorded.addElements(recorded.size(), keys);
        }
        assertEquals(new LongArrayList(modified), recorded, "every count modification belongs to its import boundary");
      }
      final int head = session.getMostRecentRevisionNumber();
      for (int revision = 2; revision <= head; revision++) {
        try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          model.assertExact(reader, shape + " revision " + revision + " before reopen");
        }
      }
    }
    model.assertEveryRevisionExactAfterColdReopen(database, shape + " " + publishing + " " + settings);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      final int head = session.getMostRecentRevisionNumber();
      for (int revision = 2; revision <= head; revision++) {
        CountReference.assertRevisionEqualsOneAtATime(model, settings, database, revision, shape.position(),
            temporary.resolve("reference"));
      }
    }
  }
}
