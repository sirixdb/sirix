package io.sirix.budget;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.index.aggregate.DerivedIndexTestSupport;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.File;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The pages a publication of one record reads, after few and after many publications of the same
 * store.
 *
 * <p>
 * A publication brings the aggregate trees of the derived resource up to one commit of one record.
 * It opens a writer of its own, so every page it needs comes from storage. What it needs is the
 * route of each key it puts, which is as long as the tree is high, and a neighbour's end where a
 * put extends the range of its leaf. It does not need the other leaves of the nodes on that route:
 * nothing changed them, and they were checked when they were written. A check that reads them makes
 * the publication cost what the tree has of leaves beside its routes, which grows with every
 * publication that splits one (FMT-311 clause 3).
 * </p>
 */
@Verifies("FMT-311")
@Isolated
final class TemporalAggregatePublicationWorkBudgetTest {
  private static final WorkCounter PAGE_READS = EngineWorkCounters.SCRATCH_READ_BORROWS;

  private static final WorkCapture CAPTURE = WorkCapture.of(PAGE_READS);

  private static final String[] REGIONS = {"north", "south", "east", "west", "centre", "coast"};

  private static final int ROWS = 1_500;

  private static final int SHOPS = 200;

  /** The publications after which the pages of the next ones are counted. */
  private static final int[] MARKS = {200, 800, 2_000};

  /** How many publications are counted at each mark. */
  private static final int COUNTED = 20;

  /**
   * Pages which a later publication may read more than one after the first mark. The keys of the
   * aggregates ascend with the commits, so the tree gets higher where they are put, and a route and
   * the two edges an insert compares are as long as the tree is high: 43, 47 and 50 pages are read
   * after 200, 800 and 2,000 publications. With the checks which read every child of every node of
   * the route it was 43, 62 and 58; with leaves of two chunks, which the trees had then, 58, 94 and
   * 166 against 51, 51 and 65.
   */
  private static final int HIGHER_TREE = 10;

  private static final long FIRST_SECOND = Instant.parse("2024-01-01T00:00:00Z").getEpochSecond();

  private static final long LAST_SECOND = Instant.parse("2026-01-01T00:00:00Z").getEpochSecond();

  @TempDir
  File directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void aPublicationReadsNoMorePagesAfterManyOthers() throws Exception {
    final var path = directory.toPath().resolve("publications");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final long[] most = new long[MARKS.length];
    final long[] sum = new long[MARKS.length];
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("records")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .validTimePaths("lo", "hi")
                                                   .storeDiffs(false)
                                                   .buildPathSummary(true)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("records");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        final SplittableRandom random = new SplittableRandom(20261231L);
        final StringBuilder json = new StringBuilder(ROWS * 130).append('[');
        for (int row = 0; row < ROWS; row++) {
          if (row != 0) {
            json.append(',');
          }
          append(json, random);
        }
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
        final IndexDef projection = IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
            List.of(field("region"), field("shop"), field("cents"), field("lo"), field("hi")),
            List.of(Type.STR, Type.LON, Type.LON, Type.STR, Type.STR), 0, IndexDef.DbType.JSON);
        controller.createIndexes(Set.of(projection), writer);
        TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("region"), List.of("sum(cents)"));
        TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("shop"),
            List.of("sum(cents)", "min(cents)", "max(cents)"));
        final DerivedIndexMaintainer.Resource derived =
            Objects.requireNonNull(((AbstractResourceSession<?, ?>) session).getDerivedResource());
        derived.pause();
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        final long array = writer.getNodeKey();
        final long[] records = new long[ROWS];
        int count = 0;
        if (writer.moveToFirstChild()) {
          do {
            records[count++] = writer.getNodeKey();
          } while (writer.moveToRightSibling());
        }
        assertEquals(ROWS, count, "fixture: every record is a child of the array");
        writer.commit();
        publish(derived);

        final int last = MARKS[MARKS.length - 1] + COUNTED;
        int mark = 0;
        for (int publication = 1; publication <= last; publication++) {
          // One record goes and one comes, as a publication of the benchmark kit has it.
          final int victim = random.nextInt(ROWS);
          writer.moveTo(records[victim]);
          writer.remove();
          json.setLength(0);
          append(json, random);
          writer.moveTo(array);
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
          writer.moveTo(array);
          writer.moveToFirstChild();
          records[victim] = writer.getNodeKey();
          writer.commit();
          if (mark < MARKS.length && publication > MARKS[mark]) {
            final long reads = CAPTURE.run(() -> publish(derived)).of(PAGE_READS);
            most[mark] = Math.max(most[mark], reads);
            sum[mark] += reads;
            if (publication == MARKS[mark] + COUNTED) {
              mark++;
            }
          } else {
            publish(derived);
          }
        }
        derived.resume();
        DerivedIndexTestSupport.await(session);
      }
    }
    if (Boolean.getBoolean(WorkCapture.PRINT_PROPERTY)) {
      for (int mark = 0; mark < MARKS.length; mark++) {
        System.out.printf("TEMPORAL_AGGREGATE_PUBLICATION_READS after=%d mean=%.1f most=%d%n", MARKS[mark],
            sum[mark] / (double) COUNTED, most[mark]);
      }
    }
    assertTrue(sum[0] > 0, "the control: a publication reads its pages from storage");
    for (int mark = 1; mark < MARKS.length; mark++) {
      assertTrue(sum[mark] <= sum[0] + (long) HIGHER_TREE * COUNTED,
          "A publication after " + MARKS[mark] + " others must read the pages of its routes, as one after " + MARKS[0]
              + " does, and not the leaves beside them: " + COUNTED + " publications read " + sum[mark]
              + " pages, against " + sum[0] + " and " + HIGHER_TREE + " more for each because the tree is higher");
    }
  }

  private static void publish(final DerivedIndexMaintainer.Resource derived) {
    derived.drain();
    assertNull(derived.failure(), "the aggregates must follow the commit");
    assertEquals(0, derived.lag(), "the aggregates must be at the last commit");
  }

  private static void append(final StringBuilder json, final SplittableRandom random) {
    final long from = random.nextLong(FIRST_SECOND, LAST_SECOND);
    final long to = from + 1 + random.nextLong(400L * 86_400);
    json.append("{\"region\":\"")
        .append(REGIONS[random.nextInt(REGIONS.length)])
        .append("\",\"shop\":")
        .append(random.nextInt(SHOPS))
        .append(",\"cents\":")
        .append(100 + random.nextInt(500_000))
        .append(",\"lo\":\"")
        .append(Instant.ofEpochSecond(from))
        .append("\",\"hi\":\"")
        .append(Instant.ofEpochSecond(to))
        .append("\"}");
  }

  private static Path<QNm> field(final String name) {
    return Path.parse("/[]/" + name, PathParser.Type.JSON);
  }
}
