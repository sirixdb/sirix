package io.sirix.index.path.summary;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.io.StorageType;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonResourceCopy;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The path summary a write transaction holds across its commits is the committed one.
 *
 * <p>
 * A transaction keeps its path summary from one commit to the next instead of reading it again.
 * What it then holds must be, node for node, what a reader of the committed revision reads; the
 * oracle here is that reader, which decodes the stored summary on its own.
 */
final class PathSummaryAcrossCommitsTest {

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /**
   * What the transaction holds after its commits is what a reader of the committed revision reads:
   * the same paths, names, kinds, levels, parents and reference counts.
   */
  @Test
  void theSummaryATransactionHoldsAfterItsCommitsIsTheCommittedOne() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("data")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .buildPathSummary(true)
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession("data");
          final JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":[1],\"b\":{\"c\":2},\"d\":3}"),
            JsonNodeTrx.Commit.NO);
        trx.commit();
        assertEquals(committedSummary(session), summaryOf(trx.getPathSummary()));

        // A new path, in the epoch after a commit.
        moveToField(trx, "b");
        trx.insertObjectRecordAsFirstChild("e", new NumberValue(4));
        trx.commit();
        assertEquals(committedSummary(session), summaryOf(trx.getPathSummary()));

        // A renamed path with a path below it.
        moveToField(trx, "b");
        trx.setObjectKeyName("renamed");
        trx.commit();
        assertEquals(committedSummary(session), summaryOf(trx.getPathSummary()));

        // A removed path.
        moveToField(trx, "d");
        trx.remove();
        trx.commit();
        assertEquals(committedSummary(session), summaryOf(trx.getPathSummary()));

        // A commit that changes no path, then one that does.
        trx.commit();
        moveToField(trx, "a");
        trx.insertNumberValueAsFirstChild(5);
        trx.commit();
        assertEquals(committedSummary(session), summaryOf(trx.getPathSummary()));

        // A rollback discards what the transaction holds; the summary is the committed one again.
        moveToField(trx, "a");
        trx.setObjectKeyName("discarded");
        trx.rollback();
        assertEquals(committedSummary(session), summaryOf(trx.getPathSummary()));
      }
    }
  }

  /**
   * A revision import writes path records itself rather than through the transaction's summary. After
   * a copy of a whole history the destination's summary of every revision is the source's, and the
   * transaction that did the copy holds the committed summary: right after the copy, after each of
   * its own later commits, and as a reopened database reads it.
   */
  @Test
  void theSummaryHeldAfterAHistoryCopyAndLaterCommitsIsTheCommittedOne() {
    final Path sourcePath = directory.resolve("source");
    final Path destinationPath = directory.resolve("destination");
    Databases.createJsonDatabase(new DatabaseConfiguration(sourcePath));
    Databases.createJsonDatabase(new DatabaseConfiguration(destinationPath));
    final List<List<String>> sourceSummaries = new ArrayList<>();
    final List<List<String>> destinationSummaries = new ArrayList<>();
    try (final Database<JsonResourceSession> source = Databases.openJsonDatabase(sourcePath);
        final Database<JsonResourceSession> destination = Databases.openJsonDatabase(destinationPath)) {
      source.createResource(resourceWithPathSummary());
      destination.createResource(resourceWithPathSummary());
      try (final JsonResourceSession sourceSession = source.beginResourceSession("data")) {
        try (final JsonNodeTrx trx = sourceSession.beginNodeTrx()) {
          trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":[1],\"b\":{\"c\":2},\"d\":3}"),
              JsonNodeTrx.Commit.NO);
          trx.commit();
          moveToField(trx, "b");
          trx.insertObjectRecordAsFirstChild("e", new NumberValue(4));
          trx.commit();
          moveToField(trx, "b");
          trx.setObjectKeyName("renamed");
          trx.commit();
          moveToField(trx, "d");
          trx.remove();
          trx.commit();
        }
        final int copied = sourceSession.getMostRecentRevisionNumber();
        for (int revision = 1; revision <= copied; revision++) {
          sourceSummaries.add(summaryAt(sourceSession, revision));
        }

        try (final JsonResourceSession session = destination.beginResourceSession("data");
            final JsonNodeReadOnlyTrx first = sourceSession.beginNodeReadOnlyTrx(1);
            final JsonNodeTrx trx = session.beginNodeTrx()) {
          new JsonResourceCopy.Builder(trx, first, InsertPosition.AS_FIRST_CHILD).commitAfterwards()
                                                                                 .copyAllRevisionsUpToMostRecent()
                                                                                 .build()
                                                                                 .call();
          assertEquals(copied, session.getMostRecentRevisionNumber());
          for (int revision = 1; revision <= copied; revision++) {
            assertEquals(sourceSummaries.get(revision - 1), summaryAt(session, revision),
                "revision " + revision + " of the copy must have the source's path summary");
          }
          assertEquals(sourceSummaries.get(copied - 1), summaryOf(trx.getPathSummary()),
              "after the copy the transaction must hold the last copied summary");

          // The transaction's own commits after the copy: a new path, then a changed count.
          moveToField(trx, "renamed");
          trx.insertObjectRecordAsFirstChild("f", new NumberValue(6));
          trx.commit();
          assertEquals(committedSummary(session), summaryOf(trx.getPathSummary()));
          moveToField(trx, "a");
          trx.insertNumberValueAsFirstChild(7);
          trx.commit();
          assertEquals(committedSummary(session), summaryOf(trx.getPathSummary()));
          moveToField(trx, "a");
          trx.remove();
          trx.commit();
          assertEquals(committedSummary(session), summaryOf(trx.getPathSummary()));

          for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
            destinationSummaries.add(summaryAt(session, revision));
          }
          assertEquals(copied + 3, destinationSummaries.size());
          assertEquals(destinationSummaries.getLast(), summaryOf(trx.getPathSummary()));
        }
      }
    }

    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> destination = Databases.openJsonDatabase(destinationPath);
        final JsonResourceSession session = destination.beginResourceSession("data")) {
      assertEquals(destinationSummaries.size(), session.getMostRecentRevisionNumber());
      for (int revision = 1; revision <= destinationSummaries.size(); revision++) {
        assertEquals(destinationSummaries.get(revision - 1), summaryAt(session, revision),
            "revision " + revision + " must read after a reopen as it read before it");
      }
      try (final JsonNodeTrx trx = session.beginNodeTrx()) {
        assertEquals(destinationSummaries.getLast(), summaryOf(trx.getPathSummary()));
      }
    }
  }

  @Test
  void statisticsLookupsFollowCommittedReplacements() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("data")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .buildPathSummary(true)
                                                   .buildPathStatistics(true)
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession("data")) {
        try (final JsonNodeTrx trx = session.beginNodeTrx()) {
          trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"v\":1}"), JsonNodeTrx.Commit.NO);
          trx.commit();
        }
        try (final PathSummaryReader old = session.openPathSummary(1);
            final JsonNodeTrx trx = session.beginNodeTrx()) {
          assertStatistics(old, 1);
          assertStatistics(trx.getPathSummary(), 1);
          for (int value = 2; value <= 3; value++) {
            moveToField(trx, "v");
            trx.setNumberValue(value);
            trx.commit();
            final PathSummaryReader held = trx.getPathSummary();
            assertStatistics(held, value);
            try (final PathSummaryReader borrowed = held.lendTo(session.createStorageEngineReader());
                final PathSummaryReader stored = session.openPathSummary()) {
              assertStatistics(borrowed, value);
              assertStatistics(stored, value);
            }
            assertStatistics(old, 1);
          }
        }
      }
    }
  }

  private static void assertStatistics(final PathSummaryReader reader, final long expected) {
    final List<PathNode> matches = reader.findPathsByLocalName("v");
    assertEquals(1, matches.size());
    final PathNode local = matches.getFirst();
    final PathNode named = reader.matchLevel(new QNm("v"), 1, local.getPathKind()).orElseThrow();
    assertTrue(reader.moveTo(local.getNodeKey()));
    assertEquals(expected, reader.getPathNode().getStatsSum(), "JAPI-114: keyed statistics");
    assertEquals(expected, local.getStatsSum(), "JAPI-114: local-name statistics");
    assertEquals(expected, named.getStatsSum(), "JAPI-114: QName/level statistics");
    assertEquals(1, local.getStatsValueCount());
    assertEquals(1, named.getStatsValueCount());
  }

  private static ResourceConfiguration resourceWithPathSummary() {
    return ResourceConfiguration.newBuilder("data")
                                .storageType(StorageType.FILE_CHANNEL)
                                .buildPathSummary(true)
                                .build();
  }

  private static void moveToField(final JsonNodeTrx trx, final String name) {
    trx.moveToDocumentRoot();
    assertTrue(trx.moveToFirstChild());
    assertTrue(trx.moveToFirstChild());
    while (!name.equals(trx.getName().getLocalName())) {
      assertTrue(trx.moveToRightSibling(), "no field named " + name);
    }
  }

  private static List<String> committedSummary(final JsonResourceSession session) {
    return summaryAt(session, session.getMostRecentRevisionNumber());
  }

  private static List<String> summaryAt(final JsonResourceSession session, final int revision) {
    try (final PathSummaryReader reader = session.openPathSummary(revision)) {
      return summaryOf(reader);
    }
  }

  /** One line per path node in document order; the cursor is put back where it was. */
  private static List<String> summaryOf(final PathSummaryReader reader) {
    final long saved = reader.getNodeKey();
    final List<String> lines = new ArrayList<>();
    reader.moveToDocumentRoot();
    final DescendantAxis axis = new DescendantAxis(reader);
    while (axis.hasNext()) {
      axis.nextLong();
      final PathNode node = reader.getPathNode();
      lines.add(node.getNodeKey() + " parent=" + node.getParentKey() + " level=" + node.getLevel() + " kind="
          + node.getPathKind() + " name=" + reader.getName() + " references=" + node.getReferences() + " path="
          + reader.getPath());
    }
    reader.moveTo(saved);
    return lines;
  }
}
