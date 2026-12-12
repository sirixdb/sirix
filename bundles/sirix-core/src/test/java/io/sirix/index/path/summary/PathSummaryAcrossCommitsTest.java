package io.sirix.index.path.summary;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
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
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonResourceCopy;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

  /**
   * The commit after a revision import reports the imported revision's paths. An import writes path
   * records without the transaction's summary writer, so that epoch hands its summary to nobody and
   * the epoch after it reads the committed summary from storage again. What a user sees of that is
   * the update diff of the first commit following the import: its deletion must carry the path the
   * node had in the imported revision. Two oracles, neither of them a path summary: the path the
   * fixture gives the node after its rename, and the field names read off the imported revision's own
   * document.
   */
  @Test
  void theCommitAfterARevisionImportReportsTheImportedRevisionsPaths() throws IOException {
    final Path sourcePath = directory.resolve("source");
    final Path destinationPath = directory.resolve("destination");
    Databases.createJsonDatabase(new DatabaseConfiguration(sourcePath));
    Databases.createJsonDatabase(new DatabaseConfiguration(destinationPath));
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
          trx.setObjectKeyName("renamed");
          trx.commit();
        }
        final int imported = sourceSession.getMostRecentRevisionNumber();

        try (final JsonResourceSession session = destination.beginResourceSession("data");
            final JsonNodeReadOnlyTrx first = sourceSession.beginNodeReadOnlyTrx(1);
            final JsonNodeTrx trx = session.beginNodeTrx()) {
          new JsonResourceCopy.Builder(trx, first, InsertPosition.AS_FIRST_CHILD).commitAfterwards()
                                                                                 .copyAllRevisionsUpToMostRecent()
                                                                                 .build()
                                                                                 .call();
          assertEquals(imported, session.getMostRecentRevisionNumber());

          moveToField(trx, "renamed");
          assertTrue(trx.moveToFirstChild(), "the renamed field must hold a field of its own");
          while (!trx.getKind().playsObjectKeyRole() || !"c".equals(trx.getName().getLocalName())) {
            assertTrue(trx.moveToRightSibling(), "no field named c below the renamed one");
          }
          final long deleted = trx.getNodeKey();
          trx.remove();
          trx.commit();

          final int committed = session.getMostRecentRevisionNumber();
          assertEquals(imported + 1, committed);
          final JsonObject deletion = soleDeletion(session, imported, committed);
          assertEquals(deleted, deletion.get("nodeKey").getAsLong());
          assertEquals("/renamed/c", deletion.get("path").getAsString(),
              "the path the deleted node had in the imported revision " + imported);
          try (final JsonNodeReadOnlyTrx old = session.beginNodeReadOnlyTrx(imported)) {
            assertEquals(List.of("renamed", "c"), fieldStepsTo(old, deleted),
                "the imported revision's own document gives the steps of the deleted node's path");
          }
        }
      }
    }
  }

  /**
   * The field names from the document root down to {@code nodeKey}, read off that revision itself.
   */
  private static List<String> fieldStepsTo(final JsonNodeReadOnlyTrx rtx, final long nodeKey) {
    assertTrue(rtx.moveTo(nodeKey), "node " + nodeKey + " must exist in that revision");
    final List<String> steps = new ArrayList<>();
    while (rtx.getKind() != NodeKind.JSON_DOCUMENT) {
      if (rtx.getKind().playsObjectKeyRole()) {
        steps.add(rtx.getName().getLocalName());
      }
      assertTrue(rtx.moveToParent());
    }
    Collections.reverse(steps);
    return steps;
  }

  /**
   * The one deletion of the persisted update-diff sidecar between the two revisions. The sidecar is
   * the resource's own generated output, written under
   * {@link ResourceConfiguration.ResourcePaths#UPDATE_OPERATIONS} and specified by
   * {@code docs/JSON_UPDATE_DIFFS.md}.
   */
  private static JsonObject soleDeletion(final JsonResourceSession session, final int oldRevision,
      final int newRevision) throws IOException {
    final Path sidecar = session.getResourceConfig()
                                .getResource()
                                .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath())
                                .resolve("diffFromRev" + oldRevision + "toRev" + newRevision + ".json");
    final JsonArray diffs = JsonParser.parseString(Files.readString(sidecar)).getAsJsonObject().getAsJsonArray("diffs");
    final List<JsonObject> deletions = new ArrayList<>();
    for (final JsonElement entry : diffs) {
      final JsonObject deletion = entry.getAsJsonObject().getAsJsonObject("delete");
      if (deletion != null) {
        deletions.add(deletion);
      }
    }
    assertEquals(1, deletions.size(), "exactly one deletion, in " + diffs);
    return deletions.getFirst();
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
        try (final PathSummaryReader old = session.openPathSummary(1); final JsonNodeTrx trx = session.beginNodeTrx()) {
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

  /**
   * A renamed path node answers to its new name and no longer to the old one. JAPI-114 requires every
   * path-summary lookup by key, QName, level or local name to observe the same current record, so
   * after a rename the four name routes must agree that the old name is gone, both in the
   * transaction's own summary and in the committed one. The oracle is that rule together with the
   * fixture, which gives the resource exactly one path named {@code a}.
   */
  @Test
  void nameLookupsFollowARenamedPathNode() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(resourceWithPathSummary());
      try (final JsonResourceSession session = database.beginResourceSession("data");
          final JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":{\"b\":1}}"), JsonNodeTrx.Commit.NO);
        trx.commit();

        // Warms the local-name index before the rename: it holds the QName sets themselves.
        final PathNode before = assertSolePathNamed(trx.getPathSummary(), "a");
        moveToField(trx, "a");
        trx.setObjectKeyName("renamed");

        assertEquals(before.getNodeKey(), assertSolePathNamed(trx.getPathSummary(), "renamed").getNodeKey());
        assertNoPathNamed(trx.getPathSummary(), "a", before.getLevel(), before.getPathKind());

        trx.commit();
        assertEquals(before.getNodeKey(), assertSolePathNamed(trx.getPathSummary(), "renamed").getNodeKey());
        assertNoPathNamed(trx.getPathSummary(), "a", before.getLevel(), before.getPathKind());
        try (final PathSummaryReader stored = session.openPathSummary()) {
          assertEquals(before.getNodeKey(), assertSolePathNamed(stored, "renamed").getNodeKey());
          assertNoPathNamed(stored, "a", before.getLevel(), before.getPathKind());
        }
      }
    }
  }

  /**
   * Renaming one path class leaves another that shares its name under that name. The fixture gives
   * the resource two paths named {@code a}, {@code /a} and {@code /keep/a}; renaming the first must
   * move only that one, so the name lookups still answer with the second.
   */
  @Test
  void renamingOnePathClassKeepsAnotherWithTheSameName() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(resourceWithPathSummary());
      try (final JsonResourceSession session = database.beginResourceSession("data");
          final JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":{\"b\":1},\"keep\":{\"a\":2}}"),
            JsonNodeTrx.Commit.NO);
        trx.commit();

        final PathNode top = pathNamedAtLevel(trx.getPathSummary(), "a", 1);
        final PathNode nested = pathNamedAtLevel(trx.getPathSummary(), "a", 2);
        moveToField(trx, "a");
        trx.setObjectKeyName("renamed");

        assertEquals(top.getNodeKey(), assertSolePathNamed(trx.getPathSummary(), "renamed").getNodeKey());
        assertEquals(nested.getNodeKey(), assertSolePathNamed(trx.getPathSummary(), "a").getNodeKey(),
            "the other path class keeps the name the rename took from its sibling");

        trx.commit();
        assertEquals(top.getNodeKey(), assertSolePathNamed(trx.getPathSummary(), "renamed").getNodeKey());
        assertEquals(nested.getNodeKey(), assertSolePathNamed(trx.getPathSummary(), "a").getNodeKey());
        try (final PathSummaryReader stored = session.openPathSummary()) {
          assertEquals(top.getNodeKey(), assertSolePathNamed(stored, "renamed").getNodeKey());
          assertEquals(nested.getNodeKey(), assertSolePathNamed(stored, "a").getNodeKey());
        }
      }
    }
  }

  /** The only path node of {@code localName}, as all four name routes of the summary report it. */
  private static PathNode assertSolePathNamed(final PathSummaryReader reader, final String localName) {
    final List<PathNode> matches = reader.findPathsByLocalName(localName);
    assertEquals(1, matches.size(), "JAPI-114: one path named " + localName + ", in " + matches);
    final PathNode node = matches.getFirst();
    assertTrue(reader.containsLocalName(localName), "JAPI-114: local-name existence of " + localName);
    assertEquals(node.getNodeKey(),
        reader.matchLevel(new QNm(localName), node.getLevel(), node.getPathKind()).orElseThrow().getNodeKey(),
        "JAPI-114: QName/level lookup of " + localName);
    assertTrue(reader.match(new QNm(localName), 0).get((int) node.getNodeKey()),
        "JAPI-114: QName lookup of " + localName);
    return node;
  }

  /** Asserts that no path node of {@code localName} is left on any of the four name routes. */
  private static void assertNoPathNamed(final PathSummaryReader reader, final String localName, final int level,
      final NodeKind kind) {
    assertEquals(List.of(), reader.findPathsByLocalName(localName), "JAPI-114: local-name lookup of " + localName);
    assertFalse(reader.containsLocalName(localName), "JAPI-114: local-name existence of " + localName);
    assertTrue(reader.matchLevel(new QNm(localName), level, kind).isEmpty(),
        "JAPI-114: QName/level lookup of " + localName);
    assertTrue(reader.match(new QNm(localName), 0).isEmpty(), "JAPI-114: QName lookup of " + localName);
  }

  private static PathNode pathNamedAtLevel(final PathSummaryReader reader, final String localName, final int level) {
    final List<PathNode> matches = reader.findPathsByLocalName(localName);
    final List<PathNode> atLevel = matches.stream().filter(node -> node.getLevel() == level).toList();
    assertEquals(1, atLevel.size(), "one path named " + localName + " at level " + level + ", in " + matches);
    return atLevel.getFirst();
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
