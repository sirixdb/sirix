package io.sirix.damage;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.damage.StoredPageDamage.Frame;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-701 for every page of a store: each one is damaged in turn, and each read of the store
 * answers as it did before or fails with the error that names that page.
 */
@Verifies("FMT-701")
final class EveryDamagedPageTest {

  private static final String RESOURCE = UnreadablePageConformanceTest.RESOURCE;
  private static final int REVISIONS = 3;

  /** The kinds a read of an opened resource needs; FMT-202 and FMT-204 own the ones opening needs. */
  private static final int[] KINDS = {1, 2, 4, 6, 8, 9, 10, 12, 13};

  private static final IndexDef NAMES = IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON);
  private static final IndexDef PATHS =
      IndexDefs.createPathIdxDef(Set.of(parse("/[]/a", PathParser.Type.JSON)), 0, IndexDef.DbType.JSON);
  private static final IndexDef VALUES =
      IndexDefs.createCASIdxDef(false, Type.STR, Set.of(parse("/[]/a", PathParser.Type.JSON)), 0, IndexDef.DbType.JSON);

  /** One way to ask the store. */
  private interface Read {
    String answer(JsonResourceSession session);
  }

  @TempDir
  Path directory;

  @AfterEach
  void dropCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyReadAnswersAsBeforeOrNamesThePage(final VersioningType versioning) throws IOException {
    final Path database = store(versioning);
    final Path data = StoredPageDamage.dataFile(database, RESOURCE);
    final byte[] intact = Files.readAllBytes(data);
    final Map<String, Read> reads = reads();
    final Map<String, String> expected = new LinkedHashMap<>();
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
      for (final Map.Entry<String, Read> read : reads.entrySet()) {
        expected.put(read.getKey(), ask(session, read.getValue()));
      }
    }
    Databases.clearGlobalCaches();

    final Map<String, Integer> refusals = new LinkedHashMap<>();
    for (final int kind : KINDS) {
      for (final Frame page : StoredPageDamage.frames(data, kind)) {
        for (final Frame replacement : replacements(data, page)) {
          if (replacement == null) {
            StoredPageDamage.flipBit(data, page, StoredPageDamage.LENGTH_BIT_BEYOND_FILE);
          } else {
            StoredPageDamage.overwrite(data, page, replacement);
          }
          // One session answers all the reads, so each of them also meets what a failed one left.
          try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
              JsonResourceSession session = db.beginResourceSession(RESOURCE)) {
            for (final Map.Entry<String, Read> read : reads.entrySet()) {
              final String answer;
              try {
                answer = ask(session, read.getValue());
              } catch (final RuntimeException failure) {
                UnreadablePageConformanceTest.assertNames(failure, List.of(page));
                refusals.merge(read.getKey(), 1, Integer::sum);
                continue;
              }
              assertEquals(expected.get(read.getKey()), answer,
                  read.getKey() + " with " + page + " damaged, replacement " + replacement);
            }
          }
          Databases.clearGlobalCaches();
          Files.write(data, intact);
        }
      }
    }
    assertEquals(reads.keySet(), refusals.keySet(), "every read needs some of the pages");
  }

  /** {@code null} for a flipped bit, and one page of another kind that fits over the damaged one. */
  private static List<Frame> replacements(final Path data, final Frame page) throws IOException {
    final List<Frame> replacements = new ArrayList<>();
    replacements.add(null);
    for (final int kind : KINDS) {
      if (kind == page.kind()) {
        continue;
      }
      for (final Frame other : StoredPageDamage.frames(data, kind)) {
        if (other.length() <= page.length()) {
          replacements.add(other);
          return replacements;
        }
      }
    }
    return replacements;
  }

  private static Map<String, Read> reads() {
    final Map<String, Read> reads = new LinkedHashMap<>();
    for (int revision = 1; revision <= REVISIONS; revision++) {
      final int at = revision;
      reads.put("document of revision " + at, session -> {
        try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(at)) {
          return document(rtx);
        }
      });
    }
    reads.put("document of a write transaction", session -> {
      try (JsonNodeTrx wtx = session.beginNodeTrx()) {
        return document(wtx);
      }
    });
    reads.put("path summary", session -> {
      try (PathSummaryReader summary = session.openPathSummary()) {
        final StringBuilder answer = new StringBuilder();
        for (final DescendantAxis axis = new DescendantAxis(summary); axis.hasNext();) {
          answer.append(axis.nextLong()).append(summary.getName()).append(summary.getReferences()).append(' ');
        }
        return answer.toString();
      }
    });
    reads.put("path index", session -> {
      try (StorageEngineReader reader = session.beginStorageEngineReader()) {
        return entries(session.getRtxIndexController(REVISIONS).openPathIndex(reader, PATHS, null));
      }
    });
    reads.put("name index", session -> {
      try (StorageEngineReader reader = session.beginStorageEngineReader()) {
        final var controller = session.getRtxIndexController(REVISIONS);
        return entries(controller.openNameIndex(reader, NAMES, controller.createNameFilter(Set.of("a"))));
      }
    });
    reads.put("value index", session -> {
      try (StorageEngineReader reader = session.beginStorageEngineReader()) {
        return entries(session.getRtxIndexController(REVISIONS).openCASIndex(reader, VALUES, (CASFilter) null));
      }
    });
    reads.put("leaf window of the path index", session -> {
      try (StorageEngineReader reader = session.beginStorageEngineReader()) {
        return Boolean.toString(reader.getHOTLeafPage(IndexType.PATH, 0) != null);
      }
    });
    reads.put("comparison",
        session -> new BasicJsonDiff("damaged-database").generateDiff(session, REVISIONS - 1, REVISIONS));
    return reads;
  }

  private static String document(final JsonNodeReadOnlyTrx trx) {
    final StringBuilder answer = new StringBuilder();
    trx.moveToDocumentRoot();
    for (final DescendantAxis axis = new DescendantAxis(trx); axis.hasNext();) {
      answer.append(axis.nextLong()).append(UnreadablePageConformanceTest.describe(trx)).append('\n');
    }
    return answer.toString();
  }

  private static String entries(final Iterator<NodeReferences> index) {
    final StringBuilder answer = new StringBuilder();
    while (index.hasNext()) {
      answer.append(index.next().getNodeKeys()).append(' ');
    }
    return answer.toString();
  }

  private static String ask(final JsonResourceSession session, final Read read) {
    Databases.getGlobalBufferManager().clearAllCaches();
    return read.answer(session);
  }

  /** Three revisions with three indexes; each revision changes the document and all the indexes. */
  private Path store(final VersioningType versioning) {
    final Path database = directory.resolve("damaged-database");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      db.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).buildPathStatistics(true).build());
      try (JsonResourceSession session = db.beginResourceSession(RESOURCE); JsonNodeTrx wtx = session.beginNodeTrx()) {
        final StringBuilder json = new StringBuilder("[");
        for (int i = 0; i < 40; i++) {
          json.append(i == 0
              ? ""
              : ",")
              .append("{\"a\":\"value-")
              .append(i)
              .append("\",\"k")
              .append(i % 5)
              .append("\":")
              .append(i)
              .append('}');
        }
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(Set.of(NAMES, PATHS, VALUES), wtx);
        wtx.commit();
        for (int revision = 2; revision <= REVISIONS; revision++) {
          wtx.moveToDocumentRoot();
          assertTrue(wtx.moveToFirstChild());
          wtx.insertSubtreeAsFirstChild(
              JsonShredder.createStringReader(
                  "{\"a\":\"" + UnreadablePageConformanceTest.text(revision) + "\",\"new\":" + revision + '}'),
              JsonNodeTrx.Commit.NO);
          wtx.commit();
        }
      }
    }
    Databases.clearGlobalCaches();
    return database;
  }
}
