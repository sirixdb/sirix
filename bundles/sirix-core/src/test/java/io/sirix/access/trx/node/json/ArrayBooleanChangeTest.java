package io.sirix.access.trx.node.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.path.summary.PathNode;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Everything that follows from a changed boolean of an array: the cursor, the statistics of its
 * path and the index on its value (TXN-912, clause 1). The expected values are counted by hand from
 * {@code [false, false, true]}.
 */
@Verifies("TXN-912")
final class ArrayBooleanChangeTest {

  private static final String RESOURCE = "resource";

  @TempDir
  private Path directory;

  @AfterEach
  void tearDown() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void statisticsAndIndexFollowTheChange(final boolean statistics, final boolean index) {
    try (var database = Databases.openJsonDatabase(create(statistics));
        var session = database.beginResourceSession(RESOURCE)) {
      final long[] booleans = new long[3];
      try (JsonNodeTrx wtx = session.beginNodeTrx()) {
        if (index) {
          session.getWtxIndexController(wtx.getRevisionNumber())
                 .createIndexes(Set.of(IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, IndexDef.DbType.JSON)),
                     wtx);
        }
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[false,false,true]"));
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        wtx.moveToFirstChild();
        for (int i = 0; i < booleans.length; i++) {
          booleans[i] = wtx.getNodeKey();
          wtx.moveToRightSibling();
        }
        wtx.commit();

        wtx.moveTo(booleans[0]);
        wtx.setBooleanValue(true);
        assertEquals(booleans[0], wtx.getNodeKey());
        assertTrue(wtx.getBooleanValue());
        wtx.commit();
      }
      try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
        rtx.moveTo(booleans[0]);
        assertTrue(rtx.getBooleanValue());
        rtx.moveToParent();
        final PathNode path = path(session, rtx.getPathNodeKey());
        assertEquals(statistics
            ? 3L
            : 0L, path.getStatsValueCount());
        assertEquals(statistics
            ? 2L
            : 0L, path.getStatsSum(), "a true counts as 1");
        if (index) {
          assertEquals(Set.of(booleans[0], booleans[2]), indexed(session, rtx, "true"));
          assertEquals(Set.of(booleans[1]), indexed(session, rtx, "false"));
        }
      }
    }
  }

  @Test
  void theCursorStaysAtTheChangedBooleanWhenItsNeighbourIsWritten() {
    try (var database = Databases.openJsonDatabase(create(false));
        var session = database.beginResourceSession(RESOURCE);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertArrayAsFirstChild();
      final long changed = wtx.insertBooleanValueAsFirstChild(false).getNodeKey();
      wtx.commit();

      wtx.moveTo(changed);
      wtx.setBooleanValue(true);
      final long neighbour = wtx.insertBooleanValueAsRightSibling(false).getNodeKey();
      wtx.setBooleanValue(false);

      assertEquals(neighbour, wtx.getNodeKey());
      assertEquals(changed, wtx.getLeftSiblingKey());
      assertTrue(wtx.moveToLeftSibling());
      assertTrue(wtx.getBooleanValue());
      assertEquals(neighbour, wtx.getRightSiblingKey());
      wtx.commit();
    }
  }

  private Path create(final boolean statistics) {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathStatistics(statistics).build());
    }
    return path;
  }

  private static PathNode path(final JsonResourceSession session, final long pathNodeKey) {
    try (var summary = session.openPathSummary()) {
      return summary.getPathNodeForPathNodeKey(pathNodeKey);
    }
  }

  private static Set<Long> indexed(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx,
      final String value) {
    final var controller = session.getRtxIndexController(rtx.getRevisionNumber());
    final var postings =
        controller.openCASIndex(rtx.getStorageEngineReader(), controller.getIndexes().getIndexDef(0, IndexType.CAS),
            controller.createCASFilter(Set.of(), new Str(value), SearchMode.EQUAL, new JsonPCRCollector(rtx)));
    final Set<Long> keys = new TreeSet<>();
    while (postings.hasNext()) {
      postings.next().getNodeKeys().forEach(keys::add);
    }
    return keys;
  }
}
