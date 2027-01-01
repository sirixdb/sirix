package io.sirix.cache;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.name.Names;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.node.interfaces.StructNode;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-404: a truncation gives a removed revision number to the next commit, and what was read from
 * the removed revision must not answer for the new one.
 */
@Verifies("TXN-404")
@Isolated("looks at the process-wide caches")
@ExtendWith(PoolReliefRestored.class)
final class ReissuedRevisionCacheTest {
  @TempDir
  Path directory;

  @Test
  void aJsonRevisionIssuedAgainHasItsOwnPathsAndNames() {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"first\":1}"));
        }
        renameMember(session, "removed");
        assertEquals("removed", member(session));
        assertEquals(List.of("/removed"), labels(session.openPathSummary(2)));

        try (final var writer = session.beginNodeTrx()) {
          writer.truncateTo(1);
        }
        renameMember(session, "issuedAgain");

        assertEquals(2, session.getMostRecentRevisionNumber());
        assertEquals("issuedAgain", member(session));
        assertEquals(List.of("/issuedAgain"), labels(session.openPathSummary(2)));
        assertEquals(List.of("/first"), labels(session.openPathSummary(1)));
      }
    }
  }

  @Test
  void anXmlRevisionIssuedAgainHasItsOwnPathsAndNames() {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<first/>"));
        }
        renameRoot(session, "removed");
        assertEquals("removed", root(session));
        assertEquals(List.of("/removed"), labels(session.openPathSummary(2)));

        try (final var writer = session.beginNodeTrx()) {
          writer.truncateTo(1);
        }
        renameRoot(session, "issuedAgain");

        assertEquals(2, session.getMostRecentRevisionNumber());
        assertEquals("issuedAgain", root(session));
        assertEquals(List.of("/issuedAgain"), labels(session.openPathSummary(2)));
        assertEquals(List.of("/first"), labels(session.openPathSummary(1)));
      }
    }
  }

  @Test
  void aProjectionOfARevisionIssuedAgainHasItsOwnColumns() {
    final IndexDef projection = IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
        List.of(parse("/[]/value", PathParser.Type.JSON)), List.of(Type.LON), 0, IndexDef.DbType.JSON);
    final Path path = directory.resolve("projection");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          final var indexes = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
          indexes.createProjectionIndexAtLoadStart(projection, writer, -1L);
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"value\":1}]"), JsonNodeTrx.Commit.NO);
          indexes.applyPendingIndexMaintenance(false);
          writer.commit();
        }
        appendValue(session, 100);
        assertEquals(List.of(1L, 100L), column(session, projection));

        try (final var writer = session.beginNodeTrx()) {
          writer.truncateTo(1);
        }
        appendValue(session, 7);

        assertEquals(2, session.getMostRecentRevisionNumber());
        assertEquals(List.of(1L, 7L), column(session, projection));
      }
    }
  }

  /** The sweeps drop their own scope and leave a sibling's entries, which are still right. */
  @Test
  void theSweepsReachPathSummariesAndNamesOfTheirScopeOnly() {
    final BufferManagerImpl caches = new BufferManagerImpl(1 << 20, 1 << 20, 1 << 20, 10, 10, 10);
    try {
      final PathSummaryData summary =
          new PathSummaryData(null, new StructNode[0], new HashMap<>(), new PathSummaryChildIndex(1));
      final Names names = Names.getInstance(0);
      for (final long database : new long[] {1, 2}) {
        for (final long resource : new long[] {1, 2}) {
          caches.getPathSummaryCache().put(new PathSummaryCacheKey(database, resource, 3), summary);
          caches.getNamesCache().put(new NamesCacheKey(database, resource, 3, 0), names);
        }
      }
      assertCached(caches, true, 1, 1);

      caches.clearCachesForResource(1, 1);
      assertCached(caches, false, 1, 1);
      assertCached(caches, true, 1, 2);
      assertCached(caches, true, 2, 1);

      caches.clearCachesForDatabase(1);
      assertCached(caches, false, 1, 2);
      assertCached(caches, true, 2, 1);
      assertCached(caches, true, 2, 2);
    } finally {
      caches.close();
    }
  }

  private static void assertCached(final BufferManagerImpl caches, final boolean cached, final long database,
      final long resource) {
    final String scope = "database " + database + ", resource " + resource;
    assertEquals(cached, caches.getPathSummaryCache().get(new PathSummaryCacheKey(database, resource, 3)) != null,
        scope);
    assertEquals(cached, caches.getNamesCache().get(new NamesCacheKey(database, resource, 3, 0)) != null, scope);
  }

  private static void renameMember(final JsonResourceSession session, final String name) {
    try (final var writer = session.beginNodeTrx()) {
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToFirstChild());
      writer.setObjectKeyName(name);
      writer.commit();
    }
  }

  private static String member(final JsonResourceSession session) {
    try (final var reader = session.beginNodeReadOnlyTrx(2)) {
      assertTrue(reader.moveToFirstChild());
      assertTrue(reader.moveToFirstChild());
      return String.valueOf(reader.getName());
    }
  }

  private static void appendValue(final JsonResourceSession session, final int value) {
    try (final var writer = session.beginNodeTrx()) {
      assertTrue(writer.moveToFirstChild());
      writer.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"value\":" + value + "}"));
    }
  }

  /** The values the projection holds at revision 2. */
  private static List<Long> column(final JsonResourceSession session, final IndexDef projection) {
    final var handle = ProjectionIndexCatalog.load(session, 2, projection);
    final List<Long> values = new ArrayList<>();
    for (final byte[] payload : handle.rowGroupPayloads(
        ProjectionIndexCatalog.rowGroupMaterializer(session, 2, projection.getID(), handle.rowGroupCount()))) {
      final var rows = ProjectionIndexRowGroupPage.deserialize(payload);
      for (int row = 0; row < rows.getRowCount(); row++) {
        values.add(rows.numericColumn(0)[row]);
      }
    }
    return values;
  }

  private static void renameRoot(final XmlResourceSession session, final String name) {
    try (final var writer = session.beginNodeTrx()) {
      assertTrue(writer.moveToFirstChild());
      writer.setName(new QNm(name));
      writer.commit();
    }
  }

  private static String root(final XmlResourceSession session) {
    try (final var reader = session.beginNodeReadOnlyTrx(2)) {
      assertTrue(reader.moveToFirstChild());
      return String.valueOf(reader.getName());
    }
  }

  private static List<String> labels(final PathSummaryReader summary) {
    try (summary) {
      final List<String> labels = new ArrayList<>();
      for (final var axis = new DescendantAxis(summary); axis.hasNext();) {
        axis.nextLong();
        labels.add(String.valueOf(summary.getPath()));
      }
      return labels;
    }
  }
}
