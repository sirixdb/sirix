package io.sirix.index.projection;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What the catalog keeps per revision: the definitions of a revision that exists, once resolved,
 * and nothing about a revision that does not exist yet (TXN-404, <i>State kept per revision</i>).
 */
@Isolated
final class ProjectionCatalogRevisionTest {

  private static final String RESOURCE = "rows";
  private static final IndexDef DEFINITION =
      IndexDefs.createProjectionIdxDef(parse("//records/[]", PathParser.Type.JSON),
          List.of(parse("//records/[]/age", PathParser.Type.JSON)), List.of(Type.LON), 0, IndexDef.DbType.JSON);

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  /** Revision 1 holds two records and no projection. */
  @BeforeEach
  void open() {
    ProjectionIndexCatalog.clearCache();
    final Path file = directory.resolve("database");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(file)));
    database = Databases.openJsonDatabase(file);
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
    session = database.beginResourceSession(RESOURCE);
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(
          JsonShredder.createStringReader("{\"east\":{\"records\":[{\"age\":30},{\"age\":45}]}}"),
          JsonNodeTrx.Commit.NO);
      writer.commit();
    }
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
    ProjectionIndexCatalog.clearCache();
    ProjectionIndexRegistry.clear();
    Databases.clearGlobalCaches();
  }

  @Test
  void anAnswerAboutARevisionThatDoesNotExistYetIsNotKept() {
    assertFalse(hasProjections(session, 1));
    assertFalse(hasProjections(session, 2), "the next revision has the definitions of the latest one so far");

    commitProjection();

    assertTrue(hasProjections(session, 2));
    assertFalse(hasProjections(session, 1), "an older revision keeps its definitions");
  }

  @Test
  void theProjectionOfARevisionIsLoadedWithItsRows() {
    commitProjection();

    final ProjectionIndexRegistry.Handle handle = ProjectionIndexCatalog.load(session, 2, DEFINITION);

    assertNotNull(handle);
    final List<byte[]> rowGroups = handle.rowGroupPayloads(
        ProjectionIndexCatalog.rowGroupMaterializer(session, 2, DEFINITION.getID(), handle.rowGroupCount()));
    assertEquals(1, rowGroups.size());
    assertEquals(2, ProjectionIndexRowGroupPage.deserialize(rowGroups.getFirst()).getRowCount());
  }

  @Test
  void theDefinitionsOfARevisionAreResolvedOnce() {
    commitProjection();
    final int[] summaries = {0};
    final JsonResourceSession counted = (JsonResourceSession) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] {JsonResourceSession.class, InternalResourceSession.class}, (proxy, method, arguments) -> {
          if (method.getName().equals("openPathSummary")) {
            summaries[0]++;
          }
          return method.invoke(session, arguments);
        });

    assertTrue(hasProjections(counted, 2));
    assertEquals(1, summaries[0], "the descendant root is resolved with the path summary");
    assertTrue(hasProjections(counted, 2));
    assertEquals(1, summaries[0]);
  }

  @Test
  void aTruncationReleasesTheProjectionsItsResourceHadDecoded() {
    commitProjection();
    assertNotNull(ProjectionIndexCatalog.load(session, 2, DEFINITION));
    assertEquals(1, ProjectionIndexCatalog.dataCacheSize());

    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.truncateTo(1);
    }

    assertEquals(0, ProjectionIndexCatalog.dataCacheSize());
  }

  /**
   * A reader can decode a projection while a truncation runs: after it has published the next
   * incarnation and before it has cleared the caches. What was decoded for the incarnation before
   * must not serve then.
   */
  @Test
  void aProjectionOfAnotherIncarnationIsDecodedAgain() {
    commitProjection();
    final var decoded = ProjectionIndexCatalog.load(session, 2, DEFINITION);
    assertSame(decoded, ProjectionIndexCatalog.load(session, 2, DEFINITION));
    final long incarnation = session.getResourceConfig().getIncarnationId();
    final JsonResourceSession truncated = (JsonResourceSession) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] {JsonResourceSession.class, InternalResourceSession.class},
        (proxy, method, arguments) -> method.getName().equals("getIncarnationId")
            ? Long.valueOf(incarnation + 1)
            : method.invoke(session, arguments));

    assertNotSame(decoded, ProjectionIndexCatalog.load(truncated, 2, DEFINITION));
  }

  @Test
  void theRowsOfAProjectionAreCountedFromItsDescriptors() {
    final String resource = session.getResourceConfig().getResource().toString();
    final String[] records = {"east", "records", "[]"};
    assertEquals(-1, ProjectionIndexCatalog.countRowsFromDescriptors(session, resource, 1, records), "no projection");
    commitProjection();
    assertEquals(2, ProjectionIndexCatalog.countRowsFromDescriptors(session, resource, 2, records));
  }

  private void commitProjection() {
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
      controller.createIndexes(Set.of(DEFINITION), writer);
      writer.commit();
    }
    assertEquals(2, session.getMostRecentRevisionNumber());
  }

  private static boolean hasProjections(final JsonResourceSession session, final int revision) {
    return ProjectionIndexCatalog.hasProjections(session, session.getResourceConfig().getResource().toString(),
        revision);
  }
}
