package io.sirix.index.projection;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-404, <i>State kept per revision</i>: a projection lookup closes its reader before it keeps
 * what it read. A truncation that runs in between removes the revision without meeting a reader,
 * and what the lookup then keeps must not answer for the revision that reuses the number.
 */
@Isolated
final class ProjectionTruncateRaceConformanceTest {

  private static final String RESOURCE = "rows";
  private static final String[] ROWS = {"[]"};
  private static final int RETAINED = 1;
  private static final int REMOVED = 2;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    ProjectionIndexCatalog.clearCache();
    ProjectionIndexRegistry.clear();
    Databases.clearGlobalCaches();
  }

  /**
   * The truncation runs after the first, the second, … reader the lookup closes, until it closes
   * fewer.
   */
  @Test
  void aLookupOvertakenByATruncationDoesNotAnswerForTheReissuedRevision() throws Exception {
    int closed = 1;
    while (overtakenAfter(closed)) {
      closed++;
    }
    assertTrue(closed > 1, "the lookup must have opened a reader");
  }

  /** Whether the lookup closed {@code closed} readers, so that the truncation ran. */
  private boolean overtakenAfter(final int closed) throws Exception {
    ProjectionIndexCatalog.clearCache();
    final Path file = directory.resolve("overtaken-" + closed);
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(file)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        commitIndexedRow(session);
        prependRows(session, 2);
        assertEquals(REMOVED, session.getMostRecentRevisionNumber());

        final OvertakenSession overtaken = new OvertakenSession(session, closed);
        try {
          rows(overtaken.proxy());
        } catch (final RuntimeException e) {
          assertTrue(overtaken.truncated, () -> "only a removed revision may fail the lookup: " + e);
        }
        if (!overtaken.truncated) {
          return false;
        }
        prependRows(session, 1);
        assertEquals(REMOVED, session.getMostRecentRevisionNumber());

        assertEquals(2, rows(session), "the rows of the reissued revision, truncated after reader " + closed);
        return true;
      }
    }
  }

  private static long rows(final JsonResourceSession session) {
    return ProjectionIndexCatalog.countRowsFromDescriptors(session,
        session.getResourceConfig().getResource().toString(), REMOVED, ROWS);
  }

  private static void commitIndexedRow(final JsonResourceSession session) {
    final IndexDef definition = IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
        List.of(parse("/[]/age", PathParser.Type.JSON)), List.of(Type.LON), 0, IndexDef.DbType.JSON);
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"age\":0}]"), JsonNodeTrx.Commit.NO);
      final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
      controller.createIndexes(Set.of(definition), writer);
      writer.commit();
    }
  }

  private static void prependRows(final JsonResourceSession session, final int count) {
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      for (int row = 1; row <= count; row++) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        new JsonShredder.Builder(writer, JsonShredder.createStringReader("{\"age\":" + row + "}"),
            InsertPosition.AS_FIRST_CHILD).build().call();
      }
      writer.commit();
    }
  }

  /**
   * A session whose readers tell when they are closed; the chosen one is followed by the truncation.
   */
  private static final class OvertakenSession {
    private final JsonResourceSession session;
    private int remaining;
    private boolean truncated;

    private OvertakenSession(final JsonResourceSession session, final int closed) {
      this.session = session;
      this.remaining = closed;
    }

    private JsonResourceSession proxy() {
      return (JsonResourceSession) proxyOf(new Class<?>[] {JsonResourceSession.class, InternalResourceSession.class},
          (proxy, method, arguments) -> {
            final Object result = invoke(session, method, arguments);
            return method.getName().equals("beginNodeReadOnlyTrx")
                ? reader((JsonNodeReadOnlyTrx) result)
                : result;
          });
    }

    private Object reader(final JsonNodeReadOnlyTrx reader) {
      return proxyOf(new Class<?>[] {JsonNodeReadOnlyTrx.class}, (proxy, method, arguments) -> {
        final Object result = invoke(reader, method, arguments);
        if (method.getName().equals("close") && --remaining == 0) {
          try (JsonNodeTrx writer = session.beginNodeTrx()) {
            writer.truncateTo(RETAINED);
          }
          truncated = true;
        }
        return result;
      });
    }

    private static Object proxyOf(final Class<?>[] types, final InvocationHandler handler) {
      return Proxy.newProxyInstance(ProjectionTruncateRaceConformanceTest.class.getClassLoader(), types, handler);
    }

    private static Object invoke(final Object target, final Method method, final Object[] arguments) throws Throwable {
      try {
        return method.invoke(target, arguments);
      } catch (final InvocationTargetException e) {
        throw e.getCause();
      }
    }
  }
}
