package io.sirix.axis.temporal;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-208: a forward walk learns the reverts of its range once. Revision 1 holds a member, every
 * even revision up to 20 removes it and every odd one from 3 to 21 reverts to revision 1, so a walk
 * over the node meets a gap at every other revision.
 */
@Verifies("VER-208")
final class RevertRevisionsTest {

  private static final String RESOURCE = "resource";

  private static final int REVERTS = 10;

  private static final int HEAD = 1 + 2 * REVERTS;

  private static final long MEMBER = 2;

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;

  private JsonResourceSession session;

  @BeforeEach
  void write() {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
    session = database.beginResourceSession(RESOURCE);
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      writer.insertObjectRecordAsFirstChild("a", new StringValue("one"));
      assertEquals(MEMBER, writer.getNodeKey());
      writer.commit();
      for (int revert = 0; revert < REVERTS; revert++) {
        assertTrue(writer.moveTo(MEMBER));
        writer.remove();
        writer.commit();
        writer.revertTo(1);
        writer.commit();
      }
    }
    assertEquals(HEAD, session.getMostRecentRevisionNumber());
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
    Databases.clearGlobalCaches();
  }

  @Test
  void aWalkOverManyGapsReadsTheRootOfEachRevertOnce() {
    final List<Integer> rootsRead = new ArrayList<>();
    assertEquals(List.of(3, 5, 7, 9, 11, 13, 15, 17, 19, 21), future(1, () -> HEAD, rootsRead));
    // The root of the bound names the newest revert; the root before each revert names the next one.
    assertEquals(List.of(21, 20, 18, 16, 14, 12, 10, 8, 6, 4, 2), rootsRead);
  }

  /** The newest revision is 6 when the walk begins and 9 from its second step on. */
  @Test
  void aWalkFollowsTheRevertsCommittedWhileItRuns() {
    final int[] asked = new int[1];
    assertEquals(List.of(5, 7, 9), future(3, () -> asked[0]++ == 0
        ? 6
        : 9, new ArrayList<>()));
  }

  @Test
  void aWalkEndsAtItsBoundAlthoughARevertFollows() {
    assertEquals(List.of(5), future(3, () -> 6, new ArrayList<>()));
  }

  /**
   * The revisions a future axis yields for the member from {@code start} on.
   *
   * @param newest the newest revision, asked as the axis asks for it
   * @param rootsRead takes every revision root the axis loads besides those of the revisions it opens
   */
  private List<Integer> future(final int start, final IntSupplier newest, final List<Integer> rootsRead) {
    final JsonResourceSession observed = proxy(JsonResourceSession.class, session, (method, arguments) -> {
      if ("getMostRecentRevisionNumber".equals(method.getName())) {
        return newest.getAsInt();
      }
      final Object result = method.invoke(session, arguments);
      return "beginNodeReadOnlyTrx".equals(method.getName())
          ? noting((JsonNodeReadOnlyTrx) result, rootsRead)
          : result;
    });
    final List<Integer> yielded = new ArrayList<>();
    try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx(start)) {
      assertTrue(at.moveTo(MEMBER));
      try (final FutureAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis = new FutureAxis<>(observed, at)) {
        while (axis.hasNext()) {
          try (final JsonNodeReadOnlyTrx next = axis.next()) {
            yielded.add(next.getRevisionNumber());
          }
        }
      }
    }
    return yielded;
  }

  private static JsonNodeReadOnlyTrx noting(final JsonNodeReadOnlyTrx rtx, final List<Integer> rootsRead) {
    final StorageEngineReader reader = rtx.getStorageEngineReader();
    final StorageEngineReader noting = proxy(StorageEngineReader.class, reader, (method, arguments) -> {
      if ("loadRevRoot".equals(method.getName())) {
        rootsRead.add((Integer) arguments[0]);
      }
      return method.invoke(reader, arguments);
    });
    return proxy(JsonNodeReadOnlyTrx.class, rtx,
        (method, arguments) -> "getStorageEngineReader".equals(method.getName())
            ? noting
            : method.invoke(rtx, arguments));
  }

  @FunctionalInterface
  private interface Call {
    Object invoke(Method method, Object[] arguments) throws ReflectiveOperationException;
  }

  private static <T> T proxy(final Class<T> type, final T target, final Call call) {
    return type.cast(Proxy.newProxyInstance(target.getClass().getClassLoader(), new Class<?>[] {type},
        (proxy, method, arguments) -> {
          try {
            return call.invoke(method, arguments);
          } catch (final InvocationTargetException failure) {
            throw failure.getCause();
          }
        }));
  }
}
