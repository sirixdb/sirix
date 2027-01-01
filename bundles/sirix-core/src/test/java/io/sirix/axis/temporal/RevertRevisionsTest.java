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
import java.util.function.IntUnaryOperator;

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
    assertEquals(List.of(3, 5, 7, 9, 11, 13, 15, 17, 19, 21), future(1, _ -> HEAD, rootsRead));
    // The root of the bound names the newest revert; the root before each revert names the next one.
    // Below the revert of revision 3 no revert can follow revision 1, so the root of 2 is not read.
    assertEquals(List.of(21, 20, 18, 16, 14, 12, 10, 8, 6, 4), rootsRead);
  }

  /** The newest revision is 6 until the walk has opened its first revision, and 9 from then on. */
  @Test
  void aWalkFollowsTheRevertsCommittedWhileItRuns() {
    final List<Integer> rootsRead = new ArrayList<>();
    assertEquals(List.of(5, 7, 9), future(3, opened -> opened == 0
        ? 6
        : 9, rootsRead));
    // The first bound names the revert of revision 5; the greater one adds those above revision 6.
    assertEquals(List.of(6, 9, 8), rootsRead);
  }

  /**
   * A bound that grows mid-walk reads the roots above the bound it had and no other: the reverts the
   * walk already knows are not looked for again (VER-208).
   */
  @Test
  void aBoundThatGrowsReadsOnlyTheRootsAboveTheOldOne() {
    final List<Integer> rootsRead = new ArrayList<>();
    final RevertRevisions reverts = new RevertRevisions();
    try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx(HEAD)) {
      final JsonNodeReadOnlyTrx noting = noting(at, rootsRead);
      assertEquals(5, reverts.nextAfter(noting, 4, 6), "the first revert after revision 4");
      assertEquals(List.of(6), rootsRead, "the root of the bound names the revert of revision 5");
      rootsRead.clear();
      assertEquals(7, reverts.nextAfter(noting, 6, 9), "the first revert after revision 6");
      assertEquals(List.of(9, 8), rootsRead, "only the roots above the bound of the first call");
      rootsRead.clear();
      assertEquals(9, reverts.nextAfter(noting, 8, 9), "the revert of revision 9 is known");
      assertEquals(List.of(), rootsRead, "a bound that stands still reads no root");
      assertEquals(11, reverts.nextAfter(noting, 10, 13), "the first revert after revision 10");
      assertEquals(List.of(13, 12), rootsRead, "the root of revision 10 is not read a second time");
    }
  }

  @Test
  void aWalkEndsAtItsBoundAlthoughARevertFollows() {
    assertEquals(List.of(5), future(3, _ -> 6, new ArrayList<>()));
  }

  /**
   * The revisions a future axis yields for the member from {@code start} on.
   *
   * @param newest the newest revision once the axis has opened so many revisions
   * @param rootsRead takes every revision root the axis loads besides those of the revisions it opens
   */
  private List<Integer> future(final int start, final IntUnaryOperator newest, final List<Integer> rootsRead) {
    final int[] opened = new int[1];
    final JsonResourceSession observed = proxy(JsonResourceSession.class, session, (method, arguments) -> {
      if ("getMostRecentRevisionNumber".equals(method.getName())) {
        return newest.applyAsInt(opened[0]);
      }
      final Object result = method.invoke(session, arguments);
      if ("beginNodeReadOnlyTrx".equals(method.getName())) {
        opened[0]++;
        return noting((JsonNodeReadOnlyTrx) result, rootsRead);
      }
      return result;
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
