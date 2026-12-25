package io.sirix.axis.temporal;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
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
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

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
      final long member = writer.getNodeKey();
      writer.commit();
      for (int revert = 0; revert < REVERTS; revert++) {
        assertTrue(writer.moveTo(member));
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
    final List<Integer> found = new ArrayList<>();
    try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(2)) {
      final RevertRevisions reverts = new RevertRevisions();
      final NodeReadOnlyTrx counted = counting(rtx, rootsRead);
      int gap = 2;
      while (true) {
        final int revert = reverts.nextAfter(counted, gap, HEAD);
        if (revert == RevertRevisions.NONE) {
          break;
        }
        found.add(revert);
        gap = revert + 1;
      }
    }
    assertEquals(List.of(3, 5, 7, 9, 11, 13, 15, 17, 19, 21), found);
    // The root of the bound names the newest revert; the root before each revert names the next one.
    assertEquals(List.of(21, 20, 18, 16, 14, 12, 10, 8, 6, 4, 2), rootsRead);
  }

  @Test
  void aBoundInTheMiddleHidesTheRevertsAfterItUntilItMoves() {
    final List<Integer> rootsRead = new ArrayList<>();
    try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      final RevertRevisions reverts = new RevertRevisions();
      final NodeReadOnlyTrx counted = counting(rtx, rootsRead);
      assertEquals(5, reverts.nextAfter(counted, 4, 6));
      assertEquals(RevertRevisions.NONE, reverts.nextAfter(counted, 6, 6));
      assertEquals(7, reverts.nextAfter(counted, 6, 9));
      assertEquals(9, reverts.nextAfter(counted, 8, 9));
      assertEquals(RevertRevisions.NONE, reverts.nextAfter(counted, 9, 9));
    }
  }

  /** The transaction, whose storage reader notes every revision root it is asked to load. */
  private static NodeReadOnlyTrx counting(final JsonNodeReadOnlyTrx rtx, final List<Integer> rootsRead) {
    final StorageEngineReader reader = rtx.getStorageEngineReader();
    final StorageEngineReader noting =
        (StorageEngineReader) Proxy.newProxyInstance(RevertRevisionsTest.class.getClassLoader(),
            new Class<?>[] {StorageEngineReader.class}, (proxy, method, arguments) -> {
              if ("loadRevRoot".equals(method.getName())) {
                rootsRead.add((Integer) arguments[0]);
              }
              try {
                return method.invoke(reader, arguments);
              } catch (final InvocationTargetException failure) {
                throw failure.getCause();
              }
            });
    return (NodeReadOnlyTrx) Proxy.newProxyInstance(RevertRevisionsTest.class.getClassLoader(),
        new Class<?>[] {NodeReadOnlyTrx.class},
        (proxy, method, arguments) -> "getStorageEngineReader".equals(method.getName())
            ? noting
            : method.invoke(rtx, arguments));
  }
}
