package io.sirix.revert;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.temporal.AllTimeAxis;
import io.sirix.axis.temporal.FutureAxis;
import io.sirix.axis.temporal.PastAxis;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The smallest failing cases for the history of one node after a revert. Both are known defects,
 * disabled until fixed; the fix starts by enabling them.
 */
final class NodeHistoryAfterRevertTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path temporary;

  @Test
  @Disabled("Known defect: the temporal axes end at the first revision that lacks the node and miss a node a revert brought back")
  void temporalAxesFollowANodeThatARevertBroughtBack() {
    try (final Database<JsonResourceSession> database = createDatabase("axes");
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":\"one\",\"z\":\"zed\"}"),
          JsonNodeTrx.Commit.NO);
      writer.commit(); // 1: z is node key 3
      assertTrue(writer.moveTo(3));
      writer.remove();
      writer.commit(); // 2: z is gone
      writer.revertTo(1);
      writer.commit(); // 3: z is back under node key 3
      try (final JsonNodeReadOnlyTrx first = session.beginNodeReadOnlyTrx(1)) {
        assertTrue(first.moveTo(3));
        assertEquals(List.of(1, 3), revisions(new AllTimeAxis<>(session, first)), "all-time from revision 1");
      }
      try (final JsonNodeReadOnlyTrx first = session.beginNodeReadOnlyTrx(1)) {
        assertTrue(first.moveTo(3));
        assertEquals(List.of(3), revisions(new FutureAxis<>(session, first, IncludeSelf.NO)), "future from revision 1");
      }
      try (final JsonNodeReadOnlyTrx third = session.beginNodeReadOnlyTrx(3)) {
        assertTrue(third.moveTo(3));
        assertEquals(List.of(1), revisions(new PastAxis<>(session, third, IncludeSelf.NO)), "past from revision 3");
      }
    }
  }

  @Test
  @Disabled("Known defect: a revert republishes the record-to-revisions entry of its target, so the history omits the revisions after the target and the revert")
  void recordHistoryNamesEveryRevisionThatChangedTheNode() {
    try (final Database<JsonResourceSession> database = createDatabase("history");
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":\"one\"}"), JsonNodeTrx.Commit.NO);
      writer.commit(); // 1: a = one, node key 2
      assertTrue(writer.moveTo(2));
      writer.setStringValue("ONE");
      writer.commit(); // 2: a = ONE
      writer.revertTo(1);
      writer.commit(); // 3: a = one again
      try (final JsonNodeReadOnlyTrx head = session.beginNodeReadOnlyTrx()) {
        assertArrayEquals(new int[] {1, 2, 3}, RecordRevisionsLookup.revisionsFor(head, 2));
      }
    }
  }

  private Database<JsonResourceSession> createDatabase(final String name) {
    final Path path = temporary.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storeNodeHistory(true).build()));
    return database;
  }

  private static List<Integer> revisions(final Iterator<JsonNodeReadOnlyTrx> axis) {
    final List<Integer> revisions = new ArrayList<>();
    while (axis.hasNext()) {
      final JsonNodeReadOnlyTrx at = axis.next();
      revisions.add(at.getRevisionNumber());
      at.close();
    }
    return revisions;
  }
}
