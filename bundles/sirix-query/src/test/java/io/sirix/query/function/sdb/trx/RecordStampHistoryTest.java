package io.sirix.query.function.sdb.trx;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** VER-207: what {@code sdb:item-history} opens on a resource without a stored history. */
@Verifies("VER-207")
final class RecordStampHistoryTest {

  private static final String RESOURCE = "resource";

  private static final long MEMBER = 2;

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void withoutARevertTheRecordAloneNamesTheOlderRevision() {
    try (final Database<JsonResourceSession> database = database();
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertObjectAsFirstChild();
        writer.insertObjectRecordAsFirstChild("a", new StringValue("one"));
        writer.commit(); // 1
        write(writer, "two"); // 2
        writer.commit(); // 3 leaves the member alone
        write(writer, "four"); // 4
      }
      assertEquals(List.of(4, 2, 1), walked(session));
      assertEquals(0, openedByTheWalk(session), "no revision is opened to find the next one");
    }
  }

  /** Revision 5 reverts to 1, revision 6 to 4; revision 7 leaves the member alone. */
  @Test
  void afterARevertTheRevisionsBeforeTheRevertsAreRead() {
    try (final Database<JsonResourceSession> database = database();
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertObjectAsFirstChild();
        writer.insertObjectRecordAsFirstChild("a", new StringValue("one"));
        writer.commit(); // 1
        write(writer, "two"); // 2
        writer.commit(); // 3
        write(writer, "four"); // 4
        writer.revertTo(1);
        writer.commit(); // 5
        writer.revertTo(4);
        writer.commit(); // 6
        writer.commit(); // 7
      }
      assertEquals(List.of(7, 5, 4, 2, 1), walked(session));
    }
  }

  /** The stamps of a member written by the commit of a revert name the member of the target. */
  @Test
  void aWriteInTheCommitOfARevertFollowsTheRevisionBeforeIt() {
    try (final Database<JsonResourceSession> database = database();
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertObjectAsFirstChild();
        writer.insertObjectRecordAsFirstChild("a", new StringValue("one"));
        writer.commit(); // 1
        write(writer, "two"); // 2
        writer.revertTo(1);
        write(writer, "three"); // 3
      }
      assertEquals(List.of(3, 2, 1), walked(session));
      assertEquals(1, openedByTheWalk(session), "the revision before the revert is opened once");
    }
  }

  private Database<JsonResourceSession> database() {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storeNodeHistory(false).build()));
    return database;
  }

  private static void write(final JsonNodeTrx writer, final String value) {
    assertTrue(writer.moveTo(MEMBER));
    writer.setStringValue(value);
    writer.commit();
  }

  private static List<Integer> walked(final JsonResourceSession session) {
    final RecordStampHistory history = new RecordStampHistory(session, MEMBER);
    final List<Integer> revisions = new ArrayList<>();
    int revision = session.getMostRecentRevisionNumber();
    while (revision != RecordStampHistory.NONE) {
      revisions.add(revision);
      try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx(revision)) {
        assertTrue(at.moveTo(MEMBER));
        revision = history.olderThan(at);
      }
    }
    return revisions;
  }

  /** The transactions begun by one walk besides those the walk itself reports. */
  private static int openedByTheWalk(final JsonResourceSession session) {
    final int before;
    final int step;
    try (final JsonNodeReadOnlyTrx first = session.beginNodeReadOnlyTrx();
        final JsonNodeReadOnlyTrx second = session.beginNodeReadOnlyTrx()) {
      step = second.getId() - first.getId();
      before = second.getId();
    }
    final int reported = walked(session).size();
    try (final JsonNodeReadOnlyTrx probe = session.beginNodeReadOnlyTrx()) {
      return (probe.getId() - before) / step - 1 - reported;
    }
  }
}
