package io.sirix.revert;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.WritePrecondition;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.temporal.AllTimeAxis;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixPreconditionFailedException.Failure;
import io.sirix.page.StoreFeatures;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonResourceCopy;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-406: a history copy publishes the last-revert revision of every copied revert, so the copy
 * answers history questions and conditional writes (TXN-311) as its source does.
 */
@Verifies("TXN-406")
final class HistoryCopyLastRevertConformanceTest {

  private static final long[] KEYS = {RevertScript.JSON_OBJECT, RevertScript.JSON_A, RevertScript.JSON_C,
      RevertScript.JSON_Z, RevertScript.JSON_N, RevertScript.JSON_M};

  @TempDir
  Path temporary;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theCopyCarriesTheLastRevertRevisionOfEveryRevision(final VersioningType versioning) {
    final Path source = temporary.resolve("source-" + versioning);
    final Path copy = temporary.resolve("copy-" + versioning);
    try (final Database<JsonResourceSession> database = RevertScript.createJson(source, versioning);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        RevertScript.writeJson(writer);
      }
      copyHistory(session, 1, copy, versioning);
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> sourceDatabase = Databases.openJsonDatabase(source);
        final JsonResourceSession sourceSession = sourceDatabase.beginResourceSession(RevertScript.RESOURCE);
        final Database<JsonResourceSession> copyDatabase = Databases.openJsonDatabase(copy);
        final JsonResourceSession copySession = copyDatabase.beginResourceSession(RevertScript.RESOURCE)) {
      assertEquals(RevertScript.HEAD, copySession.getMostRecentRevisionNumber());
      for (int revision = 1; revision <= RevertScript.HEAD; revision++) {
        assertEquals(RevertScript.LAST_REVERT[revision], lastRevert(sourceSession, revision),
            "fixture: source revision " + revision);
        assertEquals(RevertScript.LAST_REVERT[revision], lastRevert(copySession, revision),
            "copied revision " + revision);
        try (final StorageEngineReader sourceReader = sourceSession.beginStorageEngineReader(revision);
            final StorageEngineReader copyReader = copySession.beginStorageEngineReader(revision)) {
          for (final long key : KEYS) {
            assertArrayEquals(RecordRevisionsLookup.revisionsFor(sourceReader, key),
                RecordRevisionsLookup.revisionsFor(copyReader, key), "key " + key + " at revision " + revision);
          }
        }
      }
      assertArrayEquals(RevertScript.Z_HISTORY, copySession.getRecordChangeRevisions(RevertScript.JSON_Z));
      assertEquals(List.of(1, 3, 4, 7, 10, 14), allTime(copySession, 1, RevertScript.JSON_Z));
      assertEquals(StoreFeatures.CONDITIONAL_WRITE_METADATA,
          features(copySession).readOnlyCompat() & StoreFeatures.CONDITIONAL_WRITE_METADATA,
          "a store that carries the entry announces it");
      // TXN-311 reads the last-revert revision: a token from before a revert is refused, whatever
      // the node's stamps say. The copy has an incarnation id of its own, so each side is asked with
      // its own token, and both must give the same verdict for every token revision and node.
      try (final JsonNodeTrx sourceWriter = sourceSession.beginNodeTrx();
          final JsonNodeTrx copyWriter = copySession.beginNodeTrx()) {
        for (int revision = 1; revision <= RevertScript.HEAD; revision++) {
          for (final long key : KEYS) {
            assertEquals(verdict(sourceSession, sourceWriter, revision, key),
                verdict(copySession, copyWriter, revision, key),
                "conditional write on key " + key + " with a token of revision " + revision);
          }
        }
        final int lastRevert = RevertScript.LAST_REVERT[RevertScript.HEAD];
        assertEquals(Failure.REVISION_BEFORE_LAST_REVERT,
            verdict(copySession, copyWriter, lastRevert - 1, RevertScript.JSON_A),
            "a token from before the last copied revert");
        assertNotEquals(Failure.REVISION_BEFORE_LAST_REVERT,
            verdict(copySession, copyWriter, lastRevert, RevertScript.JSON_A), "a token of the revert itself");
      }
    }
  }

  @Test
  void aCopyThatStartsAfterARevertDoesNotCarryThatRevert() {
    final Path source = temporary.resolve("source");
    final Path copy = temporary.resolve("copy");
    try (final Database<JsonResourceSession> database = RevertScript.createJson(source, VersioningType.FULL);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        RevertScript.writeJson(writer);
      }
      // Source revisions 4 to 15 become revisions 1 to 12. The reverts of source revisions 3 and
      // before lie outside the copy; the one of source revision 5 is revision 2 of the copy.
      copyHistory(session, 4, copy, VersioningType.FULL);
    }
    try (final Database<JsonResourceSession> copyDatabase = Databases.openJsonDatabase(copy);
        final JsonResourceSession copySession = copyDatabase.beginResourceSession(RevertScript.RESOURCE)) {
      assertEquals(12, copySession.getMostRecentRevisionNumber());
      assertEquals(0, lastRevert(copySession, 1), "the revert of source revision 3 is not part of the copy");
      for (int revision = 2; revision <= 12; revision++) {
        assertEquals(RevertScript.LAST_REVERT[revision + 3] - 3, lastRevert(copySession, revision),
            "copied revision " + revision);
      }
      // z is in source revisions 4, 7, 10 and 14.
      assertEquals(List.of(1, 4, 7, 11), allTime(copySession, 1, RevertScript.JSON_Z));
    }
  }

  @Test
  void aCopyOfAHistoryWithoutARevertWritesNoLastRevertEntry() {
    final Path source = temporary.resolve("plain-source");
    final Path copy = temporary.resolve("plain-copy");
    try (final Database<JsonResourceSession> database = RevertScript.createJson(source, VersioningType.FULL);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":\"one\"}"), JsonNodeTrx.Commit.NO);
        writer.commit(); // 1
        assertTrue(writer.moveTo(2));
        writer.setStringValue("two");
        writer.commit(); // 2
      }
      copyHistory(session, 1, copy, VersioningType.FULL);
    }
    try (final Database<JsonResourceSession> copyDatabase = Databases.openJsonDatabase(copy);
        final JsonResourceSession copySession = copyDatabase.beginResourceSession(RevertScript.RESOURCE)) {
      assertEquals(0, lastRevert(copySession, 1));
      assertEquals(0, lastRevert(copySession, 2));
      assertEquals(StoreFeatures.NONE, features(copySession), "no feature bit without the entry");
      assertArrayEquals(new int[] {1, 2}, copySession.getRecordChangeRevisions(2));
    }
  }

  private static void copyHistory(final JsonResourceSession source, final int firstRevision, final Path copy,
      final VersioningType versioning) {
    try (final Database<JsonResourceSession> database = RevertScript.createJson(copy, versioning);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx();
        final JsonNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx(firstRevision)) {
      new JsonResourceCopy.Builder(writer, reader, InsertPosition.AS_FIRST_CHILD).copyAllRevisionsUpToMostRecent()
                                                                                 .build()
                                                                                 .call();
    }
  }

  private static int lastRevert(final JsonResourceSession session, final int revision) {
    try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      return reader.getActualRevisionRootPage().getLastRevertRevision();
    }
  }

  /**
   * The refusal of a conditional write on {@code key} with a token of {@code revision}; null if none.
   */
  private static @Nullable Failure verdict(final JsonResourceSession session, final JsonNodeTrx writer,
      final int revision, final long key) {
    try {
      writer.checkPrecondition(
          WritePrecondition.subtreeUnchanged(session.getResourceConfig().getIncarnationId(), revision, key));
      return null;
    } catch (final SirixPreconditionFailedException refused) {
      return refused.getFailure();
    }
  }

  private static StoreFeatures features(final JsonResourceSession session) {
    return ((AbstractResourceSession<?, ?>) session).getStoreFeatures();
  }

  private static List<Integer> allTime(final JsonResourceSession session, final int start, final long key) {
    final List<Integer> revisions = new ArrayList<>();
    try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx(start)) {
      assertTrue(at.moveTo(key));
      try (final AllTimeAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis = new AllTimeAxis<>(session, at)) {
        while (axis.hasNext()) {
          final JsonNodeReadOnlyTrx yielded = axis.next();
          revisions.add(yielded.getRevisionNumber());
          yielded.close();
        }
      }
    }
    return revisions;
  }
}
