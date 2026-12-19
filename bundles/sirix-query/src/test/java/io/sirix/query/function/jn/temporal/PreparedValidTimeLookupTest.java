package io.sirix.query.function.jn.temporal;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.Indexes;
import java.util.Set;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.page.ValidTimeIndexPage;
import io.sirix.settings.Constants;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.json.ValidTimeIndexes;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

final class PreparedValidTimeLookupTest {
  private static final String JAN = "2024-01-01T00:00:00Z";
  private static final String FEB = "2024-02-01T00:00:00Z";
  private static final String MAR = "2024-03-01T00:00:00Z";
  private static final String APR = "2024-04-01T00:00:00Z";
  private static final Instant START = Instant.parse(JAN);
  private static final String FIRST = row(JAN, FEB);
  private static final String DATA = "[" + FIRST + "," + row(MAR, APR) + "]";

  private static String row(final String from, final String to) {
    return "{\"vf\":\"" + from + "\",\"vt\":\"" + to + "\",\"price\":10}";
  }

  private static Database<JsonResourceSession> create(final Path path, final String json, final boolean indexed) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final var db = Databases.openJsonDatabase(path);
    db.createResource(ResourceConfiguration.newBuilder("prices").validTimePaths("vf", "vt").build());
    try (var session = db.beginResourceSession("prices"); var write = session.beginNodeTrx()) {
      write.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
      if (indexed) {
        ValidTimeIndexes.createValidTimeIndexesIfConfigured(session, write, "prices");
      }
      write.commit();
    }
    return db;
  }

  @Test
  void reusesOnlyTheBoundsAndReadsEachRevisionsValue(@TempDir final Path dir) {
    try (var db = create(dir.resolve("a"), DATA, true);
        var s = db.beginResourceSession("prices");
        var write = s.beginNodeTrx()) {
      assertTrue(write.moveToFirstChild());
      final long array = write.getNodeKey();
      assertTrue(write.moveToFirstChild());
      final long first = write.getNodeKey();
      assertTrue(write.moveToLastChild());
      write.setNumberValue(12);
      write.commit();
      assertThrows(IllegalArgumentException.class, () -> PreparedValidTimeLookup.prepare(s, 0));
      assertTrue(PreparedValidTimeLookup.prepare(s, 1).isEmpty());
      final var plan = PreparedValidTimeLookup.prepare(s, 2).orElseThrow();
      assertTrue(write.moveTo(array));
      assertNull(plan.tryKeys(write, START));
      for (int revision = 1; revision <= 2; revision++) {
        try (var read = s.beginNodeReadOnlyTrx(revision)) {
          assertNull(plan.tryKeys(read, START));
          assertTrue(read.moveToFirstChild());
          assertArrayEquals(new long[0], plan.tryKeys(read, START.minusMillis(1)));
          assertArrayEquals(new long[] {first}, plan.tryKeys(read, START));
          assertArrayEquals(new long[] {first}, plan.tryKeys(read, Instant.parse(FEB).minusMillis(1)));
          assertArrayEquals(new long[0], plan.tryKeys(read, Instant.parse(FEB)));
          assertArrayEquals(new long[0], plan.tryKeys(read, Instant.parse(APR)));
          assertNull(plan.tryKeys(read, START.plusNanos(1)));
          assertEquals(array, read.getNodeKey());
          final long[] keys = plan.tryKeys(read, START.plusSeconds(60));
          assertTrue(read.moveTo(first));
          assertTrue(read.moveToRightSibling());
          final long second = read.getNodeKey();
          assertTrue(read.moveTo(array));
          assertArrayEquals(new long[] {second}, plan.tryKeys(read, Instant.parse(MAR).plusMillis(1)));
          assertTrue(read.moveTo(keys[0]));
          assertTrue(read.moveToLastChild());
          assertEquals(revision == 1
              ? 10
              : 12, read.getNumberValue().intValue());
        }
      }
    }
  }

  @Test
  void rejectsChangedEndpointsMembershipAndNewCommits(@TempDir final Path dir) {
    try (var db = create(dir.resolve("a"), DATA, true);
        var s = db.beginResourceSession("prices");
        var write = s.beginNodeTrx()) {
      assertTrue(write.moveToFirstChild());
      assertTrue(write.moveToFirstChild());
      assertTrue(write.moveToFirstChild());
      write.setStringValue("2024-01-02T00:00:00Z");
      write.commit();
      final var changed = PreparedValidTimeLookup.prepare(s, 2).orElseThrow();
      try (var earlier = s.beginNodeReadOnlyTrx(1); var current = s.beginNodeReadOnlyTrx(2)) {
        assertTrue(earlier.moveToFirstChild());
        assertTrue(current.moveToFirstChild());
        assertNull(changed.tryKeys(earlier, START));
        assertArrayEquals(new long[0], changed.tryKeys(current, START));
      }
      write.moveToDocumentRoot();
      assertTrue(write.moveToFirstChild());
      assertTrue(write.moveToFirstChild());
      write.remove();
      write.commit();
      final var smaller = PreparedValidTimeLookup.prepare(s, 1).orElseThrow();
      try (var earlier = s.beginNodeReadOnlyTrx(2); var current = s.beginNodeReadOnlyTrx(3)) {
        assertTrue(earlier.moveToFirstChild());
        assertTrue(current.moveToFirstChild());
        assertNull(smaller.tryKeys(earlier, START));
        assertNull(changed.tryKeys(current, START));
      }
    }
  }

  @Test
  void sessionAndSweepFenceOffsetReuse(@TempDir final Path dir) {
    try (var db = create(dir.resolve("a"), DATA, true);
        var s = db.beginResourceSession("prices");
        var otherDb = create(dir.resolve("b"), DATA, true);
        var other = otherDb.beginResourceSession("prices");
        var read = s.beginNodeReadOnlyTrx();
        var foreign = other.beginNodeReadOnlyTrx()) {
      final var plan = PreparedValidTimeLookup.prepare(s, 2).orElseThrow();
      assertTrue(read.moveToFirstChild());
      assertTrue(foreign.moveToFirstChild());
      assertNull(plan.tryKeys(foreign, START));
      final var reader = read.getStorageEngineReader();
      reader.getBufferManager().getHOTLookupCache().invalidateResource(reader.getDatabaseId(), reader.getResourceId());
      assertNull(plan.tryKeys(read, START));
    }
  }

  @Test
  void declinesUnprovenArrays(@TempDir final Path dir) {
    int index = 0;
    for (final String json : new String[] {DATA, "[]", FIRST, "[" + FIRST + "," + FIRST + "]",
        "[" + row(MAR, APR) + "," + FIRST + "]", "[" + row(JAN, JAN) + "]",
        "[" + row("2024-01-01T00:00:00.000001Z", FEB) + "]", "[{\"vf\":\"" + JAN + "\"}]"}) {
      try (var db = create(dir.resolve("case" + index), json, index != 0); var s = db.beginResourceSession("prices")) {
        assertTrue(PreparedValidTimeLookup.prepare(s, 10).isEmpty(), json);
      }
      index++;
    }
  }

  @Test
  void adjacentIntervalsAssignTheirSharedEndpointToTheSecondRecord(@TempDir final Path dir) {
    final String adjacent = "[" + FIRST + "," + row(FEB, MAR) + "]";
    try (var db = create(dir.resolve("a"), adjacent, true);
        var s = db.beginResourceSession("prices");
        var read = s.beginNodeReadOnlyTrx()) {
      final var plan = PreparedValidTimeLookup.prepare(s, 2).orElseThrow();
      assertTrue(read.moveToFirstChild());
      final long[] keys = plan.tryKeys(read, Instant.parse(FEB));
      assertTrue(read.moveToLastChild());
      assertArrayEquals(new long[] {read.getNodeKey()}, keys);
    }
  }

  @Test
  void membershipChangeAloneInvalidatesTheProof(@TempDir final Path dir) {
    try (var db = create(dir.resolve("a"), DATA, true);
        var s = db.beginResourceSession("prices");
        var read = s.beginNodeReadOnlyTrx()) {
      final var plan = PreparedValidTimeLookup.prepare(s, 2).orElseThrow();
      assertTrue(read.moveToFirstChild());
      final var reader = read.getStorageEngineReader();
      final var root = reader.getActualRevisionRootPage();
      final var copy = new ValidTimeIndexPage(reader.getValidTimeIndexPage(root));
      final var view = mock(StorageEngineReader.class, delegatesTo(reader));
      doReturn(copy).when(view).getValidTimeIndexPage(root);
      final var cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(read));
      doReturn(view).when(cursor).getStorageEngineReader();
      assertArrayEquals(plan.tryKeys(read, START), plan.tryKeys(cursor, START));
      // First valid-time index in this resource has id zero. Change only its paired root on a copy.
      copy.getIndirectPageReference(Constants.INP_REFERENCE_COUNT - 1).setKey(Constants.NULL_ID_LONG);
      assertNull(plan.tryKeys(cursor, START));
    }
  }

  @Test
  void incompleteOrExcessTraversalCannotPublishAPartialPlan(@TempDir final Path dir) {
    try (var db = create(dir.resolve("a"), DATA, true); var s = db.beginResourceSession("prices")) {
      for (int length : new int[] {0, 1, 3}) {
        try (var read = s.beginNodeReadOnlyTrx()) {
          final var cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(read));
          final var view = mock(JsonResourceSession.class, delegatesTo(s));
          doReturn(cursor).when(view).beginNodeReadOnlyTrx();
          if (length == 0) {
            doAnswer(call -> !read.isArray() && read.moveToFirstChild()).when(cursor).moveToFirstChild();
          } else {
            doAnswer(call -> {
              if (!read.isObject()) {
                return read.moveToRightSibling();
              }
              return length == 3 && (read.moveToRightSibling() || read.moveToLeftSibling());
            }).when(cursor).moveToRightSibling();
          }
          assertTrue(PreparedValidTimeLookup.prepare(view, 2).isEmpty());
        }
      }
    }
  }

  @Test
  void unpairedIndexIdsDeclineBeforeOpeningEitherRoot(@TempDir final Path dir) {
    try (var db = create(dir.resolve("a"), DATA, true); var session = db.beginResourceSession("prices")) {
      final int revision = session.getMostRecentRevisionNumber();
      final var controller = session.getRtxIndexController(revision);
      final var catalogue = mock(Indexes.class, delegatesTo(controller.getIndexes()));
      final var view = mock(JsonIndexController.class, delegatesTo(controller));
      doReturn(catalogue).when(view).getIndexes();
      final var wrapped = mock(JsonResourceSession.class, delegatesTo(session));
      doReturn(view).when(wrapped).getRtxIndexController(revision);
      for (final int id : new int[] {-1, Constants.INP_REFERENCE_COUNT / 2, Constants.INP_REFERENCE_COUNT}) {
        final var def = IndexDefs.createValidTimeIdxDef(Set.of(), id, IndexDef.DbType.JSON);
        doReturn(Set.of(def)).when(catalogue).getIndexDefs();
        assertTrue(PreparedValidTimeLookup.prepare(wrapped, 2).isEmpty());
      }
    }
  }

  @Test
  void aDeclinedCandidateStillLeavesTheNextOneTheRootArray(@TempDir final Path dir) {
    try (var db = create(dir.resolve("a"), DATA, true); var s = db.beginResourceSession("prices")) {
      try (var write = s.beginNodeTrx()) {
        ValidTimeIndexes.createIntervalIndex(s.getWtxIndexController(write.getRevisionNumber()), write,
            ValidTimeIndexes.defaultPaths(s.getResourceConfig().getValidTimeConfig()), "test", "prices");
        write.commit();
      }
      final long first;
      try (var read = s.beginNodeReadOnlyTrx()) {
        assertEquals(2,
            s.getRtxIndexController(read.getRevisionNumber())
             .getIndexes()
             .getIndexDefs()
             .stream()
             .filter(IndexDef::isValidTimeIndex)
             .count());
        assertTrue(read.moveToFirstChild());
        assertTrue(read.moveToFirstChild());
        first = read.getNodeKey();
      }
      try (var read = s.beginNodeReadOnlyTrx()) {
        final var cursor = mock(JsonNodeReadOnlyTrx.class, delegatesTo(read));
        final var view = mock(JsonResourceSession.class, delegatesTo(s));
        doReturn(cursor).when(view).beginNodeReadOnlyTrx();
        final int[] recordChecks = {0};
        doAnswer(call -> ++recordChecks[0] != 1 && read.isObject()).when(cursor).isObject();
        final var plan = PreparedValidTimeLookup.prepare(view, 2).orElseThrow();
        assertTrue(recordChecks[0] > 1);
        try (var current = s.beginNodeReadOnlyTrx()) {
          assertTrue(current.moveToFirstChild());
          assertArrayEquals(new long[] {first}, plan.tryKeys(current, START));
        }
      }
    }
  }

  @Test
  void recreatedIndexUsesItsOwnMetadataAndCatalogueFloor(@TempDir final Path dir) {
    try (var db = create(dir.resolve("a"), DATA, true);
        var s = db.beginResourceSession("prices");
        var write = s.beginNodeTrx()) {
      final JsonIndexController controller = s.getWtxIndexController(write.getRevisionNumber());
      final var original =
          controller.getIndexes().getIndexDefs().stream().filter(IndexDef::isValidTimeIndex).findFirst().orElseThrow();
      controller.dropIndexes(Set.of(original), write);
      write.commit();
      assertTrue(PreparedValidTimeLookup.prepare(s, 2).isEmpty());
      final JsonIndexController rebuilding = s.getWtxIndexController(write.getRevisionNumber());
      final var replacement = ValidTimeIndexes.createIntervalIndex(rebuilding, write,
          ValidTimeIndexes.defaultPaths(s.getResourceConfig().getValidTimeConfig()), "test", "prices");
      assertTrue(replacement.getID() > original.getID());
      write.commit();
      final var plan = PreparedValidTimeLookup.prepare(s, 2).orElseThrow();
      try (var previous = s.beginNodeReadOnlyTrx(1); var current = s.beginNodeReadOnlyTrx()) {
        assertTrue(previous.moveToFirstChild());
        assertTrue(current.moveToFirstChild());
        assertNull(plan.tryKeys(previous, START));
        assertEquals(1, plan.tryKeys(current, START).length);
      }
    }
  }
}
