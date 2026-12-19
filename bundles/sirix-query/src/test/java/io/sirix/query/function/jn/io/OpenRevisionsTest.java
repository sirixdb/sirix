package io.sirix.query.function.jn.io;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.type.SequenceType;
import io.brackit.query.sequence.ItemSequence;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.query.json.JsonDBCollection;
import io.sirix.query.json.JsonDBCollectionImpl;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.json.JsonDBStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

final class OpenRevisionsTest {
  private static final Instant FIRST = Instant.parse("2021-01-01T00:00:00Z");
  private static final Instant LAST = FIRST.plusSeconds(2);

  private static Sequence range(final JsonDBCollection collection, final Instant from, final Instant to) {
    final JsonDBStore store = mock(JsonDBStore.class);
    when(store.lookup("db")).thenReturn(collection);
    final QueryContext context = mock(QueryContext.class);
    when(context.getJsonItemStore()).thenReturn(store);
    final var function = new OpenRevisions(OpenRevisions.OPEN_REVISIONS, new Signature(SequenceType.ITEM_SEQUENCE));
    return function.execute(null, context,
        new Sequence[] {new Str("db"), new Str("r"), new DateTime(from.toString()), new DateTime(to.toString())});
  }

  @Test
  @SuppressWarnings("unchecked")
  void oneBorrowPerRangeAndOneReaderPerDistinctRevision(@TempDir final Path path) {
    final Path database = path.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder("r").customCommitTimestamps(true).build());
      try (var session = db.beginResourceSession("r")) {
        try (var writer = session.beginNodeTrx()) {
          writer.insertArrayAsFirstChild();
          writer.commit(null, FIRST);
          writer.commit(null, FIRST.plusSeconds(1));
          writer.commit(null, LAST);
        }
        final int baseline = session.activeTrxCount();
        final Database<JsonResourceSession> handle = mock(Database.class);
        when(handle.beginResourceSession("r")).thenReturn(session);
        final var collection = new JsonDBCollectionImpl("db", handle);
        try (var items = range(collection, FIRST, LAST).iterate()) {
          for (int revision = 1; revision <= 3; revision++) {
            try (var reader = ((JsonDBItem) items.next()).getTrx()) {
              assertEquals(revision, reader.getRevisionNumber());
            }
          }
          assertNull(items.next());
        }
        verify(handle).beginResourceSession("r");
        assertEquals(baseline, session.activeTrxCount());
        try (var items = range(collection, FIRST, FIRST.plusNanos(1000)).iterate()) {
          try (var reader = ((JsonDBItem) items.next()).getTrx()) {
            assertEquals(1, reader.getRevisionNumber());
            assertEquals(baseline + 1, session.activeTrxCount());
          }
          assertNull(items.next());
        }
        final Instant beforeFirst = FIRST.minusSeconds(1);
        assertThrows(QueryException.class, () -> range(collection, beforeFirst, LAST));
        assertEquals(baseline, session.activeTrxCount());
        try (var writer = session.beginNodeTrx()) {
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.remove();
          writer.commit(null, LAST.plusSeconds(1));
        }
        try (var items = range(collection, FIRST, LAST.plusSeconds(1)).iterate()) {
          for (int revision = 1; revision <= 3; revision++) {
            try (var reader = ((JsonDBItem) items.next()).getTrx()) {
              assertEquals(revision, reader.getRevisionNumber());
            }
          }
          assertNull(items.next());
        }
        assertEquals(baseline, session.activeTrxCount());
        final Instant recreated = LAST.plusSeconds(2);
        final Sequence allEmpty = range(collection, LAST.plusSeconds(1), recreated);
        assertNotNull(allEmpty);
        assertEquals(0, allEmpty.size().intValue());
        try (var items = allEmpty.iterate()) {
          assertNull(items.next());
        }
        assertEquals(baseline, session.activeTrxCount());
        try (var writer = session.beginNodeTrx()) {
          writer.moveToDocumentRoot();
          writer.insertArrayAsFirstChild();
          writer.commit(null, recreated);
        }
        try (var items = range(collection, FIRST, recreated).iterate()) {
          for (final int revision : new int[] {1, 2, 3, 5}) {
            try (var reader = ((JsonDBItem) items.next()).getTrx()) {
              assertEquals(revision, reader.getRevisionNumber());
            }
          }
          assertNull(items.next());
        }
        assertEquals(baseline, session.activeTrxCount());
        assertThrows(QueryException.class, () -> range(collection, beforeFirst, recreated));
        assertEquals(baseline, session.activeTrxCount());
        assertFalse(session.isClosed());
      }
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void aPrunedRevisionInTheRangeReleasesTheReadersAlreadyOpened(@TempDir final Path path) {
    final Path database = path.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder("r").customCommitTimestamps(true).build());
      try (var session = db.beginResourceSession("r")) {
        try (var writer = session.beginNodeTrx()) {
          writer.insertArrayAsFirstChild();
          writer.commit(null, FIRST);
          writer.commit(null, FIRST.plusSeconds(1));
          writer.commit(null, LAST);
        }
        final int baseline = session.activeTrxCount();
        final JsonResourceSession bounded = mock(JsonResourceSession.class);
        when(bounded.getMostRecentRevisionNumber()).thenReturn(3);
        when(bounded.getRevisionNumber(any(Instant.class), eq(3))).thenReturn(1, 3);
        when(bounded.beginNodeReadOnlyTrx(1)).thenAnswer(invocation -> session.beginNodeReadOnlyTrx(1));
        when(bounded.beginNodeReadOnlyTrx(2)).thenAnswer(invocation -> session.beginNodeReadOnlyTrx(2));
        when(bounded.beginNodeReadOnlyTrx(3)).thenThrow(new SirixRevisionPrunedException(3, Instant.EPOCH));
        final Database<JsonResourceSession> handle = mock(Database.class);
        when(handle.beginResourceSession("r")).thenReturn(bounded);
        final var collection = new JsonDBCollectionImpl("db", handle);
        assertThrows(SirixRevisionPrunedException.class, () -> range(collection, FIRST, LAST));
        assertEquals(baseline, session.activeTrxCount());
        verify(bounded, never()).close();
        assertFalse(session.isClosed());
      }
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void aRangeFarFromRevisionZeroIsSizedByTheRangeAlone() {
    final int ceiling = 1_500_000_002;
    final JsonResourceSession session = mock(JsonResourceSession.class);
    when(session.getMostRecentRevisionNumber()).thenReturn(ceiling);
    when(session.getRevisionNumber(any(Instant.class), eq(ceiling))).thenReturn(ceiling - 2, ceiling - 1);
    when(session.beginNodeReadOnlyTrx(anyInt())).thenAnswer(invocation -> mock(JsonNodeReadOnlyTrx.class));
    final Database<JsonResourceSession> handle = mock(Database.class);
    when(handle.beginResourceSession("r")).thenReturn(session);
    final var collection = new JsonDBCollectionImpl("db", handle);
    final Sequence result = range(collection, FIRST, LAST);
    assertNotNull(result);
    assertEquals(0, result.size().intValue());
    verify(session).beginNodeReadOnlyTrx(ceiling - 2);
    verify(session).beginNodeReadOnlyTrx(ceiling - 1);
    verify(session, never()).beginNodeReadOnlyTrx(ceiling);
  }

  @Test
  @SuppressWarnings("unchecked")
  void aReversedRangeIsRejectedBeforeASessionIsBorrowed(@TempDir final Path path) {
    final Path database = path.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder("r").customCommitTimestamps(true).build());
      try (var session = db.beginResourceSession("r")) {
        try (var writer = session.beginNodeTrx()) {
          writer.insertArrayAsFirstChild();
          writer.commit(null, FIRST);
        }
        final Database<JsonResourceSession> handle = mock(Database.class);
        when(handle.beginResourceSession("r")).thenReturn(session);
        final var collection = new JsonDBCollectionImpl("db", handle);

        assertThrows(IllegalArgumentException.class, () -> collection.openRevisions("r", LAST, FIRST));
        verify(handle, never()).beginResourceSession("r");

        final int baseline = session.activeTrxCount();
        final Sequence single = collection.openRevisions("r", FIRST, FIRST);
        assertNotNull(single);
        assertEquals(1, single.size().intValue());
        try (var items = single.iterate()) {
          try (var reader = ((JsonDBItem) items.next()).getTrx()) {
            assertEquals(1, reader.getRevisionNumber());
          }
          assertNull(items.next());
        }
        assertEquals(baseline, session.activeTrxCount());

        // jn:open-revisions keeps its own stricter contract: the range must advance in time.
        assertThrows(QueryException.class, () -> range(collection, LAST, FIRST));
        assertThrows(QueryException.class, () -> range(collection, FIRST, FIRST));
      }
    }
  }

  @Test
  void everyCollectionAnswersTheRangeThroughItsOwnReadPolicy() {
    final JsonDBCollection denying = mock(JsonDBCollection.class);
    when(denying.openRevisions("r", FIRST, LAST)).thenThrow(new SecurityException("denied"));
    assertThrows(SecurityException.class, () -> range(denying, FIRST, LAST));
    verify(denying).openRevisions("r", FIRST, LAST);

    final JsonDBCollection delegating = mock(JsonDBCollection.class);
    final Sequence sequence = new ItemSequence();
    when(delegating.openRevisions("r", FIRST, LAST)).thenReturn(sequence);
    assertSame(sequence, range(delegating, FIRST, LAST));

    final JsonDBCollection later = mock(JsonDBCollection.class);
    assertThrows(QueryException.class, () -> range(later, FIRST, LAST));
    verify(later).openRevisions("r", FIRST, LAST);
  }
}
