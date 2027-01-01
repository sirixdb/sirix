package io.sirix.revert;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.temporal.AllTimeAxis;
import io.sirix.axis.temporal.FirstAxis;
import io.sirix.axis.temporal.FutureAxis;
import io.sirix.axis.temporal.LastAxis;
import io.sirix.axis.temporal.NextAxis;
import io.sirix.axis.temporal.PastAxis;
import io.sirix.axis.temporal.PrefetchedAllTimeAxis;
import io.sirix.axis.temporal.PrefetchedFutureAxis;
import io.sirix.axis.temporal.PrefetchedPastAxis;
import io.sirix.axis.temporal.PreviousAxis;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

/**
 * VER-208: a temporal axis yields every revision of its range that holds the node; a gap that a
 * revert opened or closed does not end it. The expectations are the existence tables of
 * {@link RevertScript}: z is in revisions 1, 3, 4, 7, 10 and 14, n in revision 4, m in 5, 6 and 9.
 */
@Verifies("VER-208")
final class TemporalAxesAcrossRevertsConformanceTest {

  @TempDir
  Path temporary;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void jsonAxesFollowANodeAcrossEveryGap(final VersioningType versioning) {
    final Path path = temporary.resolve("json-" + versioning);
    try (final Database<JsonResourceSession> database = RevertScript.createJson(path, versioning);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      RevertScript.writeJson(writer);
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
      assertAxes(session, RevertScript.JSON_Z, RevertScript.JSON_N, RevertScript.JSON_M);
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void xmlAxesFollowANodeAcrossEveryGap(final VersioningType versioning) {
    final Path path = temporary.resolve("xml-" + versioning);
    try (final Database<XmlResourceSession> database = RevertScript.createXml(path, versioning);
        final XmlResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final XmlNodeTrx writer = session.beginNodeTrx()) {
      RevertScript.writeXml(writer);
    }
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path);
        final XmlResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
      assertAxes(session, RevertScript.XML_Z, RevertScript.XML_N, RevertScript.XML_M);
    }
  }

  @Test
  void anAxisOpensOnlyTheRevisionsItNeeds() {
    final Path path = temporary.resolve("opens");
    try (final Database<JsonResourceSession> database = RevertScript.createJson(path, VersioningType.FULL);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      RevertScript.writeJson(writer);
      // n is in revision 4 only. After the miss in revision 5 only a revert can bring it back, so the
      // axis opens the revert revisions 6, 7, 8, 9, 10, 12 and 14 and neither 11, 13 nor 15.
      assertEquals(8,
          opened(session, 4, RevertScript.JSON_N, at -> new FutureAxis<>(session, at, IncludeSelf.NO), List.of()));
      // Revision 4 published no revert, so n was created there and no older revision can hold it.
      assertEquals(1,
          opened(session, 4, RevertScript.JSON_N, at -> new PastAxis<>(session, at, IncludeSelf.NO), List.of()));
      // m is in 5, 6 and 9. Below 5, a revert revision, the axis must look at 4, where the key of m is
      // not allocated yet: no older revision can hold it either.
      assertEquals(5,
          opened(session, 9, RevertScript.JSON_M, at -> new PastAxis<>(session, at, IncludeSelf.NO), List.of(6, 5)));
    }
  }

  @Test
  void withoutARevertAnAxisEndsAtTheFirstRevisionWithoutTheNode() {
    final Path path = temporary.resolve("no-revert");
    try (final Database<JsonResourceSession> database = RevertScript.createJson(path, VersioningType.FULL);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
      final long z = writeWithoutARevert(session);
      assertEquals(2, opened(session, 2, z, at -> new FutureAxis<>(session, at, IncludeSelf.NO), List.of(3)),
          "revisions 3 and 4, and none of 5 to 8");
      assertEquals(1, opened(session, 2, z, at -> new PastAxis<>(session, at, IncludeSelf.NO), List.of()),
          "revision 1 only");
      assertEquals(3, opened(session, 3, z, at -> new AllTimeAxis<>(session, at), List.of(2, 3)),
          "the stored history names revision 2 as the first; revisions 2, 3 and 4 are opened");
    }
  }

  @Test
  void withoutAStoredHistoryAnAllTimeAxisStartsAtTheFirstCommit() {
    try (final Database<JsonResourceSession> database =
        RevertScript.createJson(temporary.resolve("no-history"), VersioningType.FULL)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder("plain").storeNodeHistory(false).build()));
      try (final JsonResourceSession session = database.beginResourceSession("plain")) {
        final long z = writeWithoutARevert(session);
        assertEquals(4, opened(session, 3, z, at -> new AllTimeAxis<>(session, at), List.of(2, 3)),
            "revisions 1 to 4, and not the empty revision 0");
      }
    }
  }

  /**
   * No older revision can hold a node that was not allocated yet: the prefetching axis stops, too.
   */
  @Test
  void aPrefetchingPastAxisStopsWhereTheNodeWasCreated() {
    try (
        final Database<JsonResourceSession> database =
            RevertScript.createJson(temporary.resolve("late"), VersioningType.FULL);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":\"one\"}"), JsonNodeTrx.Commit.NO);
      writer.commit(); // 1
      for (int revision = 2; revision <= 19; revision++) {
        assertTrue(writer.moveTo(2));
        writer.setStringValue("value " + revision);
        writer.commit(); // 2 to 19
      }
      assertTrue(writer.moveTo(1));
      writer.insertObjectRecordAsFirstChild("late", new StringValue("1"));
      final long late = writer.getNodeKey();
      writer.commit(); // 20
      final int opened =
          opened(session, 20, late, at -> new PrefetchedPastAxis<>(session, at, IncludeSelf.NO), List.of());
      // Revision 19 ends the walk; when it is read, at most four more have been asked for.
      assertTrue(opened <= 5, "opened " + opened + " of the 19 older revisions");
    }
  }

  /** The axes over a range of revisions. */
  private enum Ranged {
    ALL_TIMES, FUTURE, PAST, PREFETCHED_ALL_TIMES, PREFETCHED_FUTURE, PREFETCHED_PAST;

    AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> from(final JsonResourceSession session,
        final JsonNodeReadOnlyTrx at) {
      return switch (this) {
        case ALL_TIMES -> new AllTimeAxis<>(session, at);
        case FUTURE -> new FutureAxis<>(session, at, IncludeSelf.NO);
        case PAST -> new PastAxis<>(session, at, IncludeSelf.NO);
        case PREFETCHED_ALL_TIMES -> new PrefetchedAllTimeAxis<>(session, at);
        case PREFETCHED_FUTURE -> new PrefetchedFutureAxis<>(session, at, IncludeSelf.NO);
        case PREFETCHED_PAST -> new PrefetchedPastAxis<>(session, at, IncludeSelf.NO);
      };
    }
  }

  /** The axis finds a revision without the node and fails while it looks where to go on. */
  @ParameterizedTest
  @EnumSource(Ranged.class)
  @Verifies("VER-208")
  @Verifies("QRY-804")
  void aFailureAtAGapLeavesNoReader(final Ranged ranged) {
    try (
        final Database<JsonResourceSession> database =
            RevertScript.createJson(temporary.resolve("failure"), VersioningType.FULL);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
      final long z = writeWithoutARevert(session);
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.revertTo(2);
        writer.commit(); // 9 brings the node back
      }
      final IllegalStateException unreadable = new IllegalStateException("unreadable revision");
      final JsonResourceSession failing = mock(JsonResourceSession.class, delegatesTo(session));
      doAnswer(begin -> {
        final JsonNodeReadOnlyTrx reader =
            mock(JsonNodeReadOnlyTrx.class, delegatesTo(session.beginNodeReadOnlyTrx(begin.<Integer>getArgument(0))));
        doThrow(unreadable).when(reader).getStorageEngineReader();
        doThrow(unreadable).when(reader).getMaxNodeKey();
        return reader;
      }).when(failing).beginNodeReadOnlyTrx(anyInt());
      // The gap, revisions 4 to 8, lies ahead of every axis.
      final int from = ranged == Ranged.PAST || ranged == Ranged.PREFETCHED_PAST
          ? 9
          : 3;
      try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx(from)) {
        assertTrue(at.moveTo(z));
        final int transactions = session.activeTrxCount();
        final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis = ranged.from(failing, at);
        assertSame(unreadable, assertThrows(IllegalStateException.class, () -> {
          while (axis.hasNext()) {
            axis.next().close();
          }
        }));
        assertEquals(transactions, session.activeTrxCount(), "the axis closed every reader it did not yield");
      }
    }
  }

  /** Eight revisions; the node whose key is returned is in revisions 2 and 3 only. */
  private static long writeWithoutARevert(final JsonResourceSession session) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":\"one\"}"), JsonNodeTrx.Commit.NO);
      writer.commit(); // 1
      assertTrue(writer.moveTo(1));
      writer.insertObjectRecordAsFirstChild("z", new StringValue("zed"));
      final long z = writer.getNodeKey();
      writer.commit(); // 2
      assertTrue(writer.moveTo(2));
      writer.setStringValue("two");
      writer.commit(); // 3
      assertTrue(writer.moveTo(z));
      writer.remove();
      writer.commit(); // 4
      for (int revision = 5; revision <= 8; revision++) {
        assertTrue(writer.moveTo(2));
        writer.setStringValue("value " + revision);
        writer.commit(); // 5 to 8
      }
      return z;
    }
  }

  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> void assertAxes(
      final ResourceSession<R, W> session, final long z, final long n, final long m) {
    final List<Integer> zRevisions = List.of(1, 3, 4, 7, 10, 14);
    for (final int start : new int[] {1, 4, 14}) {
      assertEquals(zRevisions, yielded(session, start, z, at -> new AllTimeAxis<>(session, at)), "all-time " + start);
      assertEquals(zRevisions, yielded(session, start, z, at -> new PrefetchedAllTimeAxis<>(session, at)),
          "prefetched all-time " + start);
    }
    assertEquals(List.of(1, 3, 4, 7), yielded(session, 1, z, at -> new PrefetchedAllTimeAxis<>(session, at, 9)),
        "all-time bounded by revision 9");

    assertEquals(List.of(3, 4, 7, 10, 14), yielded(session, 1, z, at -> new FutureAxis<>(session, at)));
    assertEquals(List.of(3, 4, 7, 10, 14), yielded(session, 1, z, at -> new PrefetchedFutureAxis<>(session, at)));
    assertEquals(List.of(4, 7, 10, 14), yielded(session, 4, z, at -> new FutureAxis<>(session, at, IncludeSelf.YES)));
    assertEquals(List.of(4, 7, 10, 14),
        yielded(session, 4, z, at -> new PrefetchedFutureAxis<>(session, at, IncludeSelf.YES)));
    assertEquals(List.of(), yielded(session, 14, z, at -> new FutureAxis<>(session, at, IncludeSelf.NO)));
    assertEquals(List.of(), yielded(session, 14, z, at -> new PrefetchedFutureAxis<>(session, at, IncludeSelf.NO)));
    assertEquals(List.of(3, 4, 7),
        yielded(session, 1, z, at -> new PrefetchedFutureAxis<>(session, at, IncludeSelf.NO, 9)),
        "future bounded by revision 9");
    assertEquals(List.of(3, 4, 7, 10),
        yielded(session, 1, z, at -> new PrefetchedFutureAxis<>(session, at, IncludeSelf.NO, 10)),
        "future bounded by a revision that published a revert");

    assertEquals(List.of(10, 7, 4, 3, 1), yielded(session, 14, z, at -> new PastAxis<>(session, at)));
    assertEquals(List.of(10, 7, 4, 3, 1), yielded(session, 14, z, at -> new PrefetchedPastAxis<>(session, at)));
    assertEquals(List.of(7, 4, 3, 1), yielded(session, 7, z, at -> new PastAxis<>(session, at, IncludeSelf.YES)));
    assertEquals(List.of(7, 4, 3, 1),
        yielded(session, 7, z, at -> new PrefetchedPastAxis<>(session, at, IncludeSelf.YES)));
    assertEquals(List.of(3, 1), yielded(session, 4, z, at -> new PastAxis<>(session, at, IncludeSelf.NO)));
    assertEquals(List.of(3, 1), yielded(session, 4, z, at -> new PrefetchedPastAxis<>(session, at, IncludeSelf.NO)));
    assertEquals(List.of(), yielded(session, 1, z, at -> new PastAxis<>(session, at, IncludeSelf.NO)));
    assertEquals(List.of(), yielded(session, 1, z, at -> new PrefetchedPastAxis<>(session, at, IncludeSelf.NO)));

    // n: created in revision 4, taken away for good by the revert of revision 5.
    assertEquals(List.of(4), yielded(session, 4, n, at -> new AllTimeAxis<>(session, at)));
    assertEquals(List.of(4), yielded(session, 4, n, at -> new PrefetchedAllTimeAxis<>(session, at)));
    assertEquals(List.of(), yielded(session, 4, n, at -> new FutureAxis<>(session, at)));
    assertEquals(List.of(), yielded(session, 4, n, at -> new PrefetchedFutureAxis<>(session, at)));
    assertEquals(List.of(), yielded(session, 4, n, at -> new PastAxis<>(session, at)));
    assertEquals(List.of(), yielded(session, 4, n, at -> new PrefetchedPastAxis<>(session, at)));

    // m: created by the commit that published the revert of revision 5.
    assertEquals(List.of(5, 6, 9), yielded(session, 6, m, at -> new AllTimeAxis<>(session, at)));
    assertEquals(List.of(5, 6, 9), yielded(session, 6, m, at -> new PrefetchedAllTimeAxis<>(session, at)));
    assertEquals(List.of(6, 9), yielded(session, 5, m, at -> new FutureAxis<>(session, at)));
    assertEquals(List.of(6, 9), yielded(session, 5, m, at -> new PrefetchedFutureAxis<>(session, at)));
    assertEquals(List.of(6, 5), yielded(session, 9, m, at -> new PastAxis<>(session, at)));
    assertEquals(List.of(6, 5), yielded(session, 9, m, at -> new PrefetchedPastAxis<>(session, at)));
    assertEquals(List.of(9, 6, 5), yielded(session, 9, m, at -> new PastAxis<>(session, at, IncludeSelf.YES)));
    assertEquals(List.of(9, 6, 5),
        yielded(session, 9, m, at -> new PrefetchedPastAxis<>(session, at, IncludeSelf.YES)));

    // The single-revision axes look at one revision and need no gap handling.
    assertEquals(List.of(4), yielded(session, 3, z, at -> new NextAxis<>(session, at)));
    assertEquals(List.of(), yielded(session, 1, z, at -> new NextAxis<>(session, at)));
    assertEquals(List.of(3), yielded(session, 4, z, at -> new PreviousAxis<>(session, at)));
    assertEquals(List.of(), yielded(session, 3, z, at -> new PreviousAxis<>(session, at)));
    assertEquals(List.of(1), yielded(session, 14, z, at -> new FirstAxis<>(session, at)));
    assertEquals(List.of(), yielded(session, 5, m, at -> new FirstAxis<>(session, at)));
    assertEquals(List.of(), yielded(session, 1, z, at -> new LastAxis<>(session, at)));
  }

  /** The revisions the axis yields when it starts on {@code key} in revision {@code start}. */
  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> List<Integer> yielded(
      final ResourceSession<R, W> session, final int start, final long key,
      final Function<R, AbstractTemporalAxis<R, W>> axisOf) {
    final List<Integer> revisions = new ArrayList<>();
    final int openBefore = session.activeTrxCount();
    try (final R at = session.beginNodeReadOnlyTrx(start)) {
      assertTrue(at.moveTo(key), "fixture: key " + key + " is in revision " + start);
      try (final AbstractTemporalAxis<R, W> axis = axisOf.apply(at)) {
        while (axis.hasNext()) {
          final R yielded = axis.next();
          assertEquals(key, yielded.getNodeKey());
          revisions.add(yielded.getRevisionNumber());
          yielded.close();
        }
        // VER-208: at its end an axis has closed every transaction it opened and did not yield;
        // the caller closed the yielded ones, so only the start cursor is left.
        assertEquals(openBefore + 1, session.activeTrxCount(),
            "an axis at its end holds no read transaction: key " + key + " from revision " + start);
      }
    }
    assertEquals(openBefore, session.activeTrxCount());
    return revisions;
  }

  /**
   * How many read transactions the axis opened, after checking what it yields. The session numbers
   * its transactions; the step between two of them is measured, not assumed.
   */
  private static int opened(final JsonResourceSession session, final int start, final long key,
      final Function<JsonNodeReadOnlyTrx, AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx>> axisOf,
      final List<Integer> expected) {
    final int step;
    final int before;
    try (final JsonNodeReadOnlyTrx first = session.beginNodeReadOnlyTrx();
        final JsonNodeReadOnlyTrx second = session.beginNodeReadOnlyTrx()) {
      step = second.getId() - first.getId();
      before = second.getId();
    }
    assertTrue(step > 0, "fixture: transaction ids grow");
    assertEquals(expected, yielded(session, start, key, axisOf));
    try (final JsonNodeReadOnlyTrx probe = session.beginNodeReadOnlyTrx()) {
      final int ids = probe.getId() - before;
      assertEquals(0, ids % step, "fixture: every transaction takes the same number of ids");
      // One transaction is the start cursor and one is this probe; the axis opened the rest.
      return ids / step - 2;
    }
  }
}
