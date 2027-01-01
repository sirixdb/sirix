package io.sirix.revert;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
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
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonResourceCopy;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-207, VER-208, TXN-406: for random sequences of insert, update, delete, revert and commit, the
 * history of every node and every temporal axis equal a brute-force walk over all revisions. The
 * walk opens every revision with a plain cursor and notes, for every key, whether it is there and
 * which value it has. Every write stores a value no other write stores, so two revisions show the
 * same write of a node exactly when they show the same value. The readers are checked on the open
 * resource, after a cold reopen, and on an identity history copy.
 */
@Verifies("VER-207")
@Verifies("VER-208")
@Verifies("TXN-406")
final class NodeHistoryAcrossRevertsPropertyTest {

  private static final long OBJECT = 1;

  @Property(tries = 40)
  void historiesAndAxesEqualAWalkOverAllRevisions(
      @ForAll @Size(min = 6, max = 40) final List<@IntRange(min = 0, max = 11_999) Integer> steps,
      @ForAll final VersioningType versioning) throws IOException {
    final Path root = Files.createTempDirectory("sirix-revert-history-");
    final Path source = root.resolve("source");
    final Path copy = root.resolve("copy");
    try {
      final Walk walked;
      try (final Database<JsonResourceSession> database = RevertScript.createJson(source, versioning);
          final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          write(writer, steps);
        }
        walked = walk(session);
        assertReaders(session, walked.values(), "open resource");
        copyHistory(session, copy, versioning);
      }
      Databases.clearGlobalCaches();
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(source);
          final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
        assertReaders(session, walked.values(), "reopened resource");
      }
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(copy);
          final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE)) {
        final Walk copied = walk(session);
        assertEquals(walked.values().length, copied.values().length, "the copy has every revision");
        for (int revision = 1; revision < walked.values().length; revision++) {
          assertArrayEquals(walked.values()[revision], copied.values()[revision],
              "content of copied revision " + revision);
        }
        assertArrayEquals(walked.lastReverts(), copied.lastReverts(), "last-revert revisions of the copy");
        assertReaders(session, walked.values(), "history copy");
      }
    } finally {
      Databases.clearGlobalCaches();
      Databases.removeDatabase(source);
      Databases.removeDatabase(copy);
      Files.deleteIfExists(root);
    }
  }

  /**
   * What the brute-force walk saw. {@code values[revision][key]} is the value the key shows in the
   * revision, {@code null} when the revision does not hold the key; row 0 is revision 0, which holds
   * nothing. {@code lastReverts[revision]} is the last-revert revision of the revision's root.
   */
  private record Walk(String[][] values, int[] lastReverts) {
  }

  /**
   * Run the steps. Each number is one step: its remainder by twelve picks the operation, the quotient
   * picks the node or the revision. Revision 1 holds the empty object every member lives in.
   */
  private static void write(final JsonNodeTrx writer, final List<Integer> steps) {
    final JsonResourceSession session = writer.getResourceSession();
    writer.insertObjectAsFirstChild();
    assertEquals(OBJECT, writer.getNodeKey());
    writer.commit();
    int written = 0;
    for (final int step : steps) {
      final int argument = step / 12;
      switch (step % 12) {
        case 0, 1, 2 -> {
          assertTrue(writer.moveTo(OBJECT));
          writer.insertObjectRecordAsFirstChild("m" + written, new StringValue("v" + written));
          written++;
        }
        case 3, 4, 5 -> {
          final List<Long> members = members(writer);
          if (!members.isEmpty()) {
            assertTrue(writer.moveTo(members.get(argument % members.size())));
            writer.setStringValue("v" + written);
            written++;
          }
        }
        case 6 -> {
          final List<Long> members = members(writer);
          if (!members.isEmpty()) {
            assertTrue(writer.moveTo(members.get(argument % members.size())));
            writer.remove();
          }
        }
        case 7, 8 -> writer.commit();
        case 9, 10 -> writer.revertTo(1 + argument % session.getMostRecentRevisionNumber());
        default -> {
          writer.revertTo(1 + argument % session.getMostRecentRevisionNumber());
          writer.commit();
        }
      }
    }
    writer.commit();
  }

  private static List<Long> members(final JsonNodeTrx writer) {
    final List<Long> members = new ArrayList<>();
    assertTrue(writer.moveTo(OBJECT));
    if (writer.moveToFirstChild()) {
      do {
        members.add(writer.getNodeKey());
      } while (writer.moveToRightSibling());
    }
    return members;
  }

  /** Open every revision with a plain cursor and note what every key shows there. */
  private static Walk walk(final JsonResourceSession session) {
    final int head = session.getMostRecentRevisionNumber();
    final int keys;
    try (final JsonNodeReadOnlyTrx newest = session.beginNodeReadOnlyTrx(head)) {
      keys = (int) newest.getMaxNodeKey() + 1;
    }
    final String[][] values = new String[head + 1][keys];
    final int[] lastReverts = new int[head + 1];
    for (int revision = 1; revision <= head; revision++) {
      try (final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(revision)) {
        for (int key = 1; key < keys; key++) {
          if (cursor.moveTo(key)) {
            values[revision][key] = key == OBJECT
                ? "{}"
                : Objects.requireNonNull(cursor.getValue());
          }
        }
        lastReverts[revision] = cursor.getStorageEngineReader().getActualRevisionRootPage().getLastRevertRevision();
      }
    }
    return new Walk(values, lastReverts);
  }

  private static void assertReaders(final JsonResourceSession session, final String[][] walked, final String where) {
    final int head = walked.length - 1;
    assertEquals(head, session.getMostRecentRevisionNumber(), where);
    for (int key = 1; key < walked[0].length; key++) {
      final List<Integer> holding = new ArrayList<>();
      final List<Integer> changes = new ArrayList<>();
      for (int revision = 1; revision <= head; revision++) {
        if (walked[revision][key] != null) {
          holding.add(revision);
        }
        if (!Objects.equals(walked[revision][key], walked[revision - 1][key])) {
          changes.add(revision);
        }
      }
      final String what = where + ", key " + key;
      if (holding.isEmpty()) {
        // Allocated and removed inside one commit: in no revision, so no walk can see it (VER-207).
        assertTrue(session.getRecordChangeRevisions(key).length <= 1, what);
        continue;
      }
      assertHistory(session, key, walked, changes, what);
      assertAxes(session, key, holding, head, what);
    }
  }

  private static void assertHistory(final JsonResourceSession session, final long key, final String[][] walked,
      final List<Integer> changes, final String what) {
    final int head = walked.length - 1;
    assertEquals(changes, list(session.getRecordChangeRevisions(key)), what + ": change revisions");
    for (int revision = 1; revision <= head; revision++) {
      final List<Integer> upTo = new ArrayList<>();
      for (final int change : changes) {
        if (change <= revision) {
          upTo.add(change);
        }
      }
      try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
        final int[] history = RecordRevisionsLookup.revisionsFor(reader, key);
        assertEquals(upTo, history == null
            ? List.of()
            : list(history), what + ": history read at revision " + revision);
      }
    }
    final List<Integer> visited = new ArrayList<>();
    session.scanRecordHistory(key, (revision, dataRecord) -> visited.add(revision));
    final List<Integer> changesHolding = new ArrayList<>();
    for (final int change : changes) {
      if (walked[change][(int) key] != null) {
        changesHolding.add(change);
      }
    }
    assertEquals(changesHolding, visited, what + ": history scan");
    // The runs cover every revision that holds the node once, and no revision that lacks it; the
    // value is the same throughout a run.
    final boolean[] covered = new boolean[head + 1];
    session.scanValueRuns(key, (from, to, dataRecord) -> {
      for (int revision = from; revision <= to; revision++) {
        assertTrue(!covered[revision], what + ": revision " + revision + " is in two runs");
        covered[revision] = true;
        assertEquals(walked[from][(int) key], walked[revision][(int) key], what + ": run " + from + "-" + to);
      }
    });
    for (int revision = 1; revision <= head; revision++) {
      assertEquals(walked[revision][(int) key] != null, covered[revision], what + ": runs at revision " + revision);
    }
  }

  private static void assertAxes(final JsonResourceSession session, final long key, final List<Integer> holding,
      final int head, final String what) {
    final List<Integer> newestFirst = new ArrayList<>(holding);
    Collections.reverse(newestFirst);
    // Start in the oldest, the newest and a middle revision that holds the node.
    final int[] starts = {holding.get(0), holding.get(holding.size() / 2), holding.get(holding.size() - 1)};
    for (final int start : starts) {
      final String from = what + ", from revision " + start;
      final List<Integer> after = holding.subList(holding.indexOf(start) + 1, holding.size());
      final List<Integer> fromStart = holding.subList(holding.indexOf(start), holding.size());
      final List<Integer> before = newestFirst.subList(newestFirst.indexOf(start) + 1, newestFirst.size());
      final List<Integer> downFromStart = newestFirst.subList(newestFirst.indexOf(start), newestFirst.size());
      assertEquals(holding, yielded(session, start, key, at -> new AllTimeAxis<>(session, at)), from + ": all-time");
      assertEquals(holding, yielded(session, start, key, at -> new PrefetchedAllTimeAxis<>(session, at)),
          from + ": prefetched all-time");
      assertEquals(after, yielded(session, start, key, at -> new FutureAxis<>(session, at, IncludeSelf.NO)),
          from + ": future");
      assertEquals(fromStart, yielded(session, start, key, at -> new FutureAxis<>(session, at, IncludeSelf.YES)),
          from + ": future or self");
      assertEquals(after, yielded(session, start, key, at -> new PrefetchedFutureAxis<>(session, at, IncludeSelf.NO)),
          from + ": prefetched future");
      assertEquals(fromStart,
          yielded(session, start, key, at -> new PrefetchedFutureAxis<>(session, at, IncludeSelf.YES)),
          from + ": prefetched future or self");
      assertEquals(before, yielded(session, start, key, at -> new PastAxis<>(session, at, IncludeSelf.NO)),
          from + ": past");
      assertEquals(downFromStart, yielded(session, start, key, at -> new PastAxis<>(session, at, IncludeSelf.YES)),
          from + ": past or self");
      assertEquals(before, yielded(session, start, key, at -> new PrefetchedPastAxis<>(session, at, IncludeSelf.NO)),
          from + ": prefetched past");
      assertEquals(downFromStart,
          yielded(session, start, key, at -> new PrefetchedPastAxis<>(session, at, IncludeSelf.YES)),
          from + ": prefetched past or self");
      assertEquals(only(holding, start + 1), yielded(session, start, key, at -> new NextAxis<>(session, at)),
          from + ": next");
      assertEquals(only(holding, start - 1), yielded(session, start, key, at -> new PreviousAxis<>(session, at)),
          from + ": previous");
      assertEquals(only(holding, 1), yielded(session, start, key, at -> new FirstAxis<>(session, at)),
          from + ": first");
      assertEquals(only(holding, head), yielded(session, start, key, at -> new LastAxis<>(session, at)),
          from + ": last");
    }
  }

  private static List<Integer> only(final List<Integer> holding, final int revision) {
    return holding.contains(revision)
        ? List.of(revision)
        : List.of();
  }

  private static List<Integer> yielded(final JsonResourceSession session, final int start, final long key,
      final Function<JsonNodeReadOnlyTrx, AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx>> axisOf) {
    final List<Integer> revisions = new ArrayList<>();
    try (final JsonNodeReadOnlyTrx at = session.beginNodeReadOnlyTrx(start)) {
      assertTrue(at.moveTo(key));
      try (final AbstractTemporalAxis<JsonNodeReadOnlyTrx, JsonNodeTrx> axis = axisOf.apply(at)) {
        while (axis.hasNext()) {
          final JsonNodeReadOnlyTrx yielded = axis.next();
          revisions.add(yielded.getRevisionNumber());
          yielded.close();
        }
      }
    }
    return revisions;
  }

  private static void copyHistory(final JsonResourceSession source, final Path copy, final VersioningType versioning) {
    try (final Database<JsonResourceSession> database = RevertScript.createJson(copy, versioning);
        final JsonResourceSession session = database.beginResourceSession(RevertScript.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx();
        final JsonNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx(1)) {
      new JsonResourceCopy.Builder(writer, reader, InsertPosition.AS_FIRST_CHILD).copyAllRevisionsUpToMostRecent()
                                                                                 .build()
                                                                                 .call();
    }
  }

  private static List<Integer> list(final int[] revisions) {
    final List<Integer> list = new ArrayList<>(revisions.length);
    for (final int revision : revisions) {
      list.add(revision);
    }
    return list;
  }
}
