package io.sirix.axis.temporal;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.IncludeSelf;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.BiFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-814: a walk through the history asks for the older revisions it reaches. The newest one is
 * where every walk ends, so it was not asked for, and the revision a walk starts from keeps its own
 * origin.
 */
@Verifies("QRY-814")
final class HistoryWalkOriginTest {

  private static final String OLDER = "asked for";
  private static final String START = "as its source";
  private static final String NEWEST = "not asked for";

  @TempDir
  Path directory;

  private enum Walk {
    ALL(AllTimeAxis::new, Map.of(1, OLDER, 2, START, 3, OLDER, 4, NEWEST)), PREFETCHED_ALL(PrefetchedAllTimeAxis::new,
        Map.of(1, OLDER, 2, START, 3, OLDER, 4, NEWEST)), FIRST(FirstAxis::new, Map.of(1, OLDER)), LAST(LastAxis::new,
            Map.of(4, NEWEST)), NEXT(NextAxis::new, Map.of(3, OLDER)), PREVIOUS(PreviousAxis::new,
                Map.of(1, OLDER)), PAST((session, reader) -> new PastAxis<>(session, reader, IncludeSelf.YES),
                    Map.of(1, OLDER, 2, START)), PREFETCHED_PAST(
                        (session, reader) -> new PrefetchedPastAxis<>(session, reader, IncludeSelf.YES),
                        Map.of(1, OLDER, 2, START)), FUTURE(
                            (session, reader) -> new FutureAxis<>(session, reader, IncludeSelf.YES),
                            Map.of(2, START, 3, OLDER, 4, NEWEST)), PREFETCHED_FUTURE(
                                (session, reader) -> new PrefetchedFutureAxis<>(session, reader, IncludeSelf.YES),
                                Map.of(2, START, 3, OLDER, 4, NEWEST));

    private final BiFunction<JsonResourceSession, JsonNodeReadOnlyTrx, Iterator<JsonNodeReadOnlyTrx>> axis;
    private final Map<Integer, String> expected;

    Walk(final BiFunction<JsonResourceSession, JsonNodeReadOnlyTrx, Iterator<JsonNodeReadOnlyTrx>> axis,
        final Map<Integer, String> expected) {
      this.axis = axis;
      this.expected = expected;
    }
  }

  @ParameterizedTest
  @EnumSource
  void aWalkFromTheSecondOfFourRevisions(final Walk walk) {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder("r").build()));
      try (final JsonResourceSession session = database.beginResourceSession("r")) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"));
          for (int revision = 2; revision <= 4; revision++) {
            writer.moveToDocumentRoot();
            writer.moveToFirstChild();
            writer.insertNumberValueAsLastChild(revision);
            writer.commit();
          }
        }
        for (final boolean requested : new boolean[] {false, true}) {
          final Map<Integer, Boolean> expected = new TreeMap<>();
          walk.expected.forEach((revision, origin) -> expected.put(revision, origin.equals(START)
              ? requested
              : origin.equals(OLDER)));
          assertEquals(expected, walk(session, walk, requested), "source requested=" + requested);
        }
      }
    }
  }

  private static Map<Integer, Boolean> walk(final JsonResourceSession session, final Walk walk,
      final boolean requested) {
    final Map<Integer, Boolean> reached = new TreeMap<>();
    try (final JsonNodeReadOnlyTrx source = session.beginNodeReadOnlyTrx(2)) {
      if (requested) {
        source.markRevisionRequested();
      }
      assertEquals(requested, source.isRevisionRequested());
      source.moveToDocumentRoot();
      source.moveToFirstChild();
      final Iterator<JsonNodeReadOnlyTrx> axis = walk.axis.apply(session, source);
      while (axis.hasNext()) {
        final JsonNodeReadOnlyTrx reader = axis.next();
        reached.put(reader.getRevisionNumber(), reader.isRevisionRequested());
        if (reader != source) {
          reader.close();
        }
      }
    }
    return reached;
  }
}
