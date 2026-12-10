package io.sirix.service.json.serialize;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.budget.EngineWorkCounters;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-310 at the core boundary: once the cancellation flag reports the client gone, the call
 * performs at most 4,096 further record reads, writes no file, and leaves no state that changes the
 * next response. No assertion here measures time.
 */
@Isolated
final class CoreDiffReadCancellationTest extends CoreDiffReadFixture {
  /** REST-310's bound for noticing that the connection closed. */
  private static final long INTERVAL = 4096;
  private static final int WIDTH = 20_000;

  /**
   * An unhashed resource of {@code WIDTH} primitives with one inserted at the front: no stored
   * evidence lets a computed comparison prune, so the full call reads far past the interval.
   */
  private void wideFixture() {
    history("wide", HashType.NONE, true, numbers(), writer -> {
      at(writer);
      writer.insertNumberValueAsFirstChild(-1);
      writer.commit();
    });
  }

  @PlannedCoreDiffRead({"REST-310"})
  @Test
  void aCancelledCallStopsWithinTheIntervalAndChangesNothing() throws Exception {
    wideFixture();
    final var full = read("wide", 1, 2, new CoreDiffRead.Request().maxLevel(1));
    final long reads = full.work().of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS);
    // Control: without the flag this comparison reads many times the interval, so a bounded
    // cancelled run is evidence of stopping rather than of a cheap request.
    assertTrue(reads > 2 * INTERVAL, "engine document positionings must outgrow the interval: " + reads);
    final Set<String> names = fileNames();
    final Map<String, String> operations = recorded("wide");

    final long flip = 64;
    final var captured = attempt("wide", 1, 2, new CoreDiffRead.Request().maxLevel(1).cancelAfter(flip));
    final CoreDiffRead.Attempt attempt = captured.result();
    assertNotNull(attempt.thrown(), "a cancelled call must report it");
    assertTrue(CoreDiffRead.isCancellation(attempt.thrown()), "cancellation is reported as such: " + attempt.thrown());
    final long cancelled = captured.work().of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS);
    assertTrue(cancelled >= flip, "the cancellation flag must have turned true");
    final long afterClose = cancelled - flip;
    assertTrue(afterClose <= INTERVAL,
        "at most " + INTERVAL + " further engine document positionings after the close: " + afterClose);
    assertTrue(cancelled < reads, "the call stopped before the end in engine document positionings");
    assertEquals(names, fileNames(), "a cancelled call creates no file");
    assertEquals(operations, recorded("wide"), "and reads no update-operations file it could rewrite");

    // A following call of the same pair answers in full, as if nothing had been cancelled.
    final var again = read("wide", 1, 2, new CoreDiffRead.Request().maxLevel(1));
    assertEquals(full.result().body(), again.result().body());
    assertEquals(names, fileNames(), "and the next call creates none either");
  }

  /**
   * REST-310 for the flat {@code /diff}: a close during the comparison stops it within the interval,
   * releases both comparison readers and leaves the next call's answer unchanged.
   */
  @Test
  void aFlatDiffCancelledDuringItsComparisonStopsWithinTheIntervalAndReleasesItsReaders() {
    wideFixture();
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession("wide")) {
      final int idle = session.activeTrxCount();
      final long start = EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS.read();
      final String full = flat(session, () -> false, new Readers(), false);
      final long reads = EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS.read() - start;
      assertTrue(reads > 2 * INTERVAL, "the flat comparison must outgrow the interval: " + reads);

      final long flip = 64;
      final long origin = EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS.read();
      final Readers readers = new Readers();
      assertThrows(DiffReadCancelledException.class, () -> flat(session,
          () -> EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS.read() - origin >= flip, readers, false));
      final long afterClose = EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS.read() - origin - flip;
      assertTrue(afterClose <= INTERVAL,
          "at most " + INTERVAL + " further engine document positionings after the close: " + afterClose);
      assertEquals(idle, session.activeTrxCount(), "every comparison reader is released");
      assertEquals(readers.opened, readers.closed);
      assertEquals(full, flat(session, () -> false, new Readers(), false));
    }
  }

  /**
   * REST-310's test seam for the flat {@code /diff}: a close observed when the comparison starts
   * stops the call, and the readers it opened are released.
   */
  @Test
  void aFlatDiffClosedAsItsComparisonStartsReleasesBothReaders() {
    wideFixture();
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession("wide")) {
      final int idle = session.activeTrxCount();
      final Readers readers = new Readers();
      assertThrows(DiffReadCancelledException.class,
          () -> flat(session, () -> readers.comparisons > 0, readers, false));
      assertEquals(1, readers.comparisons, "the comparison started");
      assertEquals(2, readers.opened, "both comparison readers were open");
      assertEquals(idle, session.activeTrxCount(), "and both are released");
      assertEquals(readers.opened, readers.closed);
    }
  }

  /**
   * REST-310 while the flat {@code /diff} serializes an inserted subtree with its data: the
   * fragment's own reads count toward the interval too.
   */
  @Test
  void aFlatDiffCancelledInsideAnInsertedFragmentStopsWithinTheInterval() {
    history("fragment", HashType.NONE, true, "[]", writer -> {
      at(writer);
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(numbers()), JsonNodeTrx.Commit.NO);
      writer.commit();
    });
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession("fragment")) {
      final int idle = session.activeTrxCount();
      final String full = flat(session, () -> false, new Readers(), true);
      assertTrue(full.contains(",19999]"), "control: the inserted fragment is serialized with its data");

      final long flip = 64;
      // The comparison opens two readers and the serializer two more; flip once the serializer runs.
      final Readers readers = new Readers();
      final long[] origin = {-1};
      readers.onOpen = () -> {
        if (readers.opened == 3) {
          origin[0] = EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS.read();
        }
      };
      assertThrows(DiffReadCancelledException.class,
          () -> flat(session,
              () -> origin[0] >= 0 && EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS.read() - origin[0] >= flip, readers,
              true));
      assertTrue(origin[0] >= 0, "the serializer started");
      final long afterClose = EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS.read() - origin[0] - flip;
      assertTrue(afterClose <= INTERVAL,
          "at most " + INTERVAL + " further engine document positionings after the close: " + afterClose);
      assertEquals(idle, session.activeTrxCount(), "every reader is released");
      assertEquals(readers.opened, readers.closed);
      assertEquals(full, flat(session, () -> false, new Readers(), true));
    }
  }

  /**
   * REST-310 releases a request's read-only transactions. When releasing the first comparison reader
   * fails after it let go of its revision, the flat {@code /diff} still releases the other one, both
   * after a completed comparison and after a cancelled one.
   */
  @Test
  void aFailingReaderReleaseStillReleasesTheOtherReader() {
    wideFixture();
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession("wide")) {
      final int idle = session.activeTrxCount();
      for (final boolean cancel : new boolean[] {false, true}) {
        final Readers readers = new Readers();
        final boolean[] failed = {false};
        final JsonResourceSession failing = failingFirstRelease(session, failed);
        assertThrows(RuntimeException.class,
            () -> flat(failing, () -> cancel && readers.comparisons > 0, readers, false));
        assertTrue(failed[0], "control: releasing the first reader failed, cancel=" + cancel);
        assertEquals(2, readers.opened, "both comparison readers were open, cancel=" + cancel);
        assertEquals(idle, session.activeTrxCount(), "and both are released, cancel=" + cancel);
        assertEquals(readers.opened, readers.closed);
      }
    }
  }

  @PlannedCoreDiffRead({"REST-310"})
  @Test
  void aCallCancelledAtOnceReadsAtMostTheInterval() throws Exception {
    wideFixture();
    final var captured = attempt("wide", 1, 2, new CoreDiffRead.Request().cancelAfter(0));
    final CoreDiffRead.Attempt attempt = captured.result();
    assertNotNull(attempt.thrown());
    assertTrue(CoreDiffRead.isCancellation(attempt.thrown()), String.valueOf(attempt.thrown()));
    captured.work()
            .assertBetween(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS, 0, INTERVAL,
                "a connection already gone stops the call inside the engine positioning interval");
  }

  /** {@code WIDTH} consecutive numbers as one JSON array. */
  private static String numbers() {
    final StringBuilder json = new StringBuilder("[");
    for (int value = 0; value < WIDTH; value++) {
      json.append(value == 0
          ? ""
          : ",").append(value);
    }
    return json.append(']').toString();
  }

  private static String flat(final JsonResourceSession session, final BooleanSupplier cancelled, final Readers readers,
      final boolean includeData) {
    EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS.requireLive();
    return new BasicJsonDiff("db", new DiffReadWork(cancelled, readers)).generateDiff(session, 1, 2, 0, Long.MAX_VALUE,
        includeData);
  }

  /**
   * The first reader this session opens releases its revision when closed and then reports a failure,
   * as a reader does when a cleanup step fails after the release.
   */
  private static JsonResourceSession failingFirstRelease(final JsonResourceSession delegate, final boolean[] failed) {
    final boolean[] first = {true};
    return (JsonResourceSession) Proxy.newProxyInstance(JsonResourceSession.class.getClassLoader(),
        new Class<?>[] {JsonResourceSession.class}, (proxy, method, arguments) -> {
          final Object result = invoke(delegate, method, arguments);
          if (!(result instanceof JsonNodeReadOnlyTrx reader) || !first[0]) {
            return result;
          }
          first[0] = false;
          return Proxy.newProxyInstance(JsonNodeReadOnlyTrx.class.getClassLoader(),
              new Class<?>[] {JsonNodeReadOnlyTrx.class}, (cursor, cursorMethod, cursorArguments) -> {
                final Object value = invoke(reader, cursorMethod, cursorArguments);
                if ("close".equals(cursorMethod.getName()) && !failed[0]) {
                  failed[0] = true;
                  throw new IllegalStateException("releasing the reader failed after it let go of its revision");
                }
                return value;
              });
        });
  }

  private static Object invoke(final Object delegate, final Method method, final Object[] arguments) throws Throwable {
    try {
      return method.invoke(delegate, arguments);
    } catch (final InvocationTargetException exception) {
      throw exception.getCause();
    }
  }

  /** Counts the reader lifecycle and comparison events the flat diff reports. */
  private static final class Readers implements DiffReadWork.Observer {
    private int opened;
    private int closed;
    private int comparisons;
    private Runnable onOpen = () -> {
    };

    @Override
    public void readerOpened() {
      opened++;
      onOpen.run();
    }

    @Override
    public void readerClosed() {
      closed++;
    }

    @Override
    public void comparisonStarted() {
      comparisons++;
    }
  }
}
