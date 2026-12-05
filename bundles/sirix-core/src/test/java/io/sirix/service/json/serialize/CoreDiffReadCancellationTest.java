package io.sirix.service.json.serialize;

import io.sirix.access.trx.node.HashType;
import io.sirix.budget.EngineWorkCounters;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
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
    final StringBuilder initial = new StringBuilder("[");
    for (int value = 0; value < WIDTH; value++) {
      initial.append(value == 0
          ? ""
          : ",").append(value);
    }
    history("wide", HashType.NONE, true, initial.append("]").toString(), writer -> {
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
}
