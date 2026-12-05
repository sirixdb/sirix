package io.sirix.service.json.serialize;

import io.sirix.access.trx.node.HashType;
import org.junit.jupiter.api.Test;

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
  void aCancelledCallStopsWithinTheIntervalAndChangesNothing() {
    wideFixture();
    final CoreDiffRead.Response full = read("wide", 1, 2, new CoreDiffRead.Request().maxLevel(1));
    final long reads = full.work().reads();
    final long calls = full.work().successfulCalls();
    // Control: without the flag this comparison reads many times the interval, so a bounded
    // cancelled run is evidence of stopping rather than of a cheap request.
    assertTrue(reads > 2 * INTERVAL, "observed reads must outgrow the interval: " + reads);
    assertTrue(calls > 2 * INTERVAL, "successful cursor moves must outgrow the interval: " + calls);
    final Set<String> names = fileNames();
    final Map<String, String> operations = recorded("wide");

    final long flip = 64;
    final CoreDiffRead.Attempt attempt =
        attempt("wide", 1, 2, new CoreDiffRead.Request().maxLevel(1).cancelAfter(flip));
    assertNotNull(attempt.thrown(), "a cancelled call must report it");
    assertTrue(CoreDiffRead.isCancellation(attempt.thrown()), "cancellation is reported as such: " + attempt.thrown());
    final long cancelled = attempt.response().work().reads();
    assertTrue(cancelled >= flip, "the cancellation flag must have turned true");
    // This bound rests on the observed-read contract; the successful-call floor guards gross
    // under-reporting.
    assertTrue(cancelled <= flip + INTERVAL, "at most " + INTERVAL + " further reads after the close: " + cancelled);
    assertTrue(cancelled < reads, "the call stopped before the end in observed reads");
    assertTrue(attempt.response().work().successfulCalls() < calls,
        "the call stopped before the end in successful cursor moves");
    assertEquals(names, fileNames(), "a cancelled call creates no file");
    assertEquals(operations, recorded("wide"), "and reads no update-operations file it could rewrite");

    // A following call of the same pair answers in full, as if nothing had been cancelled.
    final CoreDiffRead.Response again = read("wide", 1, 2, new CoreDiffRead.Request().maxLevel(1));
    assertEquals(full.body(), again.body());
    assertEquals(names, fileNames(), "and the next call creates none either");
  }

  @PlannedCoreDiffRead({"REST-310"})
  @Test
  void aCallCancelledAtOnceReadsAtMostTheInterval() {
    wideFixture();
    final CoreDiffRead.Attempt attempt = attempt("wide", 1, 2, new CoreDiffRead.Request().cancelAfter(0));
    assertNotNull(attempt.thrown());
    assertTrue(CoreDiffRead.isCancellation(attempt.thrown()), String.valueOf(attempt.thrown()));
    // This bound rests on the observed-read contract; the successful-call floor guards gross
    // under-reporting.
    final long reads = attempt.response().work().reads();
    assertTrue(reads <= INTERVAL, "a connection already gone stops the call inside the interval: " + reads);
  }
}
