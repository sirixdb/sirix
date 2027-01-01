package io.sirix.access.trx.page;

import io.sirix.access.trx.page.FlushModel.State;
import io.sirix.access.trx.page.FlushTrace.Event;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The recorded executions of the flush are behaviours of its model, checked without TLC. The model
 * is here in Java; it has the number of states that TLC reports for the module.
 */
@Verifies("TXN-708")
final class FlushTraceAgainstModelTest {

  private static final Path TRACES = repository().resolve("docs/model-checking/flush/traces");

  private static Path repository() {
    Path directory = Path.of("").toAbsolutePath();
    while (!Files.isDirectory(directory.resolve("docs/model-checking"))) {
      directory = directory.getParent();
    }
    return directory;
  }

  static Stream<Path> traces() throws IOException {
    try (final Stream<Path> files = Files.list(TRACES)) {
      return files.sorted().toList().stream();
    }
  }

  @ParameterizedTest
  @MethodSource("traces")
  void theModelExplainsTheExecution(final Path trace) throws IOException {
    final List<Event> events = FlushTrace.read(trace);
    assertTrue(events.size() > 3, "a trace has events");
    assertEquals(events.size(), FlushTrace.explained(events), "events of " + trace.getFileName());
  }

  /**
   * The Java form is the module: the states generated and the distinct ones of
   * docs/model-checking/README.md.
   */
  @ParameterizedTest
  @CsvSource({"MC, 1, 0, false, 0, 1, true, false, false, 154, 116",
      "MC_repaired, 1, 1, true, 2, 1, false, true, false, 1222, 781",
      "MC_repaired_stands, 1, 1, true, 2, 1, true, true, true, 5792, 3094",
      "MC_serializer_dies_safety, 1, 0, false, 2, 1, true, false, false, 503, 390"})
  void theModelHasTheStatesThatTlcReports(final String configuration, final int coordFail, final int coordDeath,
      final boolean takeOver, final int serialDeath, final int ioFail, final boolean otherWork,
      final boolean boundedJoin, final boolean canStand, final int generated, final int distinct) {
    final FlushModel model =
        new FlushModel(3, coordFail, coordDeath, takeOver, serialDeath, ioFail, otherWork, boundedJoin, canStand);
    final AtomicInteger steps = new AtomicInteger();

    final Set<State> states = model.states(_ -> steps.incrementAndGet());

    assertEquals(distinct, states.size(), "distinct states of " + configuration);
    assertEquals(generated, steps.get(), "states generated of " + configuration);
    for (final State state : states) {
      final boolean atWork =
          !state.c().equals("idle") || state.window().equals("queued") || state.window().equals("taken");
      assertTrue(state.permit() == 0 || state.permit() == 1, "one permit: " + state);
      assertTrue(!state.freed() || !atWork, "pages are freed after the last worker: " + state);
      assertTrue(state.writeLock() || !state.running(), "the lock is given back after the last worker: " + state);
    }
  }

  /** What the code must not do is refused at the event that shows it. */
  @Test
  void changedExecutionsAreRefused() throws IOException {
    final List<Event> ordinary = FlushTrace.read(TRACES.resolve("ordinary.ndjson"));
    final Event last = ordinary.getLast();
    assertEquals("Ended", last.name());

    assertRefused(ordinary, ordinary.size() - 1, new Event("Ended", last.permit(), true, last.task()),
        "an ended writer whose worker still runs");
    assertRefused(ordinary, ordinary.size() - 1, new Event("Ended", 2, last.running(), last.task()), "a second permit");
    assertRefused(ordinary, 2, ordinary.get(1), "a flush that is claimed twice");
    assertRefused(ordinary, 1, ordinary.get(2), "a window that ends before the flush is claimed");
    assertRefused(ordinary, 3, new Event("Claim", 0, true, "running"), "a flush that nobody started");
  }

  private static void assertRefused(final List<Event> trace, final int at, final Event instead, final String what) {
    final List<Event> changed = new ArrayList<>(trace);
    changed.set(at, instead);
    assertEquals(at, FlushTrace.explained(changed), what);
  }
}
