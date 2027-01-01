package io.sirix.access.trx.page;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.trx.page.FlushModel.Constants;
import io.sirix.access.trx.page.FlushModel.Size;
import io.sirix.access.trx.page.FlushModel.State;
import io.sirix.access.trx.page.FlushModel.Step;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Whether the recorded executions of the background flush are behaviours of its model: what
 * {@code docs/model-checking/flush/FlushTrace.tla} asks of TLC, without TLC. With
 * {@code SIRIX_MODEL_TRACES} the executions that {@link FlushModelTraceTest} wrote there are
 * checked instead of the stored ones.
 */
final class FlushTraceTest {

  private static final Path STORED = Path.of("..", "..", "docs", "model-checking", "flush", "traces");

  /** The constants of FlushTrace.cfg. */
  private static final Constants TRACED = new Constants(3, 1, 1, true, 1, 1, true, true, true);

  private static final Set<String> SILENT = Set.of("Finish", "SubmitWindow", "TakeWindow", "DoWindow", "FinishTask",
      "TimeOut", "GiveUp", "CoordinatorReplaced");

  /** A state of the model after the first events of a trace, and the steps that led there. */
  private record Reached(State state, Reached before, String action) {
  }

  /** The numbers that TLC gave for the configurations, from docs/model-checking/README.md. */
  @ParameterizedTest
  @CsvSource({"MC,3,1,0,false,0,1,true,false,false,154,116", "MC_repaired,3,1,1,true,2,1,false,true,false,1222,781",
      "MC_repaired_stands,3,1,1,true,2,1,true,true,true,5792,3094",
      "MC_serializer_dies_safety,3,1,0,false,2,1,true,false,false,503,390"})
  @Verifies("TXN-708")
  void theModelHasTheStatesThatTlcFound(final String configuration, final int maxEpochs, final int maxCoordFail,
      final int maxCoordDeath, final boolean takeOver, final int maxSerialDeath, final int maxIoFail,
      final boolean otherWork, final boolean boundedJoin, final boolean canStand, final int generated,
      final int distinct) {
    final Constants constants = new Constants(maxEpochs, maxCoordFail, maxCoordDeath, takeOver, maxSerialDeath,
        maxIoFail, otherWork, boundedJoin, canStand);
    assertEquals(new Size(generated, distinct), new FlushModel(constants).explore(), configuration);
  }

  static Stream<Path> traces() throws IOException {
    final String recorded = System.getenv("SIRIX_MODEL_TRACES");
    final Path directory = recorded == null
        ? STORED
        : Path.of(recorded, "flush", "traces");
    try (final Stream<Path> files = Files.list(directory)) {
      return files.filter(file -> file.toString().endsWith(".ndjson")).sorted().toList().stream();
    }
  }

  @ParameterizedTest
  @MethodSource("traces")
  @Verifies("TXN-708")
  void aRecordedExecutionIsABehaviourOfTheModel(final Path trace) throws IOException {
    final List<JsonObject> events = read(trace);
    assertFalse(events.isEmpty());
    assertEquals(events.size(), explained(events, new TreeSet<>()), "events explained of " + trace);
  }

  /**
   * Of the two that are missing, {@code GivePermitBack} was not recorded, and nothing reports that a
   * lost thread was replaced, so an execution is explained without it.
   */
  @Test
  void theExecutionsTakeEveryActionButTwo() throws IOException {
    final Set<String> taken = new TreeSet<>();
    for (final Path trace : traces().toList()) {
      explained(read(trace), taken);
    }
    assertEquals(new TreeSet<>(Set.of("AcquireStart", "Submit", "Cancel", "TimeOut", "Finish", "End", "Claim",
        "SubmitWindow", "Join", "GiveUp", "FinishTask", "TakeWindow", "DoWindow", "SerializerDies", "OtherStarts",
        "Stand", "GoOn", "CoordinatorDies")), taken);
  }

  /** The check refuses what the code must not do. */
  @Test
  void aChangedExecutionIsRefused() throws IOException {
    final List<JsonObject> ordinary = read(STORED.resolve("ordinary.ndjson"));
    final List<JsonObject> withoutClaim = new ArrayList<>(ordinary);
    withoutClaim.remove(1);
    assertRefusedAt(1, withoutClaim);
    final List<JsonObject> claimedTwice = new ArrayList<>(ordinary);
    claimedTwice.add(2, ordinary.get(1));
    assertRefusedAt(2, claimedTwice);
    final List<JsonObject> endsWhileTheWorkerRuns = new ArrayList<>(ordinary.subList(0, 2));
    final JsonObject ended = ordinary.get(1).deepCopy();
    ended.addProperty("name", "Ended");
    endsWhileTheWorkerRuns.add(ended);
    assertRefusedAt(2, endsWhileTheWorkerRuns);
    final List<JsonObject> twoPermits = new ArrayList<>(ordinary);
    final JsonObject last = ordinary.getLast().deepCopy();
    last.getAsJsonObject("state").addProperty("permit", 2);
    twoPermits.set(twoPermits.size() - 1, last);
    assertRefusedAt(ordinary.size() - 1, twoPermits);
  }

  private static void assertRefusedAt(final int event, final List<JsonObject> events) {
    assertEquals(event, explained(events, new TreeSet<>()));
  }

  private static List<JsonObject> read(final Path trace) throws IOException {
    return Files.readAllLines(trace)
                .stream()
                .map(line -> JsonParser.parseString(line).getAsJsonObject().getAsJsonObject("event"))
                .toList();
  }

  /**
   * Looks for a behaviour of the model with the events in their order.
   *
   * @param taken gets the actions of the behaviour that explains the whole trace
   * @return how many events are explained
   */
  private static int explained(final List<JsonObject> events, final Set<String> taken) {
    final FlushModel model = new FlushModel(TRACED);
    List<Reached> states = withSilentSteps(model, List.of(new Reached(State.INITIAL, null, "")));
    for (int event = 0; event < events.size(); event++) {
      final List<Reached> after = new ArrayList<>();
      for (final Reached reached : states) {
        observe(model, reached, events.get(event), after);
      }
      if (after.isEmpty()) {
        return event;
      }
      states = event + 1 < events.size()
          ? withSilentSteps(model, after)
          : after;
    }
    for (Reached reached = states.getFirst(); reached.before() != null; reached = reached.before()) {
      if (!reached.action().isEmpty()) {
        taken.add(reached.action());
      }
    }
    return events.size();
  }

  /** The states that are reached without an event, those given included. */
  private static List<Reached> withSilentSteps(final FlushModel model, final List<Reached> from) {
    final List<Reached> all = new ArrayList<>();
    final Set<State> seen = new HashSet<>();
    for (final Reached reached : from) {
      if (seen.add(reached.state())) {
        all.add(reached);
      }
    }
    for (int i = 0; i < all.size(); i++) {
      final Reached reached = all.get(i);
      for (final Step step : model.steps(reached.state())) {
        final boolean silent =
            SILENT.contains(step.action()) || step.action().equals("Submit") && step.next().f().equals("insert")
                || step.action().equals("AcquireStart") && reached.state().failed();
        if (silent && seen.add(step.next())) {
          all.add(new Reached(step.next(), reached, step.action()));
        }
      }
    }
    return all;
  }

  private static void observe(final FlushModel model, final Reached reached, final JsonObject event,
      final List<Reached> after) {
    final String name = event.get("name").getAsString();
    final JsonObject seen = event.getAsJsonObject("state");
    final State state = reached.state();
    final boolean unchanged = switch (name) {
      case "Reported" -> state.f().equals("end");
      case "EndRefused" -> state.f().equals("end") && (state.running() || state.window().equals("taken"));
      default -> false;
    };
    if (unchanged && matches(state, seen)) {
      after.add(new Reached(state, reached, ""));
    }
    for (final Step step : model.steps(state)) {
      if (isReportedAs(name, step) && matches(step.next(), seen)) {
        after.add(new Reached(step.next(), reached, step.action()));
      }
    }
  }

  private static boolean isReportedAs(final String event, final Step step) {
    final State next = step.next();
    return switch (event) {
      case "AcquireStart", "Claim", "SerializerDies", "OtherStarts", "CoordinatorDies" -> step.action().equals(event);
      case "CoordinatorFails" -> step.action().equals("Submit") && next.f().equals("cancel");
      case "Join" -> step.action().equals("Join") && !next.failed();
      case "JoinFails" -> step.action().equals("Join") && next.failed();
      case "Reported" -> Set.of("TimeOut", "Cancel", "GivePermitBack").contains(step.action());
      case "Stands" -> step.action().equals("Stand");
      case "GoesOn" -> step.action().equals("GoOn");
      case "Ended" -> step.action().equals("End");
      case "EndRefused" -> false;
      default -> throw new IllegalArgumentException("no step of the model is called " + event);
    };
  }

  /** The next flush resets the state of the task before it is submitted. */
  private static boolean matches(final State state, final JsonObject seen) {
    final String task = seen.get("task").getAsString();
    final boolean sameTask = state.task().equals(task)
        || task.equals("idle") && (state.task().equals("completed") || state.task().equals("cancelled"));
    return sameTask && state.permit() == seen.get("permit").getAsInt()
        && state.running() == seen.get("running").getAsBoolean();
  }
}
