package io.sirix.access.trx.page;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.trx.page.FlushModel.Action;
import io.sirix.access.trx.page.FlushModel.State;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

/**
 * Whether an execution of the real code is a behaviour of {@link FlushModel}:
 * {@code docs/model-checking/flush/FlushTrace.tla} in Java.
 */
final class FlushTrace {

  /** The constants of {@code FlushTrace.cfg}. */
  static final FlushModel MODEL = new FlushModel(3, 1, 1, true, 1, 1, true, true, true);

  /** Steps that no event reports. */
  private static final Set<Action> SILENT = EnumSet.of(Action.FINISH, Action.SUBMIT_WINDOW, Action.TAKE_WINDOW,
      Action.DO_WINDOW, Action.FINISH_TASK, Action.TIME_OUT, Action.GIVE_UP, Action.COORDINATOR_REPLACED);

  /** One line of a trace: what happened, and the state of the storage writer right after it. */
  record Event(String name, int permit, boolean running, String task) {

    /** The next flush resets the state of the task before it is submitted. */
    private boolean shows(final State s) {
      return s.permit() == permit && s.running() == running && (s.task().equals(task)
          || task.equals("idle") && (s.task().equals("completed") || s.task().equals("cancelled")));
    }
  }

  private FlushTrace() {
    throw new AssertionError("static utility");
  }

  static List<Event> read(final Path file) throws IOException {
    final List<Event> events = new ArrayList<>();
    for (final String line : Files.readAllLines(file)) {
      final JsonObject event = JsonParser.parseString(line).getAsJsonObject().getAsJsonObject("event");
      final JsonObject state = event.getAsJsonObject("state");
      events.add(new Event(event.get("name").getAsString(), state.get("permit").getAsInt(),
          state.get("running").getAsBoolean(), state.get("task").getAsString()));
    }
    return events;
  }

  /**
   * The number of events from the start that a behaviour of the model takes with the same states.
   *
   * @param events the trace
   * @return the number, which is the length of the trace if the model explains all of it
   */
  static int explained(final List<Event> events) {
    Set<State> reached = Set.of(FlushModel.initial());
    for (int at = 0; at < events.size(); at++) {
      final Event event = events.get(at);
      final Set<State> after = new HashSet<>();
      for (final State state : withSilentSteps(reached)) {
        observed(event.name(), state, after);
      }
      after.removeIf(state -> !event.shows(state));
      if (after.isEmpty()) {
        return at;
      }
      reached = after;
    }
    return events.size();
  }

  private static Set<State> withSilentSteps(final Set<State> from) {
    final Set<State> found = new HashSet<>(from);
    final List<State> open = new ArrayList<>(from);
    while (!open.isEmpty()) {
      final State state = open.removeLast();
      MODEL.next(state).forEach((action, successors) -> {
        for (final State successor : successors) {
          final boolean silent = SILENT.contains(action) || action == Action.SUBMIT && successor.f().equals("insert")
              || action == Action.ACQUIRE_START && state.failed();
          if (silent && found.add(successor)) {
            open.add(successor);
          }
        }
      });
    }
    return found;
  }

  private static void observed(final String name, final State state, final Set<State> after) {
    final Map<Action, List<State>> next = MODEL.next(state);
    final BiConsumer<Action, Predicate<State>> take = (action, condition) -> {
      for (final State successor : next.getOrDefault(action, List.of())) {
        if (condition.test(successor)) {
          after.add(successor);
        }
      }
    };
    switch (name) {
      case "AcquireStart" -> take.accept(Action.ACQUIRE_START, _ -> true);
      case "CoordinatorFails" -> take.accept(Action.SUBMIT, successor -> successor.f().equals("cancel"));
      case "CoordinatorDies" -> take.accept(Action.COORDINATOR_DIES, _ -> true);
      case "Claim" -> take.accept(Action.CLAIM, _ -> true);
      case "Join" -> take.accept(Action.JOIN, successor -> !successor.failed());
      case "JoinFails" -> take.accept(Action.JOIN, State::failed);
      case "SerializerDies" -> take.accept(Action.SERIALIZER_DIES, _ -> true);
      case "OtherStarts" -> take.accept(Action.OTHER_STARTS, _ -> true);
      case "Reported" -> {
        take.accept(Action.TIME_OUT, _ -> true);
        take.accept(Action.CANCEL, _ -> true);
        take.accept(Action.GIVE_PERMIT_BACK, _ -> true);
        if (state.f().equals("end")) {
          after.add(state);
        }
      }
      case "Stands" -> take.accept(Action.STAND, _ -> true);
      case "GoesOn" -> take.accept(Action.GO_ON, _ -> true);
      case "Ended" -> take.accept(Action.END, _ -> true);
      case "EndRefused" -> {
        if (state.f().equals("end") && (state.running() || state.window().equals("taken"))) {
          after.add(state);
        }
      }
      default -> throw new IllegalArgumentException(name);
    }
  }
}
