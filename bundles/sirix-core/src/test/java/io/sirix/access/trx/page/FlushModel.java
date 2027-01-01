package io.sirix.access.trx.page;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

/**
 * {@code docs/model-checking/flush/Flush.tla} in Java, action by action and with its names, for
 * machines that do not have TLC. {@link FlushTraceTest} holds it to the numbers of states that TLC
 * found for each configuration.
 */
final class FlushModel {

  /** The constants of the model in the order in which it declares them. */
  record Constants(int maxEpochs, int maxCoordFail, int maxCoordDeath, boolean takeOver, int maxSerialDeath,
      int maxIoFail, boolean otherWork, boolean boundedJoin, boolean canStand) {
  }

  /** The variables of the model. */
  record State(String f, int epoch, int permit, String task, String c, String window, boolean serial, boolean running,
      boolean timedOut, boolean failed, boolean freed, boolean writeLock, String stands, boolean lost, int nCoord,
      int nDeath, int nIo, int nLost) {

    static final State INITIAL = new State("insert", 0, 1, "idle", "idle", "none", false, false, false, false, false,
        true, "no", false, 0, 0, 0, 0);

    State with(final Consumer<Draft> change) {
      final Draft draft = new Draft(this);
      change.accept(draft);
      return draft.state();
    }

    /** OnePermit, FreedAfterWorkers and LockAfterWorkers. */
    boolean isSafe() {
      return (permit == 0 || permit == 1)
          && (!freed || c.equals("idle") && !window.equals("queued") && !window.equals("taken"))
          && (writeLock || !running);
    }
  }

  /** A step that a state allows. */
  record Step(String action, State next) {
  }

  /** How many states a search took, counted as TLC does. */
  record Size(int generated, int distinct) {
  }

  /** The next state while it is put together. */
  static final class Draft {
    private String f;
    private int epoch;
    private int permit;
    private String task;
    private String c;
    private String window;
    private boolean serial;
    private boolean running;
    private boolean timedOut;
    private boolean failed;
    private boolean freed;
    private boolean writeLock;
    private String stands;
    private boolean lost;
    private int nCoord;
    private int nDeath;
    private int nIo;
    private int nLost;

    private Draft(final State from) {
      f = from.f;
      epoch = from.epoch;
      permit = from.permit;
      task = from.task;
      c = from.c;
      window = from.window;
      serial = from.serial;
      running = from.running;
      timedOut = from.timedOut;
      failed = from.failed;
      freed = from.freed;
      writeLock = from.writeLock;
      stands = from.stands;
      lost = from.lost;
      nCoord = from.nCoord;
      nDeath = from.nDeath;
      nIo = from.nIo;
      nLost = from.nLost;
    }

    private State state() {
      return new State(f, epoch, permit, task, c, window, serial, running, timedOut, failed, freed, writeLock, stands,
          lost, nCoord, nDeath, nIo, nLost);
    }
  }

  private final Constants constants;

  FlushModel(final Constants constants) {
    this.constants = constants;
  }

  /**
   * Every step that {@code Next} allows from a state. One that it allows for two reasons comes twice,
   * as TLC counts it.
   */
  List<Step> steps(final State s) {
    final List<Step> steps = new ArrayList<>();
    foreground(s, steps);
    coordinator(s, steps);
    serializer(s, steps);
    faults(s, steps);
    return steps;
  }

  /** Visits every reachable state. */
  Size explore() {
    final Set<State> seen = new HashSet<>(Set.of(State.INITIAL));
    final Deque<State> open = new ArrayDeque<>(seen);
    int generated = 1;
    while (!open.isEmpty()) {
      final State state = open.remove();
      if (!state.isSafe()) {
        throw new AssertionError("an invariant does not hold in " + state);
      }
      for (final Step step : steps(state)) {
        generated++;
        if (seen.add(step.next())) {
          open.add(step.next());
        }
      }
    }
    return new Size(generated, seen.size());
  }

  private void foreground(final State s, final List<Step> steps) {
    final boolean inserts = s.f.equals("insert");
    if (inserts && s.epoch < constants.maxEpochs && s.permit == 1) {
      add(steps, "AcquireStart", s, d -> {
        d.permit = 0;
        d.f = s.failed
            ? "end-permit"
            : "submit";
      });
    }
    if (s.f.equals("end-permit")) {
      add(steps, "GivePermitBack", s, d -> {
        d.permit = 1;
        d.f = "end";
      });
    }
    if (s.f.equals("submit")) {
      final State submitted = s.with(d -> {
        d.epoch++;
        d.task = "enqueued";
        d.running = true;
      });
      add(steps, "Submit", submitted, d -> d.f = "insert");
      if (s.nCoord < constants.maxCoordFail) {
        add(steps, "Submit", submitted, d -> {
          d.nCoord++;
          d.f = "cancel";
        });
      }
    }
    if (s.f.equals("cancel")) {
      add(steps, "Cancel", s, d -> {
        d.failed = true;
        d.f = "end";
        if (s.task.equals("enqueued")) {
          d.task = "cancelled";
          d.running = false;
          d.permit = 1;
        }
      });
    }
    if (inserts && s.permit == 0 && isStuck(s)) {
      add(steps, "TimeOut", s, d -> {
        d.timedOut = true;
        d.failed = true;
        d.f = "end";
      });
    }
    if (inserts && s.failed) {
      add(steps, "Finish", s, d -> d.f = "end");
    }
    if (inserts && s.epoch == constants.maxEpochs && s.permit == 1) {
      add(steps, "Finish", s, d -> d.f = "end");
    }
    if (s.f.equals("end") && !s.running && !(constants.boundedJoin && s.window.equals("taken"))) {
      add(steps, "End", s, d -> {
        d.freed = true;
        d.writeLock = false;
        d.f = "ended";
      });
    }
  }

  private boolean isStuck(final State s) {
    return s.c.equals("join") && (s.window.equals("queued") && !s.serial && !constants.boundedJoin
        || s.window.equals("taken") && s.stands.equals("yes"));
  }

  private void coordinator(final State s, final List<Step> steps) {
    final boolean waits = s.permit == 0 && (s.f.equals("insert") || s.f.equals("end"));
    final boolean unclaimed = s.c.equals("idle") && s.task.equals("enqueued");
    final Consumer<Draft> claim = d -> {
      d.task = "running";
      d.c = s.timedOut
          ? "finish"
          : "window";
    };
    if (unclaimed && !s.lost) {
      add(steps, "Claim", s, claim);
    }
    if (unclaimed && constants.takeOver && waits) {
      add(steps, "Claim", s, claim);
    }
    if (s.c.equals("window")) {
      add(steps, "SubmitWindow", s, d -> {
        d.window = "queued";
        d.serial = true;
        d.c = "join";
      });
    }
    if (s.c.equals("join") && (s.window.equals("done") || constants.boundedJoin && s.window.equals("queued"))) {
      final State joined = s.with(d -> {
        d.window = "none";
        d.c = "finish";
      });
      add(steps, "Join", joined, _ -> {
      });
      if (s.nIo < constants.maxIoFail) {
        add(steps, "Join", joined, d -> {
          d.nIo++;
          d.failed = true;
        });
      }
    }
    if (constants.boundedJoin && s.c.equals("join") && s.window.equals("taken") && s.stands.equals("yes")) {
      add(steps, "GiveUp", s, d -> {
        d.failed = true;
        d.c = "finish";
      });
    }
    if (s.c.equals("finish")) {
      add(steps, "FinishTask", s, d -> {
        d.task = "completed";
        d.running = false;
        d.permit++;
        d.c = "idle";
      });
    }
  }

  private void serializer(final State s, final List<Step> steps) {
    if (s.serial && s.window.equals("queued")) {
      add(steps, "TakeWindow", s, d -> d.window = "taken");
    }
    if (s.window.equals("taken") && !s.stands.equals("yes")) {
      add(steps, "DoWindow", s, d -> d.window = "done");
    }
  }

  private void faults(final State s, final List<Step> steps) {
    if (s.serial && s.window.equals("queued") && s.nDeath < constants.maxSerialDeath) {
      add(steps, "SerializerDies", s, d -> {
        d.nDeath++;
        d.serial = false;
      });
    }
    if (constants.otherWork && !s.serial) {
      add(steps, "OtherStarts", s, d -> d.serial = true);
    }
    if (constants.canStand && s.window.equals("taken") && s.stands.equals("no")) {
      add(steps, "Stand", s, d -> d.stands = "yes");
    }
    if (s.stands.equals("yes")) {
      add(steps, "GoOn", s, d -> d.stands = "over");
    }
    if (s.c.equals("idle") && s.task.equals("enqueued") && !s.lost && s.nLost < constants.maxCoordDeath) {
      add(steps, "CoordinatorDies", s, d -> {
        d.nLost++;
        d.lost = true;
      });
    }
    if (s.lost && !s.task.equals("enqueued")) {
      add(steps, "CoordinatorReplaced", s, d -> d.lost = false);
    }
  }

  private static void add(final List<Step> steps, final String action, final State from, final Consumer<Draft> change) {
    steps.add(new Step(action, from.with(change)));
  }
}
