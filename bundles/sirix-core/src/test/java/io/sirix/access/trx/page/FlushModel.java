package io.sirix.access.trx.page;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * {@code docs/model-checking/flush/Flush.tla} in Java, action by action and with the names of the
 * module, so that recorded executions can be checked against it without TLC. That both are the same
 * model is checked by the number of their states.
 *
 * @param maxEpochs the constants of the module, in its order; the last one only matters for
 *        liveness and is left out
 */
record FlushModel(int maxEpochs, int maxCoordFail, int maxCoordDeath, boolean takeOver, int maxSerialDeath,
    int maxIoFail, boolean otherWork, boolean boundedJoin, boolean canStand) {

  /** A disjunct of {@code Next}. */
  enum Action {
    ACQUIRE_START, GIVE_PERMIT_BACK, SUBMIT, CANCEL, TIME_OUT, FINISH, END, CLAIM, SUBMIT_WINDOW, JOIN, GIVE_UP, FINISH_TASK, TAKE_WINDOW, DO_WINDOW, SERIALIZER_DIES, OTHER_STARTS, STAND, GO_ON, COORDINATOR_DIES, COORDINATOR_REPLACED
  }

  /** The variables of the module. */
  record State(String f, int epoch, int permit, String task, String c, String window, boolean serial, boolean running,
      boolean timedOut, boolean failed, boolean freed, boolean writeLock, String stands, boolean lost, int nCoord,
      int nDeath, int nIo, int nLost) {

    Changed with() {
      return new Changed(this);
    }
  }

  /** A successor in the making: what no method changes stays as it was. */
  static final class Changed {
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

    private Changed(final State s) {
      f = s.f;
      epoch = s.epoch;
      permit = s.permit;
      task = s.task;
      c = s.c;
      window = s.window;
      serial = s.serial;
      running = s.running;
      timedOut = s.timedOut;
      failed = s.failed;
      freed = s.freed;
      writeLock = s.writeLock;
      stands = s.stands;
      lost = s.lost;
      nCoord = s.nCoord;
      nDeath = s.nDeath;
      nIo = s.nIo;
      nLost = s.nLost;
    }

    private State state() {
      return new State(f, epoch, permit, task, c, window, serial, running, timedOut, failed, freed, writeLock, stands,
          lost, nCoord, nDeath, nIo, nLost);
    }
  }

  static State initial() {
    return new State("insert", 0, 1, "idle", "idle", "none", false, false, false, false, false, true, "no", false, 0, 0,
        0, 0);
  }

  /** All reachable states. */
  Set<State> states(final Consumer<State> generated) {
    final Set<State> found = new HashSet<>();
    final ArrayDeque<State> open = new ArrayDeque<>();
    found.add(initial());
    generated.accept(initial());
    open.add(initial());
    while (!open.isEmpty()) {
      for (final Collection<State> successors : next(open.remove()).values()) {
        for (final State successor : successors) {
          generated.accept(successor);
          if (found.add(successor)) {
            open.add(successor);
          }
        }
      }
    }
    return found;
  }

  /** The states that each enabled action leads to. */
  Map<Action, List<State>> next(final State s) {
    final Map<Action, List<State>> next = new EnumMap<>(Action.class);
    foreground(s, next);
    coordinator(s, next);
    serializer(s, next);
    return next;
  }

  private void foreground(final State s, final Map<Action, List<State>> next) {
    if (s.f.equals("insert") && s.epoch < maxEpochs && s.permit == 1) {
      add(next, Action.ACQUIRE_START, s, n -> {
        n.permit = 0;
        n.f = s.failed
            ? "end-permit"
            : "submit";
      });
    }
    if (s.f.equals("end-permit")) {
      add(next, Action.GIVE_PERMIT_BACK, s, n -> {
        n.permit = 1;
        n.f = "end";
      });
    }
    if (s.f.equals("submit")) {
      final Consumer<Changed> submitted = n -> {
        n.epoch = s.epoch + 1;
        n.task = "enqueued";
        n.running = true;
      };
      add(next, Action.SUBMIT, s, submitted.andThen(n -> n.f = "insert"));
      if (s.nCoord < maxCoordFail) {
        add(next, Action.SUBMIT, s, submitted.andThen(n -> {
          n.nCoord = s.nCoord + 1;
          n.f = "cancel";
        }));
      }
    }
    if (s.f.equals("cancel")) {
      add(next, Action.CANCEL, s, n -> {
        n.failed = true;
        n.f = "end";
        if (s.task.equals("enqueued")) {
          n.task = "cancelled";
          n.running = false;
          n.permit = 1;
        }
      });
    }
    final boolean stuck = s.c.equals("join") && (s.window.equals("queued") && !s.serial && !boundedJoin
        || s.window.equals("taken") && s.stands.equals("yes"));
    if (s.f.equals("insert") && s.permit == 0 && stuck) {
      add(next, Action.TIME_OUT, s, n -> {
        n.timedOut = true;
        n.failed = true;
        n.f = "end";
      });
    }
    // As TLC counts them: a guard whose two alternatives both hold gives the successor twice.
    if (s.f.equals("insert") && s.failed) {
      add(next, Action.FINISH, s, n -> n.f = "end");
    }
    if (s.f.equals("insert") && s.epoch == maxEpochs && s.permit == 1) {
      add(next, Action.FINISH, s, n -> n.f = "end");
    }
    if (s.f.equals("end") && !s.running && !(boundedJoin && s.window.equals("taken"))) {
      add(next, Action.END, s, n -> {
        n.freed = true;
        n.writeLock = false;
        n.f = "ended";
      });
    }
  }

  private void coordinator(final State s, final Map<Action, List<State>> next) {
    final boolean waits = s.permit == 0 && (s.f.equals("insert") || s.f.equals("end"));
    if (s.c.equals("idle") && s.task.equals("enqueued")) {
      final Consumer<Changed> claimed = n -> {
        n.task = "running";
        n.c = s.timedOut
            ? "finish"
            : "window";
      };
      if (!s.lost) {
        add(next, Action.CLAIM, s, claimed);
      }
      if (takeOver && waits) {
        add(next, Action.CLAIM, s, claimed);
      }
    }
    if (s.c.equals("window")) {
      add(next, Action.SUBMIT_WINDOW, s, n -> {
        n.window = "queued";
        n.serial = true;
        n.c = "join";
      });
    }
    if (s.c.equals("join") && (s.window.equals("done") || boundedJoin && s.window.equals("queued"))) {
      final Consumer<Changed> joined = n -> {
        n.window = "none";
        n.c = "finish";
      };
      add(next, Action.JOIN, s, joined);
      if (s.nIo < maxIoFail) {
        add(next, Action.JOIN, s, joined.andThen(n -> {
          n.nIo = s.nIo + 1;
          n.failed = true;
        }));
      }
    }
    if (boundedJoin && s.c.equals("join") && s.window.equals("taken") && s.stands.equals("yes")) {
      add(next, Action.GIVE_UP, s, n -> {
        n.failed = true;
        n.c = "finish";
      });
    }
    if (s.c.equals("finish")) {
      add(next, Action.FINISH_TASK, s, n -> {
        n.task = "completed";
        n.running = false;
        n.permit = s.permit + 1;
        n.c = "idle";
      });
    }
    if (s.c.equals("idle") && s.task.equals("enqueued") && !s.lost && s.nLost < maxCoordDeath) {
      add(next, Action.COORDINATOR_DIES, s, n -> {
        n.nLost = s.nLost + 1;
        n.lost = true;
      });
    }
    if (s.lost && !s.task.equals("enqueued")) {
      add(next, Action.COORDINATOR_REPLACED, s, n -> n.lost = false);
    }
  }

  private void serializer(final State s, final Map<Action, List<State>> next) {
    if (s.serial && s.window.equals("queued")) {
      add(next, Action.TAKE_WINDOW, s, n -> n.window = "taken");
      if (s.nDeath < maxSerialDeath) {
        add(next, Action.SERIALIZER_DIES, s, n -> {
          n.nDeath = s.nDeath + 1;
          n.serial = false;
        });
      }
    }
    if (s.window.equals("taken") && !s.stands.equals("yes")) {
      add(next, Action.DO_WINDOW, s, n -> n.window = "done");
    }
    if (otherWork && !s.serial) {
      add(next, Action.OTHER_STARTS, s, n -> n.serial = true);
    }
    if (canStand && s.window.equals("taken") && s.stands.equals("no")) {
      add(next, Action.STAND, s, n -> n.stands = "yes");
    }
    if (s.stands.equals("yes")) {
      add(next, Action.GO_ON, s, n -> n.stands = "over");
    }
  }

  private static void add(final Map<Action, List<State>> next, final Action action, final State s,
      final Consumer<Changed> change) {
    final Changed successor = s.with();
    change.accept(successor);
    next.computeIfAbsent(action, _ -> new ArrayList<>(2)).add(successor.state());
  }
}
