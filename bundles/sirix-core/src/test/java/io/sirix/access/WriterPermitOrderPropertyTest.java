package io.sirix.access;

import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;

import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-105 clauses 2 and 3: histories of writers that arrive, finish, finish and write again, or
 * give up, against a plain queue. Every step waits until the permit's queue shows it, so the order
 * in which the writers begin to wait is the order of the history.
 */
class WriterPermitOrderPropertyTest {

  private static final Path RESOURCE = Path.of("writer-permit-order");

  /** A liveness limit for a step that never happens; no step waits for it to pass. */
  private static final long LIVENESS_SECONDS = 60;

  private enum Kind {
    ARRIVE, FINISH, FINISH_AND_ARRIVE_AGAIN, GIVE_UP
  }

  /** One step; {@code pick} chooses the waiting writer that gives up. */
  private record Step(Kind kind, int pick) {
  }

  @Provide
  static Arbitrary<List<Step>> histories() {
    final Arbitrary<Kind> kinds = Arbitraries.frequency(Tuple.of(4, Kind.ARRIVE), Tuple.of(2, Kind.FINISH),
        Tuple.of(3, Kind.FINISH_AND_ARRIVE_AGAIN), Tuple.of(1, Kind.GIVE_UP));
    return kinds.flatMap(kind -> Arbitraries.integers().between(0, 7).map(pick -> new Step(kind, pick)))
                .list()
                .ofMinSize(1)
                .ofMaxSize(24);
  }

  @Property(tries = 60)
  @Verifies(value = "TXN-105", kind = "property")
  void writersGetTheirTurnInTheOrderInWhichTheyBeganToWait(@ForAll("histories") final List<Step> history)
      throws Exception {
    replay(history);
  }

  /** The shortest history an unfair permit gets wrong, replayed by every lane. */
  @Example
  @Verifies("TXN-105")
  void aWriterThatWritesAgainQueuesBehindTheOneThatWaits() throws Exception {
    replay(List.of(new Step(Kind.ARRIVE, 0), new Step(Kind.ARRIVE, 0), new Step(Kind.FINISH_AND_ARRIVE_AGAIN, 0),
        new Step(Kind.FINISH_AND_ARRIVE_AGAIN, 0), new Step(Kind.FINISH, 0)));
  }

  @Example
  @Verifies("TXN-105")
  void aWriterThatGivesUpKeepsTheOrderOfTheOthers() throws Exception {
    replay(List.of(new Step(Kind.ARRIVE, 0), new Step(Kind.ARRIVE, 0), new Step(Kind.ARRIVE, 0),
        new Step(Kind.ARRIVE, 0), new Step(Kind.GIVE_UP, 1), new Step(Kind.FINISH, 0), new Step(Kind.FINISH, 0)));
  }

  private static void replay(final List<Step> history) throws Exception {
    final Semaphore permit = new WriteLocksRegistry().getWriteLock(RESOURCE);
    final BlockingQueue<Writer> admitted = new LinkedBlockingQueue<>();
    final List<Writer> writers = new ArrayList<>();
    // The model: who holds the permit, and who waits, longest first.
    Writer owner = null;
    final ArrayDeque<Writer> waiting = new ArrayDeque<>();
    try {
      for (final Step step : history) {
        switch (step.kind()) {
          case ARRIVE -> {
            final Writer writer = new Writer(permit, admitted);
            writers.add(writer);
            writer.arrive();
            if (owner == null) {
              owner = writer;
              assertEquals(writer, next(admitted));
            } else {
              waiting.add(writer);
            }
          }
          case FINISH -> {
            if (owner != null) {
              owner.finish();
              owner = waiting.poll();
              assertTurn(owner, admitted);
            }
          }
          case FINISH_AND_ARRIVE_AGAIN -> {
            if (owner != null) {
              final Writer again = owner;
              waiting.add(again);
              again.finishAndArriveAgain();
              owner = waiting.poll();
              assertTurn(owner, admitted);
            }
          }
          case GIVE_UP -> {
            if (!waiting.isEmpty()) {
              final Writer leaving = new ArrayList<>(waiting).get(step.pick() % waiting.size());
              waiting.remove(leaving);
              leaving.giveUp();
            }
          }
        }
        awaitQueueLength(permit, waiting.size());
        assertTrue(admitted.isEmpty(), "only one writer may be admitted");
      }
      while (owner != null) {
        owner.finish();
        owner = waiting.poll();
        assertTurn(owner, admitted);
      }
      assertEquals(1, permit.availablePermits());
    } finally {
      writers.forEach(Writer::shutdown);
    }
  }

  private static void assertTurn(final Writer expected, final BlockingQueue<Writer> admitted)
      throws InterruptedException {
    if (expected == null) {
      assertNull(admitted.poll());
    } else {
      assertEquals(expected, next(admitted), "the writer that waited longest comes first");
    }
  }

  private static Writer next(final BlockingQueue<Writer> admitted) throws InterruptedException {
    return admitted.poll(LIVENESS_SECONDS, TimeUnit.SECONDS);
  }

  private static void awaitQueueLength(final Semaphore permit, final int expected) {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(LIVENESS_SECONDS);
    while (permit.getQueueLength() != expected) {
      assertTrue(System.nanoTime() < deadline, "the queue never reached " + expected);
      Thread.onSpinWait();
    }
  }

  /** One writer thread; every wait is bounded, as both admission paths bound it. */
  private static final class Writer {
    private final Semaphore permit;
    private final BlockingQueue<Writer> admitted;
    private final ExecutorService thread = Executors.newSingleThreadExecutor();
    private Future<Boolean> wait;

    private Writer(final Semaphore permit, final BlockingQueue<Writer> admitted) {
      this.permit = permit;
      this.admitted = admitted;
    }

    private void arrive() {
      wait = thread.submit(this::acquire);
    }

    private void finish() throws Exception {
      assertTrue(wait.get(LIVENESS_SECONDS, TimeUnit.SECONDS));
      thread.submit(() -> permit.release()).get(LIVENESS_SECONDS, TimeUnit.SECONDS);
    }

    private void finishAndArriveAgain() throws Exception {
      assertTrue(wait.get(LIVENESS_SECONDS, TimeUnit.SECONDS));
      wait = thread.submit(() -> {
        permit.release();
        return acquire();
      });
    }

    private void giveUp() throws Exception {
      assertFalse(wait.isDone());
      wait.cancel(true);
    }

    private boolean acquire() throws InterruptedException {
      final boolean acquired = permit.tryAcquire(LIVENESS_SECONDS, TimeUnit.SECONDS);
      if (acquired) {
        admitted.add(this);
      }
      return acquired;
    }

    private void shutdown() {
      thread.shutdownNow();
    }
  }
}
