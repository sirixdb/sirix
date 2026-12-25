package io.sirix.property;

import io.sirix.access.CommitsInProgress;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.statistics.Statistics;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-617 clauses 2 and 3 against a plain model: the set of the commits in progress. One thread
 * plays every part, so the order of events is the generated one: whenever the wait asks whether it
 * is abandoned, it still waits, and the next generated event happens.
 */
@Verifies("TXN-617")
final class CommitsInProgressPropertyTest {

  private enum Kind {
    ANNOUNCE, RELEASE, WAIT, ABANDON,
  }

  /** @param pick chooses which commit in progress a {@link Kind#RELEASE} ends */
  private record Event(Kind kind, int pick) {
  }

  private record Commit(int number, int phase) {
  }

  @Provide
  Arbitrary<List<Event>> events() {
    final Arbitrary<Kind> kinds = Arbitraries.of(Kind.ANNOUNCE, Kind.ANNOUNCE, Kind.ANNOUNCE, Kind.RELEASE,
        Kind.RELEASE, Kind.RELEASE, Kind.WAIT, Kind.WAIT, Kind.ABANDON);
    return Combinators.combine(kinds, Arbitraries.integers().between(0, 1_000)).as(Event::new).list().ofMaxSize(60);
  }

  @Property(tries = 2_000)
  void aWaitCoversTheCommitsItFindsAndNoLaterOnes(@ForAll("events") final List<Event> events) {
    new Run(events.iterator()).play();
  }

  private static final class Run {
    private final CommitsInProgress commits = new CommitsInProgress();
    private final Iterator<Event> events;
    private final List<Commit> inProgress = new ArrayList<>();
    /** The commits the previous wait covered, if it was abandoned. */
    private final Set<Commit> leftover = new HashSet<>();
    private int announced;

    Run(final Iterator<Event> events) {
      this.events = events;
    }

    void play() {
      while (events.hasNext()) {
        final Event event = events.next();
        if (event.kind() == Kind.WAIT) {
          await();
        } else {
          apply(event);
        }
      }
    }

    private void apply(final Event event) {
      if (event.kind() == Kind.ANNOUNCE) {
        inProgress.add(new Commit(announced++, commits.announce()));
      } else if (event.kind() == Kind.RELEASE && !inProgress.isEmpty()) {
        final Commit ended = inProgress.remove(event.pick() % inProgress.size());
        commits.release(ended.phase());
      }
    }

    private void await() {
      final Set<Commit> found = new HashSet<>(inProgress);
      final Set<Commit> covered = new HashSet<>(inProgress);
      final boolean[] abandoned = new boolean[1];
      commits.awaitAnnounced(() -> {
        coverWhileLeftover(covered);
        assertTrue(inProgress.stream().anyMatch(covered::contains),
            () -> "the wait goes on although every commit it covers has ended; in progress: " + inProgress);
        abandoned[0] = !events.hasNext();
        if (!abandoned[0]) {
          final Event event = events.next();
          abandoned[0] = event.kind() == Kind.ABANDON;
          apply(event);
          coverWhileLeftover(covered);
        }
        // Whoever ends a commit or abandons the wait wakes the waiting thread, which is this one.
        LockSupport.unpark(Thread.currentThread());
        return abandoned[0];
      });
      Statistics.label("wait")
                .collect(abandoned[0]
                    ? "abandoned"
                    : found.isEmpty()
                        ? "nothing to wait for"
                        : "complete");
      leftover.clear();
      if (abandoned[0]) {
        leftover.addAll(covered);
      } else {
        assertTrue(inProgress.stream().noneMatch(found::contains),
            () -> "the wait ended before a commit it found: " + inProgress);
      }
    }

    /**
     * The exception of clause 3: until the commits of an abandoned wait have ended, later ones count.
     */
    private void coverWhileLeftover(final Set<Commit> covered) {
      if (inProgress.stream().anyMatch(leftover::contains)) {
        covered.addAll(inProgress);
      }
    }
  }
}
