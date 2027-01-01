package io.sirix.access;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * TXN-620 clauses 2 and 3, the fixed cases of {@code CommitsInProgressPropertyTest}. While a wait
 * goes on it asks whether it is abandoned; the scripts below let the next event happen there, so
 * one thread plays every part and nothing depends on a clock.
 */
@Verifies("TXN-620")
final class CommitsInProgressTest {
  private static final Runnable NOTHING = () -> {
  };

  private final CommitsInProgress commits = new CommitsInProgress();

  @Test
  void aWaitWithoutCommitsEndsAtOnce() {
    awaitWith();
    commits.release(commits.announce());
    awaitWith();
  }

  @Test
  void aWaitEndsWithTheLastCommitItFound() {
    final int first = commits.announce();
    final int second = commits.announce();
    awaitWith(NOTHING, () -> commits.release(second), () -> commits.release(first));
  }

  @Test
  void aCommitAnnouncedDuringTheWaitDoesNotExtendIt() {
    final int found = commits.announce();
    final int[] later = new int[1];
    awaitWith(() -> later[0] = commits.announce(), () -> commits.release(found));

    // It is in progress when the next wait begins, and a third one again is not.
    final int[] last = new int[1];
    awaitWith(() -> last[0] = commits.announce(), () -> commits.release(later[0]));
    awaitWith(() -> commits.release(last[0]));
  }

  @Test
  void theWaitAfterAnAbandonedOneStillCoversItsCommits() {
    final int found = commits.announce();
    commits.awaitAnnounced(() -> true);
    final int later = commits.announce();
    awaitWith(() -> commits.release(later), () -> commits.release(found));
    awaitWith();
  }

  @Test
  void aWaitAbandonedTwiceLosesNoCommit() {
    final int found = commits.announce();
    commits.awaitAnnounced(() -> true);
    final int later = commits.announce();
    commits.awaitAnnounced(() -> true);
    awaitWith(() -> commits.release(found), () -> commits.release(later));
    awaitWith();
  }

  /** Clause 5: what ends a wait ends it for good, also when its reason has passed a moment later. */
  @Test
  void anAbandonedWaitIsOverAtOnce() {
    commits.announce();
    awaitAbandonedAtOnce();
    commits.announce();
    awaitAbandonedAtOnce();
  }

  private void awaitAbandonedAtOnce() {
    final int[] asked = new int[1];
    commits.awaitAnnounced(() -> {
      assertEquals(1, ++asked[0], "an abandoned wait goes on");
      return true;
    });
    assertEquals(1, asked[0]);
  }

  @Test
  void theEndOfTheLastCommitWakesTheWaitingThread() throws Exception {
    final int found = commits.announce();
    final CountDownLatch waits = new CountDownLatch(1);
    final Thread waiting = new Thread(() -> commits.awaitAnnounced(() -> {
      waits.countDown();
      return false;
    }));
    waiting.setDaemon(true);
    waiting.start();
    assertTrue(waits.await(30, TimeUnit.SECONDS));
    // It sleeps until then, and takes no processor from the commits it yields to.
    while (waiting.getState() != Thread.State.WAITING) {
      Thread.onSpinWait();
    }
    commits.release(found);
    waiting.join(TimeUnit.SECONDS.toMillis(30));
    assertEquals(Thread.State.TERMINATED, waiting.getState());
    // Nobody waits any more; the end of a commit has nobody to wake.
    assertDoesNotThrow(() -> commits.release(commits.announce()));
  }

  /**
   * Waits, and lets one event happen each time the wait goes on. It must go on for all of them, and
   * no longer.
   */
  private void awaitWith(final Runnable... events) {
    final Queue<Runnable> script = new ArrayDeque<>(List.of(events));
    final BooleanSupplier goesOn = () -> {
      final Runnable event = script.poll();
      if (event == null) {
        fail("the wait goes on although every commit it covers has ended");
      }
      event.run();
      LockSupport.unpark(Thread.currentThread());
      return false;
    };
    commits.awaitAnnounced(goesOn);
    assertTrue(script.isEmpty(), () -> "the wait ended before " + script.size() + " of its events");
  }
}
