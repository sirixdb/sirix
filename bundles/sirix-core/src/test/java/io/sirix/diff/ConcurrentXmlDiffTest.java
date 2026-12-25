package io.sirix.diff;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-310: no diff waits for another one. The first XML diff is held inside its comparison, by its
 * own observer, while diffs of another and of the same resource run to their end on other threads.
 * The time limits diagnose a deadlock; they are no latency assertion.
 */
@Timeout(120)
final class ConcurrentXmlDiffTest {
  private static final long DEADLOCK_SECONDS = 30;

  @TempDir
  private Path directory;

  @Test
  void aHeldXmlDiffHoldsUpNoOtherDiff() throws Exception {
    final Path path = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openXmlDatabase(path); ExecutorService pool = Executors.newFixedThreadPool(2)) {
      for (final String name : new String[] {"held", "other"}) {
        database.createResource(ResourceConfiguration.newBuilder(name).build());
        try (var session = database.beginResourceSession(name); var writer = session.beginNodeTrx()) {
          writer.insertElementAsFirstChild(new QNm("root"));
          writer.commit();
          writer.insertElementAsFirstChild(new QNm("child"));
          writer.commit();
        }
      }
      try (var held = database.beginResourceSession("held"); var other = database.beginResourceSession("other")) {
        for (final boolean structural : new boolean[] {false, true}) {
          final CountDownLatch inside = new CountDownLatch(1);
          final CountDownLatch release = new CountDownLatch(1);
          final var first = CompletableFuture.runAsync(() -> diff(held, structural, () -> {
            inside.countDown();
            awaitUninterrupted(release);
          }), pool);
          try {
            assertTrue(inside.await(DEADLOCK_SECONDS, TimeUnit.SECONDS), "control: the first diff compares");
            for (final XmlResourceSession session : new XmlResourceSession[] {other, held}) {
              final AtomicBoolean compared = new AtomicBoolean();
              final var second = CompletableFuture.runAsync(() -> diff(session, structural, () -> compared.set(true)),
                  pool);
              assertTrue(finishes(second),
                  "a diff of " + session.getResourceConfig().getName() + " waited for the held one");
              assertTrue(compared.get(), "and it compared the revisions");
            }
          } finally {
            release.countDown();
          }
          first.get(DEADLOCK_SECONDS, TimeUnit.SECONDS);
        }
      }
    }
  }

  private static boolean finishes(final CompletableFuture<Void> diff) throws ExecutionException, InterruptedException {
    try {
      diff.get(DEADLOCK_SECONDS, TimeUnit.SECONDS);
      return true;
    } catch (final TimeoutException waiting) {
      return false;
    }
  }

  private static void diff(final XmlResourceSession session, final boolean structural, final Runnable onDifference) {
    final var builder = new DiffFactory.Builder<>(session, 2, 1, DiffOptimized.HASHED, Set.of(new DiffObserver() {
      @Override
      public void diffListener(final DiffType diffType, final long newNodeKey, final long oldNodeKey,
          final DiffDepth depth) {
        if (diffType == DiffType.INSERTED) {
          onDifference.run();
        }
      }

      @Override
      public void diffDone() {
        // The diff returns when it is done.
      }
    }));
    if (structural) {
      DiffFactory.invokeStructuralXmlDiff(builder);
    } else {
      DiffFactory.invokeFullXmlDiff(builder);
    }
  }

  private static void awaitUninterrupted(final CountDownLatch latch) {
    try {
      latch.await();
    } catch (final InterruptedException interrupted) {
      throw new IllegalStateException(interrupted);
    }
  }
}
