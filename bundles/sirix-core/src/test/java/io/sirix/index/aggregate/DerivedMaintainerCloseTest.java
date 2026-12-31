package io.sirix.index.aggregate;

import io.sirix.access.CommitsInProgress;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/**
 * TXN-618: a close gives up only on a worker that has not ended, and can then be repeated. The
 * worker is held inside its work by a session that does not answer, so no case depends on timing.
 */
@Verifies("TXN-618")
@Timeout(60)
final class DerivedMaintainerCloseTest {
  private static final Duration SHORT = Duration.ofMillis(50);

  @TempDir
  Path directory;

  private final CountDownLatch working = new CountDownLatch(1);
  private final CountDownLatch release = new CountDownLatch(1);
  private final AtomicReference<Thread> worker = new AtomicReference<>();
  private JsonResourceSession source;
  private JsonResourceSession derived;

  @BeforeEach
  void sessionsThatHoldTheWorker() throws IOException {
    source = session("records");
    derived = session("records" + DerivedIndexMaintainer.SUFFIX);
    when(source.getMostRecentRevisionNumber()).thenAnswer(call -> {
      worker.set(Thread.currentThread());
      working.countDown();
      release.await();
      throw new IllegalStateException("the held session was released");
    });
  }

  @Test
  void aCloseGivesUpOnAWorkerThatHoldsOnAndTheNextOneFinishes() throws Exception {
    final var maintainer = new DerivedIndexMaintainer("held", new CommitsInProgress(), SHORT);
    maintainer.register(source, derived);
    assertTrue(working.await(30, TimeUnit.SECONDS));

    final var refusal = assertThrows(IllegalStateException.class, maintainer::close);

    assertTrue(refusal.getMessage().contains("did not stop"), refusal::toString);
    verify((InternalResourceSession<?, ?>) source, never()).removeRevisionListener(any());
    letTheWorkerEnd();
    maintainer.close();
    verify((InternalResourceSession<?, ?>) source).removeRevisionListener(any());
  }

  @Test
  void anInterruptedCloseReleasesNothingAndCanBeRepeated() throws Exception {
    final var maintainer = new DerivedIndexMaintainer("interrupted", new CommitsInProgress());
    maintainer.register(source, derived);
    assertTrue(working.await(30, TimeUnit.SECONDS));

    Thread.currentThread().interrupt();
    assertThrows(IllegalStateException.class, maintainer::close);

    assertTrue(Thread.interrupted(), "the caller still learns that it was interrupted");
    verify((InternalResourceSession<?, ?>) source, never()).removeRevisionListener(any());
    letTheWorkerEnd();
    maintainer.close();
    verify((InternalResourceSession<?, ?>) source).removeRevisionListener(any());
  }

  private void letTheWorkerEnd() throws InterruptedException {
    release.countDown();
    worker.get().join();
  }

  private JsonResourceSession session(final String name) throws IOException {
    final var session = mock(JsonResourceSession.class, withSettings().extraInterfaces(InternalResourceSession.class));
    when(session.getResourcePath()).thenReturn(Files.createDirectory(directory.resolve(name)));
    return session;
  }
}
