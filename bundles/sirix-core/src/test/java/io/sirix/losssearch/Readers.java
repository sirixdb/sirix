/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.cache.BufferManager;
import io.sirix.cache.Cache;
import io.sirix.cache.ShardedPageCache;
import io.sirix.index.path.summary.PathSummaryReader;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

/** Threads that read random committed revisions, and compare them, while the history is written. */
final class Readers {

  private final List<Story<?, ?>> stories;
  private final AtomicReference<List<Model>> published = new AtomicReference<>();
  private final AtomicReference<Throwable> failure = new AtomicReference<>();
  /** How often a reader reads through the same transaction; 0 for a new one each time. */
  private static final int HELD = Integer.getInteger("loss.held", 0);

  /** So many threads give pages back all the time, as a store does that runs out of memory. */
  static final int GIVERS = Integer.getInteger("loss.giveBack", 0);

  /** The readers open nothing but path summaries, each time from the pages. */
  private static final boolean SUMMARIES = Boolean.getBoolean("loss.summaries");

  private final AtomicLong readings = new AtomicLong();
  private final AtomicLong givenBack = new AtomicLong();
  private final AtomicLong copiesAsked = new AtomicLong();
  private final AtomicLong copiesGone = new AtomicLong();
  private final List<Thread> threads = new ArrayList<>();
  private volatile boolean stopped;

  Readers(final List<Story<?, ?>> stories, final long seed) {
    this.stories = List.copyOf(stories);
    publish();
    for (int i = 0; i < Scenario.READERS; i++) {
      final Random random = new Random(seed * 31 + i);
      threads.add(Thread.ofPlatform().daemon().name("reader-" + i).start(() -> read(random)));
    }
    for (int i = 0; i < GIVERS; i++) {
      final Random random = new Random(seed * 37 + i);
      threads.add(Thread.ofPlatform().daemon().name("giver-" + i).start(() -> giveBack(random)));
    }
  }

  private void giveBack(final Random random) {
    try {
      while (!stopped) {
        final BufferManager buffers = Databases.getGlobalBufferManager();
        for (final Cache<?, ?> cache : List.of(buffers.getRecordPageCache(), buffers.getRecordPageFragmentCache())) {
          if (cache instanceof final ShardedPageCache<?> pages) {
            givenBack.addAndGet(pages.evictBytesUnderPressure(1 + random.nextInt(1 << 20)));
          }
        }
        // A summary that is there is never read from its pages again.
        buffers.getPathSummaryCache().clear();
        LockSupport.parkNanos(random.nextInt(200_000));
      }
    } catch (final Throwable e) {
      failure.compareAndSet(null, e);
    }
  }

  private void count(final Copies copies) {
    copiesAsked.addAndGet(copies.asked);
    copiesGone.addAndGet(copies.gone);
  }

  /** How many copies of nodes the readers asked, and how many of them had lost their page. */
  String copies() {
    return " readersCopies=" + copiesAsked.get() + " readersCopiesGone=" + copiesGone.get();
  }

  /** How many bytes of pages were given back while somebody read or wrote. */
  long givenBack() {
    return givenBack.get();
  }

  /** Called by the writer: what is committed now may be read from now on. */
  void publish() {
    final Throwable thrown = failure.get();
    if (thrown != null) {
      throw new IllegalStateException("a reader beside the writer failed", thrown);
    }
    final List<Model> models = new ArrayList<>(stories.size());
    for (final Story<?, ?> story : stories) {
      models.add(story.model.committed());
    }
    published.set(models);
  }

  private void read(final Random random) {
    try {
      while (!stopped) {
        final List<Model> models = published.get();
        final int which = random.nextInt(models.size());
        final Model model = models.get(which);
        final Story<?, ?> story = stories.get(which);
        // A commit that the store makes by itself in the background can be read when it has ended.
        final int newest = story.plan.after == AfterCommitState.KEEP_OPEN_ASYNC_COMMIT
            ? Math.min(model.head(), story.session.getMostRecentRevisionNumber())
            : model.head();
        if (newest < 1) {
          Thread.onSpinWait();
          continue;
        }
        // Half of the time one of the newest, which the writer is building on.
        final int revision = random.nextBoolean()
            ? Math.max(1, newest - random.nextInt(3))
            : 1 + random.nextInt(newest);
        if (SUMMARIES && story.session.getResourceConfig().withPathSummary) {
          openSummaries(story.session, newest, random);
        } else if (HELD > 0) {
          hold(story, model, revision, random);
        } else {
          final Checker<?, ?> checker = new Checker<>(story.session, model, random.nextLong());
          checker.revision(revision);
          count(checker.copies);
          readings.incrementAndGet();
        }
      }
    } catch (final Throwable e) {
      failure.compareAndSet(null, e);
    }
  }

  /** A summary is checked while it is loaded: each link has to lead to a node. */
  private void openSummaries(final ResourceSession<?, ?> session, final int newest, final Random random) {
    for (int i = 0; i < 50 && !stopped; i++) {
      final int revision = Math.max(1, newest - random.nextInt(3));
      try (PathSummaryReader summary = session.openPathSummary(revision)) {
        if (!summary.moveToDocumentRoot()) {
          throw new IllegalStateException("the path summary of revision " + revision + " has no root");
        }
        readings.incrementAndGet();
      }
      Databases.getGlobalBufferManager().getPathSummaryCache().clear();
    }
  }

  /** One reader stays at its revision and reads it again and again, while the writer goes on. */
  private <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> void hold(final Story<R, W> story,
      final Model model, final int revision, final Random random) throws InterruptedException {
    final Checker<R, W> checker = new Checker<>(story.session, model, random.nextLong());
    try (R reader = story.session.beginNodeReadOnlyTrx(revision)) {
      for (int i = 0; i < HELD && !stopped; i++) {
        checker.held(reader, model.revisions.get(revision), "revision " + revision + " held, reading " + i);
        readings.incrementAndGet();
        Thread.sleep(random.nextInt(20));
      }
      count(checker.copies);
    }
  }

  /** Ends the reading and returns how many revisions were read. */
  long stop() {
    abandon();
    publish();
    return readings.get();
  }

  void abandon() {
    stopped = true;
    for (final Thread thread : threads) {
      try {
        thread.join(60_000);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
