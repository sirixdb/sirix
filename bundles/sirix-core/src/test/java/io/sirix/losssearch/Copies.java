/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.sirix.backup.BackupManager;
import io.sirix.io.DurableFiles;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Backups that copy while the writers of a history go on ({@code -Dloss.copies=N}: one of N steps starts
 * one). The copy is slowed down after each file, so that commits, reverts and truncations fall into it.
 * It has to hold what was committed when it started, and nothing else (TXN-614).
 */
final class Copies {
  static final int RATE = Integer.getInteger("loss.copies", 0);

  private final Path store;
  private final int resources;
  private final List<Path> copies = new ArrayList<>();
  private final AtomicReference<Throwable> failure = new AtomicReference<>();
  private @Nullable Thread running;

  Copies(final Path store, final int resources) {
    this.store = store;
    this.resources = resources;
  }

  /** Whether a backup copies now. It may end at any time. */
  boolean running() {
    return running != null && running.isAlive();
  }

  /**
   * Starts a backup and returns once it has written its first file, which is after its start. Every
   * writer is closed, and the model files hold each committed revision.
   */
  void start(final Random random) throws IOException {
    await();
    final Path copy = Files.createDirectories(store.resolve("copy" + copies.size()));
    for (int i = 0; i < resources; i++) {
      Files.copy(store.resolve("r" + i + ".model"), copy.resolve("r" + i + ".model"));
    }
    Files.createFile(copy.resolve("created"));
    copies.add(copy);
    final Path target = copy.resolve("backup");
    final int pause = 1 + random.nextInt(random.nextBoolean()
        ? 10
        : 150);
    final CountDownLatch started = new CountDownLatch(1);
    running = Thread.ofPlatform().name("backup").start(() -> {
      try (var _ = DurableFiles.observeBarriers(new DurableFiles.BarrierObserver() {
        @Override
        public void afterBarrier(final Path synced) {
          // The files alone set the pace.
        }

        @Override
        public void afterForce(final Path file) {
          if (file.startsWith(target)) {
            started.countDown();
            pause(pause);
          }
        }
      })) {
        BackupManager.backupDatabase(store.resolve("db"), target);
      } catch (final Throwable e) {
        failure.compareAndSet(null, e);
      } finally {
        started.countDown();
      }
    });
    try {
      started.await();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static void pause(final int millis) {
    try {
      Thread.sleep(millis);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /** Waits for the backup that runs; one that failed is a failure of the history. */
  void await() {
    if (running != null) {
      try {
        running.join();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      running = null;
    }
    if (failure.get() != null) {
      throw new IllegalStateException("backup " + copies.size() + " beside the writers failed", failure.get());
    }
  }

  /** Restores every backup and returns the directories, each with its database and its model files. */
  List<Path> restored() {
    await();
    for (final Path copy : copies) {
      BackupManager.restoreDatabase(copy.resolve("backup"), copy.resolve("db"));
      LossSearch.delete(copy.resolve("backup"));
    }
    return copies;
  }
}
