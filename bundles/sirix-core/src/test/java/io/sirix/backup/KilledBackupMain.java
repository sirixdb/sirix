package io.sirix.backup;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.LockSupport;

/**
 * The process that {@link KilledBackupTest} kills: it backs up a database while it commits to it, or
 * restores one.
 *
 * <p>
 * Arguments: {@code backup|restore}, source, target, log, and the step at which it stops and waits
 * for its end ({@code -} for none). The log gets one durable line {@code resource revertedTo} after
 * each commit, {@code at step} when the process reached the step, and {@code done} at the end.
 */
public final class KilledBackupMain {

  private KilledBackupMain() {}

  public static void main(final String[] args) throws IOException, InterruptedException {
    final Path source = Path.of(args[1]);
    final Path target = Path.of(args[2]);
    try (final FileChannel log =
        FileChannel.open(Path.of(args[3]), StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
      final BackupProgress stopping = new StoppingProgress(args[4], log);
      if (args[0].equals("restore")) {
        append(log, "running");
        BackupManager.restoreDatabase(source, target, stopping);
      } else {
        backUpUnderCommits(source, target, log, stopping);
      }
      append(log, "done");
    }
    // The commits go on until the parent kills this process.
    LockSupport.park();
  }

  private static void backUpUnderCommits(final Path source, final Path target, final FileChannel log,
      final BackupProgress stopping) throws InterruptedException {
    final CountDownLatch committed = new CountDownLatch(1);
    final Thread writer = new Thread(() -> commit(source, log, committed), "commits");
    writer.setDaemon(true);
    BackupManager.backupDatabase(source, target, new BackupProgress() {
      @Override
      public void started() {
        writer.start();
        try {
          committed.await();
        } catch (final InterruptedException e) {
          throw new IllegalStateException(e);
        }
        stopping.started();
      }

      @Override
      public void copying(final String resourceName) {
        stopping.copying(resourceName);
      }

      @Override
      public void completing() {
        stopping.completing();
      }
    });
  }

  /** Commits every older revision of every resource again, one after the other, for ever. */
  private static void commit(final Path source, final FileChannel log, final CountDownLatch committed) {
    try (final Database<?> database = open(source)) {
      final List<String> resources =
          database.listResources().stream().map(resource -> resource.getFileName().toString()).sorted().toList();
      for (int round = 0;; round++) {
        for (final String resource : resources) {
          try (final ResourceSession<?, ?> session = database.beginResourceSession(resource);
              final NodeTrx writer = session.beginNodeTrx()) {
            final int revertedTo = 1 + round % session.getMostRecentRevisionNumber();
            writer.revertTo(revertedTo);
            writer.commit();
            append(log, resource + ' ' + revertedTo);
          }
        }
        committed.countDown();
      }
    }
  }

  private static Database<?> open(final Path database) {
    return switch (Databases.getDatabaseType(database)) {
      case JSON -> Databases.openJsonDatabase(database);
      case XML -> Databases.openXmlDatabase(database);
    };
  }

  private static void append(final FileChannel log, final String line) {
    try {
      final ByteBuffer bytes = StandardCharsets.UTF_8.encode(line + '\n');
      while (bytes.hasRemaining()) {
        log.write(bytes);
      }
      log.force(true);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Reports {@code step} and never returns from it. */
  private record StoppingProgress(String step, FileChannel log) implements BackupProgress {
    @Override
    public void started() {
      append(log, "running");
      reached("started");
    }

    @Override
    public void copying(final String resourceName) {
      reached("copying " + resourceName);
    }

    @Override
    public void completing() {
      reached("completing");
    }

    private void reached(final String current) {
      if (current.equals(step)) {
        append(log, "at step");
        while (true) {
          LockSupport.park();
        }
      }
    }
  }
}
