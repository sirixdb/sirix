package io.sirix.backup;

import io.sirix.access.BackupPins;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.cache.ShardedPageCache;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixThreadedException;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.io.filechannel.PinnedRevisionFiles;

import org.jspecify.annotations.Nullable;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * The start snapshot of one backup (TXN-614): the persistent resources and the revision of each
 * that were current at one instant, pinned until {@link #close}.
 *
 * <p>
 * The instant is a listing of the database that adds no resource while the backup holds the writer
 * lock of every resource it has listed. An empty read-write transaction is that lock; opening it
 * also runs leftover-commit recovery. The writers close as soon as the heads are captured.
 * Afterwards the pins keep the resources from being dropped, and an open read-only transaction
 * holds each head.
 */
final class BackupSnapshot implements AutoCloseable {

  /**
   * One pinned resource directory.
   *
   * @param name its name
   * @param path its directory
   * @param files its files at the pinned revision
   */
  record Pinned(String name, Path path, PinnedRevisionFiles files) {

    int revision() {
      return files.revision();
    }

    private static Pinned capture(final Path path, final int revision) {
      return new Pinned(path.getFileName().toString(), path, PinnedRevisionFiles.capture(path, revision));
    }
  }

  /** A visible resource and the hidden derived sibling it had at the start, if any. */
  record PinnedResource(Pinned source, @Nullable Pinned derived) {
  }

  /** A listed resource whose writer lock this backup holds. */
  private record Held(Path path, ResourceSession<?, ?> session, NodeTrx writer) {
  }

  private static final Duration DERIVED_QUIESCENCE_TIMEOUT =
      Duration.ofSeconds(BackupManager.DERIVED_QUIESCENCE_SECONDS);

  private final BackupPins pins;
  private final List<ResourceSession<?, ?>> sessions = new ArrayList<>();
  private final List<PinnedResource> resources = new ArrayList<>();
  /** Set once an interrupt was taken off the thread; {@link BackupManager} restores it at the end. */
  private final boolean[] interrupted;
  private List<String> notBackedUp = List.of();

  private BackupSnapshot(final BackupPins pins, final boolean[] interrupted) {
    this.pins = pins;
    this.interrupted = interrupted;
  }

  /**
   * Takes the snapshot of {@code database}. A failure releases everything it had taken.
   *
   * @param interrupted element 0 is set if the thread was interrupted; its status is cleared so that
   *        the sessions can close, and the caller restores it
   */
  // TXN-613: the caller restores interruption after every lifetime it opened has closed.
  @SuppressWarnings({"java:S1181", "java:S2142"})
  static BackupSnapshot start(final Database<?> database, final BackupProgress progress, final boolean[] interrupted) {
    final BackupPins pins;
    try {
      pins = BackupPins.beginStart(database);
    } catch (final InterruptedException interruption) {
      interrupted[0] = true;
      throw new SirixIOException("Interrupted while another backup of this database was starting.", interruption);
    }
    final BackupSnapshot snapshot = new BackupSnapshot(pins, interrupted);
    try {
      snapshot.take(database, progress);
      return snapshot;
    } catch (final RuntimeException | Error failure) {
      if (failure instanceof SirixThreadedException && failure.getCause() instanceof InterruptedException) {
        interrupted[0] = true; // waiting for a writer lock consumed the interrupt status
      }
      try {
        snapshot.close();
      } catch (final RuntimeException | Error cleanup) {
        ShardedPageCache.retainCleanupFailure(failure, cleanup);
      }
      throw failure;
    }
  }

  /** The pinned visible resources with their derived siblings, in listing order. */
  List<PinnedResource> resources() {
    return resources;
  }

  /** Names of the IN_MEMORY resources that existed at the start (TXN-615 clause 10). */
  List<String> notBackedUp() {
    return notBackedUp;
  }

  private void take(final Database<?> database, final BackupProgress progress) {
    final List<Held> held = new ArrayList<>();
    BackupPins.Listing listing = pins.pinCurrentResources();
    while (!listing.added().isEmpty()) {
      progress.selected();
      for (final Path path : listing.added()) {
        held.add(holdWriter(database, path));
      }
      listing = pins.pinCurrentResources();
    }
    // This is the start: no listed resource can commit, and no other persistent resource exists.
    notBackedUp = listing.inMemory();
    for (final Held resource : held) {
      final int head = resource.session().getMostRecentRevisionNumber();
      // The session owns this reader and closes it: as long as it is open the revision is in use.
      resource.session().beginNodeReadOnlyTrx(head);
      resources.add(new PinnedResource(Pinned.capture(resource.path(), head), captureDerived(resource)));
    }
    interrupted[0] |= Thread.interrupted();
    for (final Held resource : held) {
      resource.writer().close();
    }
    pins.endStart();
    if (interrupted[0]) {
      throw new SirixIOException("The backup was interrupted while it started.");
    }
    progress.started();
  }

  private Held holdWriter(final Database<?> database, final Path path) {
    final ResourceSession<?, ?> session = database.beginResourceSession(path.getFileName().toString());
    sessions.add(session);
    // Refuse before writer creation can run marker recovery; recheck under the lock below.
    try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      reader.getStorageEngineReader().getUberPage().getFeatures().requireToolCompatible();
    }
    // The resource's JVM-global writer lock. Fails after about 5 s if another transaction holds it.
    final NodeTrx writer = session.beginNodeTrx();
    writer.getStorageEngineWriter().getUberPage().getFeatures().requireToolCompatible();
    return new Held(path, session, writer);
  }

  /**
   * Pins the hidden derived sibling of a source whose writer is held, or returns {@code null} if it
   * has none.
   *
   * <p>
   * A derived store is written by the database's own maintainer, whose writer lock stays taken for
   * its whole lifetime. Its history lock is the barrier instead: every base publication, aggregate
   * fold, summary fold and rewind holds it.
   *
   * @throws SirixIOException if maintenance does not become quiescent in time or a rewind is pending
   */
  @SuppressWarnings("java:S2142") // see start(): the caller restores the interrupt status
  private @Nullable Pinned captureDerived(final Held source) {
    final Path derivedPath = source.path().resolveSibling(source.path().getFileName() + DerivedIndexMaintainer.SUFFIX);
    if (!Files.isDirectory(derivedPath)) {
      return null;
    }
    // Opening a visible source with an existing sibling installs that sibling's maintainer.
    final DerivedIndexMaintainer.Resource maintained =
        ((AbstractResourceSession<?, ?>) source.session()).getDerivedResource();
    if (maintained == null) {
      throw new SirixIOException("The derived resource " + derivedPath.getFileName() + " could not be opened.");
    }
    final boolean quiescent;
    try {
      quiescent = maintained.tryLockHistory(DERIVED_QUIESCENCE_TIMEOUT);
    } catch (final InterruptedException interruption) {
      interrupted[0] = true;
      throw new SirixIOException(
          "Interrupted while waiting for the derived resource " + derivedPath.getFileName() + " to become quiescent.",
          interruption);
    }
    if (!quiescent) {
      throw new SirixIOException("The derived resource " + derivedPath.getFileName()
          + " is still being built: its maintenance did not become quiescent within "
          + BackupManager.DERIVED_QUIESCENCE_SECONDS + "s, and copying it now would make the backup partial. "
          + "Retry the backup once its temporal-aggregate maintenance has caught up.");
    }
    try {
      if (maintained.hasPendingTruncate()) {
        throw new SirixIOException("The derived resource " + derivedPath.getFileName()
            + " has a pending history rewind. Retry the backup once its temporal-aggregate maintenance has caught up.");
      }
      try (final StorageEngineReader reader = maintained.openSummaryReader()) {
        return Pinned.capture(derivedPath, reader.getRevisionNumber());
      }
    } finally {
      maintained.unlockHistory();
    }
  }

  /** Closes this backup's sessions and then releases its pins, whatever closing them reports. */
  @Override
  @SuppressWarnings("java:S1181")
  public void close() {
    interrupted[0] |= Thread.interrupted(); // an interrupted thread cannot close them
    Throwable failure = null;
    for (final ResourceSession<?, ?> session : sessions.reversed()) {
      try {
        session.close();
      } catch (final RuntimeException | Error next) {
        failure = ShardedPageCache.retainCleanupFailure(failure, next);
      }
    }
    pins.close();
    ShardedPageCache.rethrowCleanupFailure(failure);
  }
}
