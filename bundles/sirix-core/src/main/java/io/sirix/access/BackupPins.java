package io.sirix.access;

import io.sirix.api.Database;
import io.sirix.exception.SirixUsageException;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * The resources one running backup pins (TXN-614). Internal to the backup: each run owns one
 * instance, and closing it releases that run's pins and no other's.
 *
 * <p>
 * Used by one thread, the backup's.
 */
public final class BackupPins implements AutoCloseable {

  /**
   * One listing of the database's visible resources.
   *
   * @param added the persistent resources this listing pinned for the first time
   * @param inMemory names of the IN_MEMORY resources, which a backup never pins (TXN-615)
   */
  public record Listing(List<Path> added, List<String> inMemory) {
    public Listing {
      added = List.copyOf(added);
      inMemory = List.copyOf(inMemory);
    }
  }

  private final LocalDatabase<?, ?> database;
  private final Set<String> pinned = new HashSet<>();
  private boolean starting;

  private BackupPins(final LocalDatabase<?, ?> database) {
    this.database = database;
  }

  /**
   * Begins the start of one backup of {@code database}, waiting for the start of another one to
   * finish.
   *
   * @throws InterruptedException if interrupted while waiting; nothing is held then
   */
  public static BackupPins beginStart(final Database<?> database) throws InterruptedException {
    if (!(requireNonNull(database, "database") instanceof final DatabaseHandle<?> handle)) {
      throw new SirixUsageException("A backup needs a database handle opened through Databases");
    }
    final BackupPins pins = new BackupPins(handle.localDatabase());
    pins.database.backupPins().startLock().lockInterruptibly();
    pins.starting = true;
    return pins;
  }

  /**
   * Lists the visible resources and pins every persistent one this backup does not hold yet, as one
   * step with respect to creating and dropping resources.
   */
  public Listing pinCurrentResources() {
    return database.pinPersistentResources(this);
  }

  /** Pins {@code name}; {@code false} if this backup already holds it. */
  boolean pin(final String name) {
    if (pinned.contains(name)) {
      return false;
    }
    database.backupPins().pin(name);
    pinned.add(name);
    return true;
  }

  /** The start instant has passed: lets the next backup start. The pins stay. */
  public void endStart() {
    if (starting) {
      starting = false;
      database.backupPins().startLock().unlock();
    }
  }

  /** Releases this backup's pins; closing again releases nothing more. */
  @Override
  public void close() {
    database.backupPins().unpin(pinned);
    pinned.clear();
    endStart();
  }
}
