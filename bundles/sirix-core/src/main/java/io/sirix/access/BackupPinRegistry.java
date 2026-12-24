package io.sirix.access;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The resources running backups hold in one open database (TXN-614): dropping one is refused while
 * at least one backup pins it.
 *
 * <p>
 * Its monitor is a leaf: it is held for a map access only and no other lock is taken under it, so a
 * drop learns its refusal without waiting for the database or for a backup.
 */
final class BackupPinRegistry {

  /** Number of running backups that pin a resource, by name; a name without a pin is absent. */
  private final Map<String, Integer> pins = new HashMap<>();

  /** Held by a backup from its first pin to its start instant, so two starts never overlap. */
  private final ReentrantLock startLock = new ReentrantLock();

  private boolean removingDatabase;

  ReentrantLock startLock() {
    return startLock;
  }

  /** Adds one pin on {@code name}. */
  synchronized void pin(final String name) {
    if (removingDatabase) {
      throw new IllegalStateException("The database is being removed: resource '" + name + "' cannot be backed up.");
    }
    pins.merge(name, 1, Integer::sum);
  }

  /** Takes back one pin on each of {@code names}; pins of other backups stay. */
  synchronized void unpin(final Set<String> names) {
    for (final String name : names) {
      pins.computeIfPresent(name, (ignored, count) -> count == 1
          ? null
          : Integer.valueOf(count - 1));
    }
  }

  synchronized boolean isPinned(final String name) {
    return pins.containsKey(name);
  }

  /** Refuses {@code operation}, which would destroy the resource, while a backup pins it. */
  void requireNotPinned(final String name) {
    if (isPinned(name)) {
      throw new IllegalStateException(refusal(name));
    }
  }

  static String refusal(final String name) {
    return "Resource '" + name + "' cannot be dropped: backup in progress. Retry once the backup has finished.";
  }

  /** Refuses the removal of the whole database while a backup pins any of its resources. */
  synchronized void requireNoPins(final Object database) {
    if (!pins.isEmpty()) {
      throw new IllegalStateException(
          "Database " + database + " cannot be removed: backup in progress. " + "Retry once the backup has finished.");
    }
  }

  /**
   * As {@link #requireNoPins}, and from here until {@link #endDatabaseRemoval} no backup can pin
   * anything, so none can start between this check and the removal.
   */
  synchronized void beginDatabaseRemoval(final Object database) {
    requireNoPins(database);
    removingDatabase = true;
  }

  synchronized void endDatabaseRemoval() {
    removingDatabase = false;
  }
}
