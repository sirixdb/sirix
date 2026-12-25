package io.sirix.backup;

/**
 * The steps of one running backup, called on the backup's own thread. Tests use it to place
 * creates, commits, drops and further backups at an exact step (TXN-614); a throwing step fails the
 * backup.
 */
interface BackupProgress {

  /** Reports nothing. */
  BackupProgress NONE = new BackupProgress() {};

  /** The backup has listed and pinned resources whose writers it does not hold yet. */
  default void selected() {
    // Nothing to report by default.
  }

  /**
   * The start snapshot is complete and every writer lock is released again; no file is copied yet.
   */
  default void started() {
    // Nothing to report by default.
  }

  /** The backup is about to copy the visible resource {@code resourceName}. */
  default void copying(final String resourceName) {
    // Nothing to report by default.
  }

  /** The target of a backup or restore holds everything except the database settings. */
  default void completing() {
    // Nothing to report by default.
  }
}
