package io.sirix.durability;

import java.nio.file.Path;

/**
 * A store that a random history writes, and beside it a model of every revision in plain Java
 * objects.
 */
public interface ModelledHistory {

  /** Creates the store and writes its first revision. */
  void create();

  /**
   * Opens the store, writes what leads to one more revision, or takes revisions away, and closes it.
   *
   * @return what it did, for the report of a failure
   */
  String step();

  int newestRevision();

  /** This history up to {@code newest}, to be continued in a copy of the store at another place. */
  ModelledHistory continuedAt(Path copy, int newest);

  /**
   * Opens the store after a crash, which repairs it, and lets the derived indexes catch up.
   *
   * @return its newest revision
   */
  int recoveredRevision();

  /**
   * Opens the store with empty caches and compares every revision with the model.
   *
   * @param when what was done last, for the report of a failure
   * @param recovered whether the store was repaired after a crash
   * @return how many values and index answers were compared
   */
  long everyRevision(String when, boolean recovered);
}
