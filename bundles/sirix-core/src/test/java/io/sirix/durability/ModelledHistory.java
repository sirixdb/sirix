package io.sirix.durability;

import java.nio.file.Path;

/** A store written by a random history, with a model of every revision beside it. */
public interface ModelledHistory {

  /** Makes the store with its first revisions. */
  void create();

  /**
   * Opens the store, writes what leads to one more revision, or takes revisions away, and closes it.
   *
   * @return what it did, for the report of a failure
   */
  String step();

  /**
   * Another writer of the store reverted it to {@code revision} and committed that as the next one.
   */
  void revertedElsewhere(int revision);

  /** The newest revision of the model. */
  int newestRevision();

  /** This history up to {@code newest}, to be continued in a copy of the store at another place. */
  ModelledHistory continuedAt(Path copy, int newest);

  /** Opens a store after a crash, which repairs it, and says its newest revision. */
  int recoveredRevision(Path crashed);

  /**
   * Compares every revision of the store at {@code store} with the model, with empty caches.
   *
   * @param recovered whether the store went through a crash
   * @return how many answers were compared
   */
  long everyRevision(Path store, int newest, String what, boolean recovered);

  /** What the newest revision holds below its value page. */
  Phrases.Use valuePageUse();
}
