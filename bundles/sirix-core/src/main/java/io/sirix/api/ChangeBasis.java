package io.sirix.api;

/**
 * How a change that was evaluated on one revision relates to what a writer holds
 * ({@code spec: QRY-814}). {@link NodeTrx#basisFor(int, boolean)} answers it.
 */
public enum ChangeBasis {

  /** The writer holds the content the change was evaluated on, with its own changes since. */
  CONTINUES,

  /** The change asked for another revision and the writer holds no change: it has to revert first. */
  REVERTS,

  /** Another writer has committed since the change was evaluated, and no revision was asked for. */
  OVERTAKEN,

  /** The writer holds uncommitted changes that start from another revision. */
  MIXED
}
