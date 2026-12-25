/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.api;

/**
 * What became of a commit, as {@link ResourceSession#resolveCommitOutcome} reports it.
 * {@code spec: TXN-705}
 */
public enum CommitOutcome {

  /** The revision exists completely, with the commit timestamp that was asked about. */
  COMMITTED,

  /** The commit left no revision: the history does not hold that revision with that timestamp. */
  NOT_COMMITTED,

  /**
   * The outcome cannot be told yet: the resource is still fenced by the failed commit. Close the
   * database, open it again and ask once more.
   */
  UNKNOWN
}
