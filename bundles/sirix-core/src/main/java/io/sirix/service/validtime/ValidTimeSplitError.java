package io.sirix.service.validtime;

/**
 * Why a valid-time split was refused. The names are the codes that queries and REST report as well
 * (VTP-603).
 */
public enum ValidTimeSplitError {
  /** The portion is empty or reversed. */
  VTP0001,
  /** An end of the portion is not a valid instant. */
  VTP0002,
  /** A selected record has an invalid or duplicate bound, or no finite bound. */
  VTP0003,
  /** A selected node is not a splittable record, or contains another selected one. */
  VTP0004,
  /** The resource has no valid-time paths. */
  VTP0005,
  /** The patch is malformed or names a bound. */
  VTP0006,
  /** The patch does not apply to an affected record, or a {@code test} failed. */
  VTP0007,
  /** The writer has pending changes, a second split, or a split mixed with updates. */
  VTP0008
}
