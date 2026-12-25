package io.sirix.service.json.serialize;

/**
 * What a diff read may still spend on page evidence, in record reads (REST-309 clause 9). Finding
 * and resolving the changes draw on one amount.
 */
final class DiffReadAllowance {
  private long left;

  DiffReadAllowance(final long reads) {
    left = reads;
  }

  static DiffReadAllowance unlimited() {
    return new DiffReadAllowance(Long.MAX_VALUE);
  }

  /** Returns {@code false} when the reads do not fit; the evidence is then given up. */
  boolean spend(final long reads) {
    left -= reads;
    return left >= 0;
  }
}
