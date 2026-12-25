package io.sirix.budget;

import io.sirix.api.json.JsonResourceSession;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The full comparison as an oracle for the computed diff read. A child range declines page evidence
 * (REST-309 clause 6). Over all children of the root value it answers the whole read, plus the
 * range it echoes.
 */
public final class DiffReadFullComparison {
  private DiffReadFullComparison() {}

  /** The first and the last child of a node that only has children of the new side at its ends. */
  public static long[] bounds(final JsonResourceSession session, final int newRevision, final long parent) {
    try (var reader = session.beginNodeReadOnlyTrx(newRevision)) {
      assertTrue(reader.moveTo(parent));
      return new long[] {reader.getFirstChildKey(), reader.getLastChildKey()};
    }
  }

  /** The body of such a range without the echoed range, byte for byte the body of the whole read. */
  public static String withoutRange(final String body) {
    final String whole = body.replaceFirst("\"childRange\":\\{[^}]*\\},", "");
    assertTrue(whole.length() < body.length(), "the range is echoed");
    return whole;
  }
}
