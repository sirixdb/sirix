package io.sirix.service.json.serialize;

import java.io.IOException;

/** REST-222. Stream decimal digits to both character and UTF-8 sinks without per-node strings. */
final class JsonRevisionMetadata {
  private JsonRevisionMetadata() {}

  static void write(final Appendable out, final int revision) throws IOException {
    if (revision < 0) {
      out.append('-');
    }
    digits(out, revision < 0
        ? -(long) revision
        : revision);
  }

  private static void digits(final Appendable out, final long value) throws IOException {
    if (value >= 10) {
      digits(out, value / 10);
    }
    out.append((char) ('0' + value % 10));
  }
}
