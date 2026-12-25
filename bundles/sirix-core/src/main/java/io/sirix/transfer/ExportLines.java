package io.sirix.transfer;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

import static java.util.Objects.requireNonNull;

/**
 * Writes the lines of an export (FMT-601): UTF-8 JSON without white space, a running digest and a
 * check line after at most {@link #LINES_PER_CHECK} other lines.
 */
final class ExportLines {

  static final int LINES_PER_CHECK = 4096;

  private static final int BUFFER_SIZE = 1 << 16;
  private static final byte[] HEX = "0123456789abcdef".getBytes(StandardCharsets.US_ASCII);

  private final OutputStream out;
  private final MessageDigest digest = sha256();
  private final byte[] buffer = new byte[BUFFER_SIZE];
  private int position;
  private long lines;
  private long linesSinceCheck;
  private boolean separate;

  ExportLines(final OutputStream out) {
    this.out = requireNonNull(out);
  }

  static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (final NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("Every Java platform has SHA-256", impossible);
    }
  }

  /** The digest of everything that was added, without ending it. */
  static String current(final MessageDigest digest) {
    try {
      return HexFormat.of().formatHex(((MessageDigest) digest.clone()).digest());
    } catch (final CloneNotSupportedException e) {
      throw new IllegalStateException("The SHA-256 of this Java platform cannot be copied", e);
    }
  }

  /** Begin a line whose first member is {@code kind}; its value follows. */
  ExportLines line(final String kind) throws IOException {
    if (linesSinceCheck == LINES_PER_CHECK) {
      check();
    }
    return open(kind);
  }

  private ExportLines open(final String kind) throws IOException {
    beginObject();
    return member(kind);
  }

  /** End the line. */
  void end() throws IOException {
    endObject();
    ascii('\n');
    separate = false;
    lines++;
    linesSinceCheck++;
  }

  /** Write a check line. */
  void check() throws IOException {
    seal("check");
    linesSinceCheck = 0;
  }

  /** Write the last line and hand everything to the stream, which stays open. */
  void finish() throws IOException {
    seal("end");
    flush();
    out.flush();
  }

  private void seal(final String kind) throws IOException {
    flush();
    final String sha256 = current(digest);
    open(kind).value(lines).member("sha256").value(sha256).end();
  }

  ExportLines member(final String name) throws IOException {
    value(name);
    ascii(':');
    separate = false;
    return this;
  }

  ExportLines member(final String name, final long value) throws IOException {
    return member(name).value(value);
  }

  /** A member that is left out when it has the value that absence stands for. */
  ExportLines memberUnless(final String name, final long value, final long absent) throws IOException {
    return value == absent
        ? this
        : member(name, value);
  }

  /** An object or an array is a line or the value of a member, so no comma stands before it. */
  ExportLines beginObject() throws IOException {
    ascii('{');
    separate = false;
    return this;
  }

  ExportLines endObject() throws IOException {
    ascii('}');
    separate = true;
    return this;
  }

  ExportLines beginArray() throws IOException {
    ascii('[');
    separate = false;
    return this;
  }

  ExportLines endArray() throws IOException {
    ascii(']');
    separate = true;
    return this;
  }

  ExportLines value(final long value) throws IOException {
    return literal(Long.toString(value));
  }

  ExportLines value(final boolean value) throws IOException {
    return literal(value
        ? "true"
        : "false");
  }

  /** A JSON number or literal, written as it is. */
  ExportLines literal(final String text) throws IOException {
    separate();
    for (int i = 0; i < text.length(); i++) {
      ascii(text.charAt(i));
    }
    return this;
  }

  /**
   * A JSON string. Only the characters JSON does not allow in one are escaped.
   *
   * @throws IllegalArgumentException if the text has half of a surrogate pair, which UTF-8 cannot
   *         hold
   */
  ExportLines value(final String text) throws IOException {
    separate();
    ascii('"');
    for (int i = 0; i < text.length(); i++) {
      final char c = text.charAt(i);
      if (c == '"' || c == '\\') {
        ascii('\\');
        ascii(c);
      } else if (c < 0x20) {
        control(c);
      } else if (c < 0x80) {
        ascii(c);
      } else {
        i += encoded(text, i);
      }
    }
    ascii('"');
    return this;
  }

  /** Writes the code point at an index, and returns how many characters it has beside the first. */
  private int encoded(final String text, final int index) throws IOException {
    final int codePoint = text.codePointAt(index);
    if (codePoint < 0x800) {
      put(0xC0 | codePoint >> 6);
    } else if (codePoint < 0x10000) {
      if (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE) {
        throw new IllegalArgumentException("The text has half of a surrogate pair at character " + index);
      }
      put(0xE0 | codePoint >> 12);
      put(0x80 | codePoint >> 6 & 0x3F);
    } else {
      put(0xF0 | codePoint >> 18);
      put(0x80 | codePoint >> 12 & 0x3F);
      put(0x80 | codePoint >> 6 & 0x3F);
      put(0x80 | codePoint & 0x3F);
      return 1;
    }
    put(0x80 | codePoint & 0x3F);
    return 0;
  }

  private void control(final char c) throws IOException {
    ascii('\\');
    ascii('u');
    ascii('0');
    ascii('0');
    put(HEX[c >> 4]);
    put(HEX[c & 0xF]);
  }

  private void separate() throws IOException {
    if (separate) {
      ascii(',');
    }
    separate = true;
  }

  private void ascii(final char c) throws IOException {
    put(c);
  }

  private void put(final int b) throws IOException {
    if (position == BUFFER_SIZE) {
      flush();
    }
    buffer[position++] = (byte) b;
  }

  private void flush() throws IOException {
    digest.update(buffer, 0, position);
    out.write(buffer, 0, position);
    position = 0;
  }
}
