package io.sirix.transfer;

import it.unimi.dsi.fastutil.bytes.ByteArrays;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;

import static java.util.Objects.requireNonNull;

/**
 * Reads the lines of an export (FMT-601) from front to back. It accepts exactly the written form:
 * one JSON object in a line, no white space, the members in their order. Check lines are verified
 * and skipped. Every refusal names its place.
 */
final class ImportLines {

  private static final int CHUNK_SIZE = 1 << 16;
  private static final byte[] CHECK = "{\"check\":".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] END = "{\"end\":".getBytes(StandardCharsets.US_ASCII);

  private final InputStream in;
  private final MessageDigest digest = ExportLines.sha256();
  private final CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
                                                               .onMalformedInput(CodingErrorAction.REPORT)
                                                               .onUnmappableCharacter(CodingErrorAction.REPORT);
  private final StringBuilder text = new StringBuilder();
  private final byte[] chunk = new byte[CHUNK_SIZE];
  private int chunkPosition;
  private int chunkEnd;

  private byte[] line = new byte[1024];
  private int lineLength;
  private int position;
  private boolean first;
  private String kind = "";

  private long lineNumber;
  private long lineOffset;
  private long nextOffset;
  private long checkedLine;
  private long checkedOffset;
  private long placeLine;
  private long placeOffset;
  private boolean afterCheck;
  private String place = "";

  ImportLines(final InputStream in) {
    this.in = requireNonNull(in);
  }

  /** Name what the current line and the following ones belong to in every refusal. */
  void place(final String resource, final int revision) {
    placeLine = lineNumber;
    placeOffset = lineOffset;
    place = revision < 0
        ? ", resource " + resource
        : ", resource " + resource + ", revision " + revision;
  }

  /** The first member name of the current line. */
  String kind() {
    return kind;
  }

  /** Whether the current line belongs to no revision that began before it. */
  boolean isBehindRevision() {
    return switch (kind) {
      case "revision", "resource", "end" -> true;
      default -> false;
    };
  }

  /** Whether a check line stands directly before the current line. */
  boolean isAfterCheck() {
    return afterCheck;
  }

  /** Move to the next line that is no check line, and to the value of its first member. */
  void next() throws IOException {
    afterCheck = false;
    while (true) {
      readLine();
      if (!startsWith(CHECK)) {
        break;
      }
      verify();
      afterCheck = true;
    }
    if (startsWith(END)) {
      verify();
      if (chunkPosition < chunkEnd || fill()) {
        throw refuse("The export goes on behind its end line", null);
      }
    } else {
      digest.update(line, 0, lineLength);
      if (lineNumber - checkedLine > ExportLines.LINES_PER_CHECK) {
        throw refuse("More than " + ExportLines.LINES_PER_CHECK + " lines follow each other without a check", null);
      }
    }
    position = 0;
    expect('{');
    kind = string();
    expect(':');
    first = false;
  }

  private void readLine() throws IOException {
    lineOffset = nextOffset;
    lineLength = 0;
    while (true) {
      if (chunkPosition == chunkEnd && !fill()) {
        // The line that is missing or incomplete is the one the export stops in.
        lineNumber++;
        throw range("The export is cut off: it stops at byte " + nextOffset + " without its end line");
      }
      int end = chunkPosition;
      while (end < chunkEnd && chunk[end] != '\n') {
        end++;
      }
      final boolean complete = end < chunkEnd;
      append(chunkPosition, complete
          ? end + 1
          : end);
      nextOffset += end - chunkPosition + (complete
          ? 1
          : 0);
      chunkPosition = complete
          ? end + 1
          : end;
      if (complete) {
        lineNumber++;
        return;
      }
    }
  }

  private void append(final int from, final int to) {
    final int count = to - from;
    line = ByteArrays.grow(line, Math.addExact(lineLength, count), lineLength);
    System.arraycopy(chunk, from, line, lineLength, count);
    lineLength += count;
  }

  private boolean fill() throws IOException {
    chunkPosition = 0;
    chunkEnd = Math.max(0, in.read(chunk, 0, CHUNK_SIZE));
    return chunkEnd > 0;
  }

  private boolean startsWith(final byte[] prefix) {
    return Arrays.equals(line, 0, prefix.length, prefix, 0, prefix.length);
  }

  /** The line promises a number of lines and their digest; compare both with what was read. */
  private void verify() {
    final String expected = ExportLines.current(digest);
    position = 0;
    expect('{');
    string();
    expect(':');
    first = false;
    final long lines = integer();
    required("sha256");
    final String found = string();
    endLine();
    if (lines != lineNumber - 1 || !expected.equals(found)) {
      throw range("The export is damaged: the check does not match");
    }
    digest.update(line, 0, lineLength);
    checkedLine = lineNumber;
    checkedOffset = nextOffset;
  }

  /** Move behind the name of a member that may be absent; return whether it is there. */
  boolean member(final String name) {
    final int start = position;
    final boolean wasFirst = first;
    if (line[position] == (first
        ? '"'
        : ',')) {
      if (!first) {
        position++;
      }
      if (matches(name)) {
        first = false;
        return true;
      }
    }
    position = start;
    first = wasFirst;
    return false;
  }

  /**
   * Member names need no escapes, so their bytes are compared directly. The caller goes back on a
   * mismatch.
   */
  private boolean matches(final String name) {
    if (!at('"')) {
      return false;
    }
    position++;
    if (!literal(name) || !at('"')) {
      return false;
    }
    position++;
    if (!at(':')) {
      return false;
    }
    position++;
    return true;
  }

  void required(final String name) {
    if (!member(name)) {
      throw refuseHere("Expected member \"" + name + "\"");
    }
  }

  long required(final String name, final long atLeast) {
    required(name);
    final long value = integer();
    if (value < atLeast) {
      throw refuse("Member \"" + name + "\" is " + value, null);
    }
    return value;
  }

  /** The value of a member that is left out when it has the value {@code absent}. */
  long optional(final String name, final long absent) {
    if (!member(name)) {
      return absent;
    }
    final long value = integer();
    if (value <= absent) {
      throw refuse("Member \"" + name + "\" is " + value, null);
    }
    return value;
  }

  int optionalInt(final String name, final int absent) {
    return toInt(name, optional(name, absent));
  }

  int requiredInt(final String name, final int atLeast) {
    return toInt(name, required(name, atLeast));
  }

  private int toInt(final String name, final long value) {
    if (value != (int) value) {
      throw refuse("Member \"" + name + "\" is " + value, null);
    }
    return (int) value;
  }

  void beginObject() {
    expect('{');
    first = true;
  }

  void endObject() {
    expect('}');
    first = false;
  }

  void beginArray() {
    expect('[');
    first = true;
  }

  /** Move to the next element of the array, or behind its end and return {@code false}. */
  boolean element() {
    if (at(']')) {
      position++;
      first = false;
      return false;
    }
    if (!first) {
      expect(',');
    }
    first = false;
    return true;
  }

  /** The line must end here. */
  void endLine() {
    expect('}');
    if (!at('\n')) {
      throw refuseHere("The line goes on behind its object");
    }
  }

  private void expect(final char c) {
    if (!at(c)) {
      throw refuseHere("Expected '" + c + "'");
    }
    position++;
  }

  boolean bool() {
    if (literal("true")) {
      return true;
    }
    if (literal("false")) {
      return false;
    }
    throw refuseHere("Expected true or false");
  }

  private boolean literal(final String word) {
    for (int i = 0; i < word.length(); i++) {
      if (line[position + i] != word.charAt(i)) {
        return false;
      }
    }
    position += word.length();
    return true;
  }

  boolean isString() {
    return at('"');
  }

  long integer() {
    final String number = number();
    try {
      final long value = Long.parseLong(number);
      if (value != 0 || number.length() == 1) {
        return value;
      }
    } catch (final NumberFormatException noInteger) {
      throw refuse("Expected an integer, but found " + number, noInteger);
    }
    throw refuse("Expected an integer, but found " + number, null);
  }

  /** The text of a JSON number. */
  String number() {
    final int start = position;
    if (at('-')) {
      position++;
    }
    if (at('0')) {
      position++;
    } else {
      digits();
    }
    if (at('.')) {
      position++;
      digits();
    }
    if (at('e') || at('E')) {
      position++;
      if (at('+') || at('-')) {
        position++;
      }
      digits();
    }
    return new String(line, start, position - start, StandardCharsets.US_ASCII);
  }

  /**
   * Every line ends with a line feed, and no caller moves behind one, so the position is in the line.
   */
  private boolean at(final char c) {
    return line[position] == c;
  }

  private void digits() {
    final int start = position;
    while (line[position] >= '0' && line[position] <= '9') {
      position++;
    }
    if (position == start) {
      throw refuseHere("Expected a digit");
    }
  }

  String string() {
    expect('"');
    text.setLength(0);
    int start = position;
    while (true) {
      final byte b = line[position];
      if (b == '"') {
        decode(start, position);
        position++;
        break;
      }
      if (b >= 0 && b < 0x20) {
        throw refuseHere("A string does not end, or holds a control character,");
      }
      position++;
      if (b == '\\') {
        decode(start, position - 1);
        escape();
        start = position;
      }
    }
    final String value = text.toString();
    requireWholeCharacters(value);
    return value;
  }

  private void requireWholeCharacters(final String value) {
    for (int i = 0; i < value.length(); i++) {
      if (Character.isSurrogate(value.charAt(i))) {
        if (Character.charCount(value.codePointAt(i)) == 1) {
          throw refuse("A string holds half of a surrogate pair", null);
        }
        i++;
      }
    }
  }

  private void decode(final int from, final int to) {
    try {
      text.append(decoder.decode(ByteBuffer.wrap(line, from, to - from)));
    } catch (final CharacterCodingException e) {
      throw refuse("A string is no UTF-8", e);
    }
  }

  private void escape() {
    final char c = (char) line[position++];
    switch (c) {
      case '"', '\\', '/' -> text.append(c);
      case 'b' -> text.append('\b');
      case 'f' -> text.append('\f');
      case 'n' -> text.append('\n');
      case 'r' -> text.append('\r');
      case 't' -> text.append('\t');
      case 'u' -> {
        int value = 0;
        for (int i = 0; i < 4; i++) {
          final int digit = Character.digit(line[position], 16);
          if (digit < 0) {
            throw refuse("A string holds an incomplete escape", null);
          }
          value = value << 4 | digit;
          position++;
        }
        text.append((char) value);
      }
      default -> throw refuse("A string holds an unknown escape", null);
    }
  }

  /** A refusal of the character the reader stands at. */
  private ExportRefusedException refuseHere(final String reason) {
    return refuse(reason + " at character " + (position + 1), null);
  }

  /** A refusal of the current line. */
  ExportRefusedException refuse(final String reason, final @Nullable Throwable cause) {
    return new ExportRefusedException(
        reason + " (line " + lineNumber + ", bytes " + lineOffset + " to " + (nextOffset - 1) + place + ")", lineNumber,
        lineNumber, cause);
  }

  /** A refusal of everything behind the last check that matched. */
  private ExportRefusedException range(final String reason) {
    return lines(reason, checkedLine + 1, lineNumber, checkedOffset, Math.max(checkedOffset, nextOffset - 1), null);
  }

  /** A refusal of the revision that was named last, as far as it was read. */
  ExportRefusedException refuseRevision(final String reason, final @Nullable Throwable cause) {
    return isBehindRevision()
        ? lines(reason, placeLine, lineNumber - 1, placeOffset, lineOffset - 1, cause)
        : lines(reason, placeLine, lineNumber, placeOffset, nextOffset - 1, cause);
  }

  private ExportRefusedException lines(final String reason, final long firstLine, final long lastLine,
      final long firstByte, final long lastByte, final @Nullable Throwable cause) {
    return new ExportRefusedException(
        reason + " (lines " + firstLine + " to " + lastLine + ", bytes " + firstByte + " to " + lastByte + place + ")",
        firstLine, lastLine, cause);
  }
}
