/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import org.jspecify.annotations.Nullable;

/**
 * JSON as RFC 8259 says it, with the limits of TXN-922: one method for each rule of the grammar,
 * for texts that fit on a screen. Shares nothing with the code it is compared with.
 */
public final class Rfc8259 {
  private static final int MAX_DEPTH = 255;
  private static final int MAX_NUMBER = 1023;

  private static final class Refused extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  private final String text;
  private final StringBuilder out = new StringBuilder();
  private int at;
  private int depth;

  private Rfc8259(final String text) {
    this.text = text;
  }

  /** The document in one fixed notation, or {@code null} if the bytes are none. */
  public static @Nullable String read(final byte[] bytes) {
    final String text;
    try {
      text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
    } catch (final CharacterCodingException _) {
      return null;
    }
    final Rfc8259 reader = new Rfc8259(text.startsWith("\ufeff")
        ? text.substring(1)
        : text);
    try {
      reader.blanks();
      if (reader.peek() != '[' && reader.peek() != '{') {
        return null;
      }
      reader.value();
      reader.blanks();
      return reader.at == reader.text.length()
          ? reader.out.toString()
          : null;
    } catch (final Refused | NumberFormatException _) {
      return null; // or an exponent that no stored number has
    }
  }

  private void value() {
    switch (peek()) {
      case '{' -> object();
      case '[' -> array();
      case '"' -> appendText(out, string());
      case 't' -> literal("true");
      case 'f' -> literal("false");
      case 'n' -> literal("null");
      default -> number();
    }
  }

  private void object() {
    open('{');
    if (peek() != '}') {
      while (true) {
        appendText(out, string());
        blanks();
        take(':');
        out.append(':');
        blanks();
        value();
        blanks();
        if (peek() != ',') {
          break;
        }
        take(',');
        out.append(',');
        blanks();
      }
    }
    close('}');
  }

  private void array() {
    open('[');
    if (peek() != ']') {
      while (true) {
        value();
        blanks();
        if (peek() != ',') {
          break;
        }
        take(',');
        out.append(',');
        blanks();
      }
    }
    close(']');
  }

  private void open(final char bracket) {
    take(bracket);
    if (++depth > MAX_DEPTH) {
      throw new Refused();
    }
    out.append(bracket);
    blanks();
  }

  private void close(final char bracket) {
    take(bracket);
    depth--;
    out.append(bracket);
  }

  private void literal(final String word) {
    for (int i = 0; i < word.length(); i++) {
      take(word.charAt(i));
    }
    out.append(word);
  }

  private void number() {
    final int start = at;
    if (peek() == '-') {
      at++;
    }
    if (peek() == '0') {
      at++;
    } else {
      digits();
    }
    if (peek() == '.') {
      at++;
      digits();
    }
    if (peek() == 'e' || peek() == 'E') {
      at++;
      if (peek() == '+' || peek() == '-') {
        at++;
      }
      digits();
    }
    if (at - start > MAX_NUMBER) {
      throw new Refused();
    }
    appendNumber(out, new BigDecimal(text.substring(start, at)));
  }

  private void digits() {
    if (peek() < '0' || peek() > '9') {
      throw new Refused();
    }
    while (peek() >= '0' && peek() <= '9') {
      at++;
    }
  }

  private String string() {
    take('"');
    final StringBuilder value = new StringBuilder();
    while (peek() != '"') {
      final char c = next();
      if (c < ' ') {
        throw new Refused();
      }
      value.append(c == '\\'
          ? escaped()
          : c);
    }
    take('"');
    // UTF-8 has no form for half a surrogate pair (TXN-921).
    for (int i = 0; i < value.length(); i++) {
      final char c = value.charAt(i);
      if (Character.isHighSurrogate(c) && i + 1 < value.length() && Character.isLowSurrogate(value.charAt(i + 1))) {
        i++;
      } else if (Character.isSurrogate(c)) {
        throw new Refused();
      }
    }
    return value.toString();
  }

  private char escaped() {
    return switch (next()) {
      case '"' -> '"';
      case '\\' -> '\\';
      case '/' -> '/';
      case 'b' -> '\b';
      case 'f' -> '\f';
      case 'n' -> '\n';
      case 'r' -> '\r';
      case 't' -> '\t';
      case 'u' -> {
        int code = 0;
        for (int i = 0; i < 4; i++) {
          final int digit = "0123456789abcdef".indexOf(Character.toLowerCase(next()));
          if (digit < 0) {
            throw new Refused();
          }
          code = code * 16 + digit;
        }
        yield (char) code;
      }
      default -> throw new Refused();
    };
  }

  private void blanks() {
    while (peek() == ' ' || peek() == '\t' || peek() == '\n' || peek() == '\r') {
      at++;
    }
  }

  /** The next character; U+FFFF, which no rule has outside of a string, at the end. */
  private char peek() {
    return at < text.length()
        ? text.charAt(at)
        : '\uffff';
  }

  private char next() {
    if (at == text.length()) {
      throw new Refused();
    }
    return text.charAt(at++);
  }

  private void take(final char c) {
    if (next() != c) {
      throw new Refused();
    }
  }

  static void appendText(final StringBuilder out, final String text) {
    out.append('"').append(text.replace("\\", "\\\\").replace("\"", "\\\"")).append('"');
  }

  /** One text for one number, whatever its notation; the scale of zero says nothing. */
  static void appendNumber(final StringBuilder out, final BigDecimal number) {
    final BigDecimal same = number.signum() == 0
        ? BigDecimal.ZERO
        : number.stripTrailingZeros();
    out.append(same.unscaledValue()).append('E').append(-(long) same.scale());
  }
}
