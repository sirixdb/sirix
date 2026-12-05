package io.sirix.service.json.serialize;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/** Small streaming writer with reusable integer and nesting scratch. */
final class DiffReadJsonWriter {
  private static final String HEX = "0123456789abcdef";
  private static final String UNICODE_HEX = "0123456789ABCDEF";
  private final JsonOutputSink.Utf8OutputSink out;
  private final boolean pretty;
  private final char[] digits = new char[20];
  private boolean[] first = new boolean[32];
  private int depth;
  private boolean named;

  DiffReadJsonWriter(final OutputStream output, final boolean pretty) {
    out = new JsonOutputSink.Utf8OutputSink(output, JsonOutputSink.MAX_CAPACITY);
    this.pretty = pretty;
  }

  void object() throws IOException {
    beforeValue();
    push('{');
  }

  void endObject() throws IOException {
    pop('}');
  }

  void array() throws IOException {
    beforeValue();
    push('[');
  }

  void endArray() throws IOException {
    pop(']');
  }

  void name(final String field) throws IOException {
    item();
    quote(field);
    out.ascii(':');
    if (pretty) {
      out.ascii(' ');
    }
    named = true;
  }

  void field(final String field, final long value) throws IOException {
    name(field);
    number(value);
  }

  void field(final String field, final boolean value) throws IOException {
    name(field);
    literal(value
        ? "true"
        : "false");
  }

  void field(final String field, final String value) throws IOException {
    name(field);
    string(value);
  }

  void string(final String value) throws IOException {
    beforeValue();
    quote(StringValue.escape(value));
  }

  void string(final byte[] value) throws IOException {
    beforeValue();
    if (!out.tryEmitQuoted(value)) {
      // API-produced UTF-8 is well formed. Keep the plain read's replacement
      // behavior for malformed input on the cold fallback, but do not build
      // decoded/escaped Strings for legitimate values.
      if (wellFormedUtf8(value)) {
        quotedEscapedUtf8(value);
      } else {
        quote(StringValue.escape(new String(value, StandardCharsets.UTF_8)));
      }
    }
  }

  private void quotedEscapedUtf8(final byte[] value) throws IOException {
    out.ascii('"');
    int start = 0;
    for (int i = 0; i < value.length; i++) {
      final int lead = value[i] & 0xff;
      final int point;
      final int width;
      if (lead < 0x20 || lead == '"' || lead == '\\' || lead == '/') {
        point = lead;
        width = 1;
      } else if (lead == 0xc2 && (value[i + 1] & 0xff) <= 0x9f) {
        point = value[i + 1] & 0xff;
        width = 2;
      } else if (lead == 0xe2 && (value[i + 1] & 0xff) <= 0x83) {
        point = 0x2000 | ((value[i + 1] & 0x3f) << 6) | (value[i + 2] & 0x3f);
        width = 3;
      } else {
        continue;
      }
      out.utf8(value, start, i - start);
      escaped(point);
      i += width - 1;
      start = i + 1;
    }
    out.utf8(value, start, value.length - start);
    out.ascii('"');
  }

  /** Match StringValue.escape's exact JSON wire spelling, not just its decoded value. */
  private void escaped(final int point) throws IOException {
    out.ascii('\\');
    switch (point) {
      case '"', '\\', '/' -> out.ascii((char) point);
      case 8 -> out.ascii('b');
      case 12 -> out.ascii('f');
      case 10 -> out.ascii('n');
      case 13 -> out.ascii('r');
      case 9 -> out.ascii('t');
      default -> {
        out.ascii('u');
        for (int shift = 12; shift >= 0; shift -= 4) {
          out.ascii(UNICODE_HEX.charAt((point >>> shift) & 15));
        }
      }
    }
  }

  private static boolean wellFormedUtf8(final byte[] value) {
    for (int i = 0; i < value.length;) {
      final int lead = value[i++] & 0xff;
      if (lead < 0x80) {
        continue;
      }
      final int remaining;
      if (lead >= 0xc2 && lead <= 0xdf) {
        remaining = 1;
      } else if (lead >= 0xe0 && lead <= 0xef) {
        remaining = 2;
      } else if (lead >= 0xf0 && lead <= 0xf4) {
        remaining = 3;
      } else {
        return false;
      }
      if (remaining > value.length - i) {
        return false;
      }
      final int second = value[i] & 0xff;
      if ((lead == 0xe0 && second < 0xa0) || (lead == 0xed && second > 0x9f) || (lead == 0xf0 && second < 0x90)
          || (lead == 0xf4 && second > 0x8f)) {
        return false;
      }
      for (int j = 0; j < remaining; j++) {
        if ((value[i++] & 0xc0) != 0x80) {
          return false;
        }
      }
    }
    return true;
  }

  void number(final long value) throws IOException {
    beforeValue();
    // Keep the accumulator negative so Long.MIN_VALUE needs no special case.
    long remaining = value < 0
        ? value
        : -value;
    int pos = digits.length;
    do {
      digits[--pos] = (char) ('0' - remaining % 10);
      remaining /= 10;
    } while (remaining != 0);
    if (value < 0) {
      digits[--pos] = '-';
    }
    while (pos < digits.length) {
      out.ascii(digits[pos++]);
    }
  }

  void number(final Number value) throws IOException {
    if (value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte) {
      number(value.longValue());
    } else {
      literal(value.toString());
    }
  }

  void hash(final long value) throws IOException {
    beforeValue();
    out.ascii('"');
    for (int shift = 60; shift >= 0; shift -= 4) {
      out.ascii(HEX.charAt((int) (value >>> shift) & 15));
    }
    out.ascii('"');
  }

  void literal(final String value) throws IOException {
    beforeValue();
    out.text(value);
  }

  void flush() throws IOException {
    out.flush();
  }

  private void quote(final String value) throws IOException {
    out.ascii('"');
    out.text(value);
    out.ascii('"');
  }

  private void push(final char opening) throws IOException {
    out.ascii(opening);
    if (depth == first.length) {
      first = Arrays.copyOf(first, depth << 1);
    }
    first[depth++] = true;
  }

  private void pop(final char closing) throws IOException {
    if (!first[--depth]) {
      indent();
    }
    out.ascii(closing);
  }

  private void beforeValue() throws IOException {
    if (named) {
      named = false;
    } else if (depth > 0) {
      item();
    }
  }

  private void item() throws IOException {
    if (!first[depth - 1]) {
      out.ascii(',');
    }
    first[depth - 1] = false;
    indent();
  }

  private void indent() throws IOException {
    if (pretty) {
      out.ascii('\n');
      for (int i = 0; i < depth; i++) {
        out.text("  ");
      }
    }
  }
}
