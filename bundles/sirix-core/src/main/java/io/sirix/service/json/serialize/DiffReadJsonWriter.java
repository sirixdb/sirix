package io.sirix.service.json.serialize;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/** Small streaming writer with reusable integer and nesting scratch. */
final class DiffReadJsonWriter {
  private static final String HEX = "0123456789abcdef";
  private final JsonOutputSink out;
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
      quote(StringValue.escape(new String(value, StandardCharsets.UTF_8)));
    }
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
