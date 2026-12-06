package io.sirix.service.json.serialize;

import com.google.gson.JsonParser;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * REST-303/305: exact ordinary-read wire spelling, independently of allocation JVM restrictions.
 */
final class DiffReadWireTest {
  @Test
  void diffStringsUseThePlainReadEscapingContract() throws IOException {
    final String[] values = {"", " ", "plain", "a\"b\\c/d\b\f\n\r\t\u0000\u001F", "\u007F\u0080\u009F\u00A0\u00BF",
        "\u2000\u2030\u20FF\u2100\u2FFF", "é€中😀/\u2028", "plain".repeat(32), "é€中😀".repeat(32)};
    final var output = new ByteArrayOutputStream();
    final var writer = new DiffReadJsonWriter(output, false);
    final var expected = new StringBuilder("[");
    writer.array();
    for (int i = 0; i < values.length; i++) {
      if (i != 0) {
        expected.append(',');
      }
      expected.append('"').append(StringValue.escape(values[i])).append('"');
      writer.string(values[i].getBytes(StandardCharsets.UTF_8));
    }
    writer.endArray();
    writer.flush();
    final String actual = output.toString(StandardCharsets.UTF_8);
    assertEquals(expected.append(']').toString(), actual);
    final var parsed = JsonParser.parseString(actual).getAsJsonArray();
    for (int i = 0; i < values.length; i++) {
      assertEquals(values[i], parsed.get(i).getAsString());
    }
  }

  @Test
  void numericKindsPreserveTheirJsonLexicalValues() throws IOException {
    final Number[] numbers = {Long.MIN_VALUE, Long.MAX_VALUE, Integer.MIN_VALUE, 0, (short) 2, (byte) 3, 1.5, 2.5f,
        new BigInteger("9223372036854775808"), new BigDecimal("1.234567890123456789")};
    final var output = new ByteArrayOutputStream();
    final var writer = new DiffReadJsonWriter(output, false);
    writer.array();
    for (final Number number : numbers) {
      writer.number(number);
    }
    writer.endArray();
    writer.flush();
    assertEquals("[-9223372036854775808,9223372036854775807,-2147483648,0,2,3,1.5,2.5,9223372036854775808,"
        + "1.234567890123456789]", output.toString(StandardCharsets.UTF_8));
  }

  @Test
  void hashesKeepAllSixteenHexDigits() throws IOException {
    final var output = new ByteArrayOutputStream();
    final var writer = new DiffReadJsonWriter(output, false);
    writer.array();
    writer.hash(0);
    writer.hash(1);
    writer.hash(0x0123456789abcdefL);
    writer.hash(-1);
    writer.endArray();
    writer.flush();
    assertEquals("[\"0000000000000000\",\"0000000000000001\",\"0123456789abcdef\",\"ffffffffffffffff\"]",
        output.toString(StandardCharsets.UTF_8));
  }

  @Test
  void nestingBeyondTheInitialScratchPreservesSeparatorsAndPrettyIndentation() throws IOException {
    final var output = new ByteArrayOutputStream();
    final var writer = new DiffReadJsonWriter(output, false);
    for (int level = 0; level < 40; level++) {
      writer.array();
    }
    writer.number(7);
    writer.number(8);
    for (int level = 0; level < 40; level++) {
      writer.endArray();
    }
    writer.flush();
    assertEquals("[".repeat(40) + "7,8" + "]".repeat(40), output.toString(StandardCharsets.UTF_8));

    output.reset();
    final var pretty = new DiffReadJsonWriter(output, true);
    pretty.object();
    pretty.field("empty", "");
    pretty.field("ready", true);
    pretty.endObject();
    pretty.flush();
    assertEquals("{\n  \"empty\": \"\",\n  \"ready\": true\n}", output.toString(StandardCharsets.UTF_8));
  }
}
