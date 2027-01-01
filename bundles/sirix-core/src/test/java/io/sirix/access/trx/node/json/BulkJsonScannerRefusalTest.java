/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** TXN-922: what is no JSON is refused with the reason, wherever the token lies in the buffers. */
@Verifies("TXN-922")
final class BulkJsonScannerRefusalTest {

  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      {"a":1 []} | [
      [[] {}]    | {
      {{}}       | {
      {[]}       | [
      [1}        | }
      {"a":1]    | ]
      {"a":}     | }
      [1,]       | ]
      [1 2]      | 2
      [1]]       | ]
      """)
  @DisplayName("the message names the character that may not be there")
  void theCharacterIsNamed(final String text, final char character) {
    assertEquals("unexpected character '" + character + "' in JSON input",
        assertThrows(IOException.class, () -> scan(text)).getMessage());
  }

  @Test
  @DisplayName("a number is read and a damaged one refused, whatever its length and whatever was read before")
  void aNumberOfEachLength() throws IOException {
    for (int digits = 1; digits <= 600; digits++) {
      final String number = "7".repeat(digits);
      for (final String valid : new String[] {number, "-" + number, number + ".5", number + "e1", number + "E-1"}) {
        // The number in front leaves a point, an exponent or a sign behind in the buffer of the token.
        scan("[" + valid + "]");
        scan("[" + number + ".5," + valid + "," + number + "e+1," + valid + "]");
      }
      for (final String damaged : new String[] {"-", "-.5", "-e1", number + ".", number + ".e1", number + "e",
          number + "e+", "0" + number, number + "-"}) {
        assertThrows(IOException.class, () -> scan("[" + damaged + "]"), damaged);
        assertThrows(IOException.class, () -> scan("[" + number + "e+1," + number + ".5," + damaged + "]"), damaged);
      }
    }
  }

  @Test
  @DisplayName("a text has every character from the blank on, and no control character")
  void theCharactersOfAText() throws IOException {
    for (char c = 0; c < 0x100; c++) {
      if (c == '"' || c == '\\') {
        continue;
      }
      final String text = "a" + c + "b";
      if (c < ' ') {
        assertThrows(IOException.class, () -> new BulkJsonScanner(new StringReader("\"" + text + "\"")).next());
      } else {
        final BulkJsonScanner scanner = new BulkJsonScanner(new StringReader("[\"" + text + "\"]"));
        scanner.next();
        assertEquals(BulkJsonScanner.EVENT_STRING, scanner.next());
        assertEquals(text, new String(scanner.stringUtf8(), 0, scanner.stringUtf8Length(), StandardCharsets.UTF_8));
      }
    }
  }

  private static void scan(final String text) throws IOException {
    final BulkJsonScanner scanner = new BulkJsonScanner(new StringReader(text), 16);
    while (scanner.next() != BulkJsonScanner.EVENT_END_DOCUMENT) {
      // Only whether it ends counts.
    }
  }
}
