package io.sirix.service.json;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import com.google.gson.Strictness;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.MalformedJsonException;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.io.StringWriter;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** TXN-922: both parsers of an import take arrays and objects up to one depth. */
final class JsonTextTest {

  private static String nested(final int depth) {
    return "[".repeat(depth) + "]".repeat(depth);
  }

  private static void readWithGson(final int depth) throws IOException {
    final JsonReader reader = new JsonReader(new StringReader(nested(depth)));
    reader.setNestingLimit(100_000);
    JsonText.strict(reader);
    for (int i = 0; i < depth; i++) {
      reader.beginArray();
    }
  }

  private static void readWithJackson(final int depth) throws IOException {
    try (final JsonParser parser = JsonText.jacksonFactory().createParser(nested(depth))) {
      while (parser.nextToken() != null) {
        // The depth is checked as the tokens come.
      }
    }
  }

  @Test
  void aReaderWithAnotherLimitGetsTheLimitOfTheImport() {
    assertDoesNotThrow(() -> readWithGson(JsonText.MAX_DEPTH));
    assertThrows(MalformedJsonException.class, () -> readWithGson(JsonText.MAX_DEPTH + 1));
  }

  @Test
  void aLenientReaderBecomesStrict() {
    final JsonReader reader = new JsonReader(new StringReader("TRUE"));
    reader.setStrictness(Strictness.LENIENT);
    assertThrows(MalformedJsonException.class, () -> JsonText.strict(reader).nextBoolean());
  }

  @Test
  void theFactoryHasTheSameLimit() {
    assertDoesNotThrow(() -> readWithJackson(JsonText.MAX_DEPTH));
    assertThrows(StreamConstraintsException.class, () -> readWithJackson(JsonText.MAX_DEPTH + 1));
  }

  /**
   * Only the mark goes, and only once. A text that starts with NUL is refused later, so it has to
   * stay.
   */
  @Test
  void onlyOneByteOrderMarkIsTakenAway() throws IOException {
    for (final String text : new String[] {"", "[1]", "\0[1]", " [1]", "\uFEFF[1]"}) {
      assertEquals(text, readAll(JsonText.withoutByteOrderMark(new StringReader("\uFEFF" + text))));
      if (!text.startsWith("\uFEFF")) {
        assertEquals(text, readAll(JsonText.withoutByteOrderMark(new StringReader(text))));
      }
    }
  }

  private static String readAll(final Reader reader) throws IOException {
    final StringWriter text = new StringWriter();
    reader.transferTo(text);
    return text.toString();
  }
}
