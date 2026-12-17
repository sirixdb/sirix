package io.sirix.service.json.serialize;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class JsonRevisionMetadataTest {
  @ParameterizedTest
  @CsvSource({"-2147483648,-2147483648", "-12,-12", "-2,-2", "-1,-1", "0,0", "1,1", "9,9", "10,10", "11,11", "-10,-10",
      "2147483647,2147483647"})
  void signedDecimalTextIsExactForCharactersAndUtf8(final int value, final String expected) throws Exception {
    final var characters = new StringBuilder();
    JsonRevisionMetadata.write(characters, value);
    assertEquals(expected, characters.toString());
    final var bytes = new ByteArrayOutputStream();
    try (final var writer = new OutputStreamWriter(bytes, StandardCharsets.UTF_8)) {
      JsonRevisionMetadata.write(writer, value);
    }
    assertEquals(expected, bytes.toString(StandardCharsets.UTF_8));
  }
}
