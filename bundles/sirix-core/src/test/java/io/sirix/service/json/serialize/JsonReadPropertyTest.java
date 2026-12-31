package io.sirix.service.json.serialize;

import io.sirix.service.json.serialize.JsonReadArbitraries.Case;
import io.sirix.service.json.serialize.JsonReadModel.Read;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/** REST-224 over random documents and random reads of them, in character and in byte output. */
@Verifies("REST-224")
final class JsonReadPropertyTest {

  @Property(tries = 150)
  void everyReadAnswersTheStoredDocument(@ForAll("cases") final Case generated, @ForAll final boolean bytes)
      throws IOException {
    final Path directory = Files.createTempDirectory("json-read");
    try (final var stored = new JsonReadFixture(directory.resolve("db"), generated.document())) {
      final var model = new JsonReadModel(generated.document());
      for (final Read read : generated.reads()) {
        model.check(read, stored.answer(read, bytes, 1));
      }
    } finally {
      Files.deleteIfExists(directory);
    }
  }

  @Provide
  Arbitrary<Case> cases() {
    return JsonReadArbitraries.cases();
  }
}
