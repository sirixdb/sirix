package io.sirix.format.corpus;

import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * FMT-407: the file with the expected contents gives back exactly the contents it was written from.
 * The model is the plain list of lists.
 */
@Verifies("FMT-407")
final class ExpectedContentsPropertyTest {

  /**
   * Few distinct pieces, so that runs of equal and of successive pieces and their borders are common.
   */
  @Provide
  Arbitrary<List<List<String>>> contents() {
    final Arbitrary<String> piece =
        Arbitraries.oneOf(Arbitraries.integers().between(0, 6).map(number -> "piece " + number),
            Arbitraries.strings().withChars(' ', '-', '*', '0', '1', '\u00e4', '\u2028').ofMaxLength(3));
    return piece.list().ofMaxSize(12).list().ofMaxSize(6);
  }

  @Property(tries = 500, seed = "1622")
  void whatIsWrittenIsRead(@ForAll("contents") final List<List<String>> contents) throws IOException {
    final Path file = Files.createTempFile("expected", ".txt");
    try {
      ExpectedContents.write(file, contents);
      assertEquals(contents, ExpectedContents.read(file));
    } finally {
      Files.delete(file);
    }
  }

  @Property(tries = 20, seed = "1622")
  void aPieceWithALineBreakIsRefused(@ForAll final boolean carriageReturn) throws IOException {
    final Path file = Files.createTempFile("expected", ".txt");
    try {
      final String piece = carriageReturn
          ? "a\rb"
          : "a\nb";
      assertThrows(IllegalArgumentException.class, () -> ExpectedContents.write(file, List.of(List.of(piece))));
    } finally {
      Files.delete(file);
    }
  }
}
