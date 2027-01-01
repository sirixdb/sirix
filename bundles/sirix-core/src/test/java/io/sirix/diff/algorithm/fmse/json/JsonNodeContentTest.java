package io.sirix.diff.algorithm.fmse.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * What the import knows of a single JSON node (JAPI-309): kind and name, value, letters and words.
 */
@Verifies("JAPI-309")
final class JsonNodeContentTest {

  /** Kind and name, and the value. */
  private record Known(long label, long content) {
  }

  @TempDir
  private Path directory;

  /** Visits the elements of an array, or for an element that is an object its only member. */
  private void visit(final List<String> elements, final Consumer<JsonNodeReadOnlyTrx> visitor) {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").build());
      try (final var session = database.beginResourceSession("resource"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[" + String.join(",", elements) + "]"));
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        for (boolean more = writer.moveToFirstChild(); more; more = writer.moveToRightSibling()) {
          final long element = writer.getNodeKey();
          if (writer.isObject() && writer.hasFirstChild()) {
            writer.moveToFirstChild();
          }
          visitor.accept(writer);
          writer.moveTo(element);
        }
      }
    }
  }

  @Test
  void eachNameKindAndValueIsAnotherOne() {
    final List<String> elements = List.of("{\"a\":1}", "{\"b\":1}", "{\"a\":2}", "{\"a\":\"1\"}", "{\"b\":\"1\"}",
        "{\"a\":true}", "{\"a\":false}", "{\"a\":null}", "{\"b\":null}", "{\"a\":[]}", "{\"a\":{}}", "{\"Aa\":1}",
        "{\"BB\":1}", "1", "2", "2.5", "\"1\"", "\"2\"", "\"\"", "true", "false", "null", "[]", "{}");
    final List<String> twice = new ArrayList<>(elements);
    twice.addAll(elements);
    final List<Known> known = new ArrayList<>();
    final List<JsonNodeContent> reader = new ArrayList<>();
    visit(twice, cursor -> {
      if (reader.isEmpty()) {
        reader.add(new JsonNodeContent(cursor));
      }
      final JsonNodeContent content = reader.getFirst();
      content.read();
      known.add(new Known(content.label(), content.content()));
      assertEquals(0, content.id());
    });

    final int count = elements.size();
    assertEquals(2 * count, known.size());
    assertEquals(known.subList(0, count), known.subList(count, 2 * count));
    assertEquals(count, new HashSet<>(known).size());
  }

  @Test
  void stringsAndNumbersHaveWordsAndStringsHaveLetters() {
    final List<Integer> letters = new ArrayList<>();
    final List<IntArrayList> words = new ArrayList<>();
    visit(List.of("\"a fee of 10\"", "{\"x\":\"a fee of 10\"}", "10", "{\"x\":10}", "true", "null", "[]"), cursor -> {
      final JsonNodeContent content = new JsonNodeContent(cursor);
      content.read();
      letters.add(content.letters());
      final IntArrayList found = new IntArrayList();
      content.words(cursor.getNodeKey(), found);
      words.add(found);
    });

    assertEquals(List.of(6, 6, 0, 0, 0, 0, 0), letters);
    assertEquals(4, words.getFirst().size());
    assertEquals(words.get(0), words.get(1));
    assertEquals(words.getFirst().subList(3, 4), words.get(2));
    assertEquals(words.get(2), words.get(3));
    assertFalse(words.subList(4, 7).stream().anyMatch(found -> !found.isEmpty()));
  }
}
