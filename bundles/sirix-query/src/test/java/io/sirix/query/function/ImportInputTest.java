package io.sirix.query.function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.QueryException;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.sequence.ItemSequence;
import io.sirix.service.xml.shredder.XmlLoadOptions;
import io.sirix.spec.Verifies;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** A call with inline contents refuses each of them before it writes the first one (JAPI-320). */
final class ImportInputTest {

  private static final String OUTSIDE = "<!DOCTYPE a SYSTEM \"a.dtd\"><a/>";

  private static Sequence texts(final String... texts) {
    final Str[] items = new Str[texts.length];
    for (int i = 0; i < texts.length; i++) {
      items[i] = new Str(texts[i]);
    }
    return new ItemSequence(items);
  }

  private static List<String> contents(final Sequence sequence) {
    final List<String> contents = new ArrayList<>();
    try (final Iter items = sequence.iterate()) {
      for (Item item; (item = items.next()) != null;) {
        contents.add(((Str) item).stringValue());
      }
    }
    return contents;
  }

  @Test
  void theContentsOfACallAreHandedOnInTheirOrder() {
    assertEquals(List.of("[1]", "{\"a\":2}"), contents(ImportInput.jsonStrings(texts("[1]", "{\"a\":2}"))));
    assertEquals(List.of("[1]"), contents(ImportInput.jsonStrings(texts("[1]"))));
    assertEquals(List.of("<a/>", "<b> </b>"),
        contents(ImportInput.xmlStrings(texts("<a/>", "<b> </b>"), XmlLoadOptions.DEFAULT)));
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  @Verifies("JAPI-320")
  void oneContentThatCannotBeLoadedRefusesTheCall(final int place) {
    final String[] json = {"[1]", "[2]", "[3]"};
    json[place] = "file.json";
    final Sequence values = texts(json);
    assertThrows(QueryException.class, () -> ImportInput.jsonStrings(values));

    final String[] xml = {"<a/>", "<b/>", "<c/>"};
    xml[place] = OUTSIDE;
    final Sequence documents = texts(xml);
    final var refusal =
        assertThrows(QueryException.class, () -> ImportInput.xmlStrings(documents, XmlLoadOptions.DEFAULT));
    assertTrue(refusal.getMessage().contains("a.dtd"), refusal.getMessage());
    assertEquals(List.of(xml),
        contents(ImportInput.xmlStrings(documents, XmlLoadOptions.DEFAULT.withIgnoreExternalDefinitions(true))));
  }
}
