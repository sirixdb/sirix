package io.sirix.diff.importing;

import io.sirix.diff.importing.ImportFixture.Identity;
import io.sirix.diff.importing.ImportFixture.Place;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.List;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** JAPI-309 by example, for XML and JSON. */
@Verifies("JAPI-309")
final class ImportIdentityConformanceTest {

  @TempDir
  private Path directory;

  private enum Format {
    XML, JSON
  }

  private Identity load(final Format format, final VersioningType versioning, final String stored,
      final String imported) {
    return format == Format.XML
        ? ImportFixture.xml(directory, versioning, stored, imported, UnaryOperator.identity(), UnaryOperator.identity())
        : ImportFixture.json(directory, versioning, stored, imported, UnaryOperator.identity(),
            UnaryOperator.identity());
  }

  private static String list(final Format format, final List<String> texts) {
    return format == Format.XML
        ? texts.stream().map(text -> "<p>" + text + "</p>").collect(Collectors.joining("", "<l>", "</l>"))
        : texts.stream().map(text -> '"' + text + '"').collect(Collectors.joining(",", "[", "]"));
  }

  /** Entries with their number and a text. */
  private static String numbered(final Format format, final List<String> texts) {
    final String items = IntStream.range(0, texts.size())
                                  .mapToObj(i -> format == Format.XML
                                      ? "<item><nr>" + (i + 1) + ".</nr><text>" + texts.get(i) + "</text></item>"
                                      : "{\"nr\":" + (i + 1) + ",\"text\":\"" + texts.get(i) + "\"}")
                                  .collect(Collectors.joining(format == Format.XML
                                      ? ""
                                      : ","));
    return format == Format.XML
        ? "<l>" + items + "</l>"
        : "[" + items + "]";
  }

  /** The report: one new entry in front of short ones. */
  @ParameterizedTest
  @EnumSource(Format.class)
  void anEntryInFrontLeavesTheOthersWhatTheyAre(final Format format) {
    final Identity identity = load(format, VersioningType.SLIDING_SNAPSHOT, list(format, List.of("alpha", "beta")),
        list(format, List.of("gamma", "alpha", "beta")));

    assertSame(identity, "alpha", "alpha");
    assertSame(identity, "beta", "beta");
    assertNew(identity, "gamma");
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theNumberOfAnEntryIsNotItsIdentity(final VersioningType versioning) {
    for (final Format format : Format.values()) {
      // Short texts and long ones; "3." is a new number for one entry and the old one of another.
      final List<String> texts = List.of("x", "duty", "the duty of the court", "fee", "the fee for an act is low");
      final Identity identity = load(format, versioning, numbered(format, texts), numbered(format,
          List.of("a new entry", "x", "duty", "the duty of the court", "fee", "the fee for an act is low")));

      texts.forEach(text -> assertSame(identity, text, text));
      assertNew(identity, "a new entry");
    }
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  void aChangedTextIsFoundBesideANewOne(final Format format) {
    final Identity identity = load(format, VersioningType.INCREMENTAL,
        list(format, List.of("the court shall hear a person", "the person may pay a fee", "end")), list(format,
            List.of("nothing like it was here", "the court may hear a person", "the person may pay a fee", "end")));

    assertSame(identity, "the court shall hear a person", "the court may hear a person");
    assertSame(identity, "the person may pay a fee", "the person may pay a fee");
    assertSame(identity, "end", "end");
    assertNew(identity, "nothing like it was here");
  }

  @ParameterizedTest
  @EnumSource(Format.class)
  void aReplacedTextKeepsItsPlaceBetweenItsNeighbours(final Format format) {
    final Identity identity = load(format, VersioningType.DIFFERENTIAL, list(format, List.of("one", "two", "three")),
        list(format, List.of("one", "other", "three")));

    assertSame(identity, "two", "other");
  }

  @ParameterizedTest
  @CsvSource({"XML, false", "XML, true", "JSON, false", "JSON, true"})
  void aMovedSubtreeKeepsAllItsNodes(final Format format, final boolean changed) {
    final String moved = section(format, "duties", "the duties of the court are these", "each person has a duty");
    final String arrived = changed
        ? section(format, "duties", "the duties of the court are those", "each person has a duty")
        : moved;
    final String first = section(format, "fees", "a fee is due for each act", "it may be low");
    final String last = section(format, "end", "this act ends here", "it may start again");
    final Identity identity =
        load(format, VersioningType.SLIDING_SNAPSHOT, chapters(format, List.of(moved, first), List.of(last)),
            chapters(format, List.of(first), List.of(last, arrived)));

    for (final String text : List.of("duties", "each person has a duty", "fees", "a fee is due for each act",
        "it may be low", "end", "this act ends here", "it may start again")) {
      assertSame(identity, text, text);
    }
    assertSame(identity, "the duties of the court are these", changed
        ? "the duties of the court are those"
        : "the duties of the court are these");
  }

  private static String section(final Format format, final String heading, final String first, final String second) {
    return format == Format.XML
        ? "<section><heading>" + heading + "</heading><p>" + first + "</p><p>" + second + "</p></section>"
        : "{\"heading\":\"" + heading + "\",\"p\":[\"" + first + "\",\"" + second + "\"]}";
  }

  private static String chapters(final Format format, final List<String> first, final List<String> second) {
    return format == Format.XML
        ? "<law><chapter>" + String.join("", first) + "</chapter><chapter>" + String.join("", second)
            + "</chapter></law>"
        : "[[" + String.join(",", first) + "],[" + String.join(",", second) + "]]";
  }

  /** The attributes of an element belong to its content, however long they are beside its text. */
  @Test
  void elementsWithLongAttributesDoNotChangePlacesWithTheElementsInThem() {
    final String title = " title=\"what the court of appeals has to do for a person who asks\"";
    final String inner = "<part" + title + "><p" + title + "/>fee</part>";
    final Identity identity =
        load(Format.XML, VersioningType.FULL, "<law><part note=\"outer\">duty" + inner + "</part></law>",
            "<law><part note=\"outer\">duty" + inner.replace("fee", "charge") + "</part></law>");

    assertSame(identity, "duty", "duty");
    assertSame(identity, "fee", "charge");
  }

  @Test
  void theSameIdIsTheSameElementWhateverItHolds() {
    final Identity identity = ImportFixture.xmlWithId(directory,
        "<l><p id=\"a\">the duty of the court</p><p id=\"b\">the fee of a person</p></l>",
        "<l><p id=\"b\">something else now</p><p id=\"a\">the duty of the court</p></l>");

    assertSame(identity, "the duty of the court", "the duty of the court");
    assertSame(identity, "the fee of a person", "something else now");
  }

  /** The text has the history of the element it is in, and that is another one now. */
  @Test
  void anEqualTextUnderAnotherIdIsAnotherText() {
    final Identity identity =
        ImportFixture.xmlWithId(directory, "<l><p id=\"a\">the duty of the court</p><p>the fee of a person</p></l>",
            "<l><p id=\"b\">the duty of the court</p><p>the fee of a person</p></l>");

    assertNew(identity, "the duty of the court");
    assertSame(identity, "the fee of a person", "the fee of a person");
  }

  @Test
  void idsThatRepeatOrThatOnlyOneDocumentHasDecideNothing() {
    final Identity identity = ImportFixture.xmlWithId(directory,
        "<l><p>the duty of the court</p><p id=\"x\">the fee of a person</p><p id=\"x\">the end of the act</p></l>",
        "<l><p id=\"n\">the duty of the court</p><p id=\"x\">the end of the act</p><p id=\"x\">the fee of a person</p></l>");

    for (final String text : List.of("the duty of the court", "the fee of a person", "the end of the act")) {
      assertSame(identity, text, text);
    }
  }

  /** After an exchange each entry is still the one with its text. */
  @ParameterizedTest
  @EnumSource(Format.class)
  void exchangedEntriesKeepTheirHistory(final Format format) {
    final Identity identity = load(format, VersioningType.FULL, list(format, List.of("one", "two", "three", "four")),
        list(format, List.of("four", "two", "three", "one")));

    List.of("one", "two", "three", "four").forEach(text -> assertSame(identity, text, text));
  }

  private static void assertSame(final Identity identity, final String before, final String after) {
    assertEquals(identity.before().get(before), identity.after().get(after), before + " -> " + after);
  }

  private static void assertNew(final Identity identity, final String text) {
    final Place place = requireNonNull(identity.after().get(text));
    assertFalse(identity.before().values().stream().anyMatch(old -> old.key() == place.key()), text);
  }
}
