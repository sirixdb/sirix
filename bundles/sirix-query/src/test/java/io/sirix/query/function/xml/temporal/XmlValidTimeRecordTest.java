package io.sirix.query.function.xml.temporal;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Which nodes of an XML resource are valid-time records and how their bounds are read (VER-402).
 */
@Verifies("VER-402")
final class XmlValidTimeRecordTest {
  private static final String JANUARY = "2026-01-01T00:00:00Z";
  private static final String FEBRUARY = "2026-02-01T00:00:00Z";
  private static final String MARCH = "2026-03-01T00:00:00Z";

  @TempDir
  Path directory;

  private XmlValidTimeFixture fixture;

  @BeforeEach
  void createFixture() {
    fixture = new XmlValidTimeFixture(directory.resolve("stores"));
  }

  /** Every row of the VER-402 table, for bounds in attributes and in child elements. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void theValidityFollowsTheBoundsOfTheRecord(final boolean attributes) {
    fixture.store("<r>" + record(attributes, "both", JANUARY, MARCH) + record(attributes, "no-start", null, FEBRUARY)
        + record(attributes, "bad-start", "soon", FEBRUARY) + record(attributes, "no-end", FEBRUARY, null)
        + record(attributes, "bad-end", FEBRUARY, "") + record(attributes, "none", null, null)
        + record(attributes, "bad-both", "x", "2026-01-01") + record(attributes, "bad-and-missing", "x", null)
        + record(attributes, "inverted", MARCH, JANUARY) + record(attributes, "instant", FEBRUARY, FEBRUARY) + "</r>",
        attributes
            ? XmlValidTimeFixture.ATTRIBUTES
            : XmlValidTimeFixture.CHILDREN);

    assertEquals("no-start bad-start", fixture.validAt("2025-12-31T23:59:59.999999Z"));
    assertEquals("both no-start bad-start", fixture.validAt(JANUARY));
    assertEquals("both no-start bad-start no-end bad-end instant", fixture.validAt(FEBRUARY));
    assertEquals("both no-end bad-end", fixture.validAt("2026-02-01T00:00:00.000001Z"));
    assertEquals("both no-end bad-end", fixture.validAt(MARCH));
    assertEquals("no-end bad-end", fixture.validAt("2026-03-01T00:00:00.000001Z"));

    assertEquals("both no-start bad-start", fixture.openBitemporal(JANUARY));
    assertEquals("both no-end bad-end", fixture.openBitemporal(FEBRUARY));
    assertEquals("no-end bad-end", fixture.openBitemporal(MARCH));
  }

  @Test
  void instantsKeepTheirPrecisionAndTheirOffset() {
    fixture.store(
        "<r><p id='nano' validFrom='2026-01-01T00:00:00.000001001Z'/>"
            + "<p id='micro' validFrom='2026-01-01T00:00:00.000001Z'/>"
            + "<p id='offset' validFrom='2026-01-01T02:00:00+02:00' validTo='2026-01-01T02:00:00.000002+02:00'/></r>",
        XmlValidTimeFixture.ATTRIBUTES);
    assertEquals("offset", fixture.validAt(JANUARY));
    // One nanosecond before the first record starts.
    assertEquals("micro offset", fixture.validAt("2026-01-01T00:00:00.000001Z"));
    assertEquals("nano micro offset", fixture.validAt("2026-01-01T00:00:00.000002Z"));
    assertEquals("nano micro", fixture.openBitemporal("2026-01-01T00:00:00.000002Z"));
  }

  /** The JSON parser trims nothing, so a padded bound is an unparseable one. */
  @Test
  void whiteSpaceAroundABoundIsNotTrimmed() {
    fixture.store(
        "<r><p id='a' validFrom=' " + MARCH + "' validTo='" + MARCH + "'/><p id='b' validFrom='" + MARCH + " '/></r>",
        XmlValidTimeFixture.ATTRIBUTES);
    assertEquals("a", fixture.validAt(JANUARY));
    assertEquals("", fixture.validAt("2026-04-01T00:00:00Z"));
  }

  @Test
  void onlyTheElementChildrenOfTheDocumentElementAreRecords() {
    final String always = " validFrom='" + JANUARY + "'";
    fixture.store(
        "<r id='root'" + always + ">text<!--c--><p id='a'" + always + "><q id='nested'" + always
            + "/></p>more<?pi x?><p id='plain'><q id='nested-too'" + always + "/></p><p id='b'" + always + "/>tail</r>",
        XmlValidTimeFixture.ATTRIBUTES);
    assertEquals("a b", fixture.validAt(FEBRUARY));
    assertEquals("a b", fixture.openBitemporal(FEBRUARY));
  }

  /** The bounds are found wherever they stand among the attributes, however many there are. */
  @Test
  void aRecordMayHaveAnyNumberOfAttributes() {
    final StringBuilder xml = new StringBuilder("<r>");
    final StringBuilder expected = new StringBuilder();
    for (int others = 0; others < 20; others++) {
      xml.append("<p id='").append(others).append('\'');
      for (int i = 0; i < others; i++) {
        xml.append(" a").append(i).append("='").append(MARCH).append('\'');
      }
      xml.append(" validTo='").append(FEBRUARY).append("' validFrom='").append(JANUARY).append("'/>");
      expected.append(others == 0
          ? ""
          : " ").append(others);
    }
    fixture.store(xml.append("</r>").toString(), XmlValidTimeFixture.ATTRIBUTES);
    assertEquals(expected.toString(), fixture.validAt(FEBRUARY));
    assertEquals("", fixture.openBitemporal(FEBRUARY));
  }

  /** Comments and processing instructions around the document element change nothing. */
  @Test
  void theDocumentElementMayFollowAProlog() throws IOException {
    final Path source = Files.writeString(directory.resolve("source.xml"),
        "<!--c--><?pi x?><r validFrom='" + JANUARY + "'><p id='a' validFrom='" + JANUARY + "'/></r><!--c-->");
    fixture.query("xn:load('db','prices','" + source.toUri() + "',{" + XmlValidTimeFixture.ATTRIBUTES + "})");
    assertEquals("a", fixture.validAt(FEBRUARY));
  }

  @Test
  void aRevisionWithoutADocumentElementHasNoRecord() {
    fixture.store("<r><p id='a' validFrom='" + JANUARY + "'/></r>", XmlValidTimeFixture.ATTRIBUTES);
    fixture.edit(wtx -> {
      wtx.moveToDocumentRoot();
      wtx.moveToFirstChild();
      wtx.remove();
    });
    assertEquals("", fixture.validAt(FEBRUARY));
    assertEquals("a", fixture.openBitemporal(fixture.committed(1).toString(), FEBRUARY));
  }

  @Test
  void aDocumentElementWithoutElementChildrenHasNoRecord() {
    fixture.store("<r validFrom='" + JANUARY + "'>only text<!--c--></r>", XmlValidTimeFixture.ATTRIBUTES);
    assertEquals("", fixture.validAt(FEBRUARY));
  }

  /** The names are compared by URI and local name: a prefix neither makes a match nor breaks one. */
  @Test
  void attributeNamesAreComparedByNamespace() {
    fixture.store("<r><a:p xmlns:a='urn:t' id='same-uri-a' a:from='" + JANUARY + "'/>"
        + "<b:p xmlns:b='urn:t' id='same-uri-b' b:from='" + JANUARY + "'/>"
        + "<a:p xmlns:a='urn:other' id='same-prefix' a:from='" + JANUARY + "'/>"
        + "<p xmlns='urn:t' id='default-namespace' from='" + JANUARY + "'/><p id='no-namespace' from='" + JANUARY
        + "'/></r>", "'validFromPath':'@Q{urn:t}from','validToPath':'@Q{urn:t}to'");
    assertEquals("same-uri-a same-uri-b", fixture.validAt(FEBRUARY));
  }

  @Test
  void anUnqualifiedAttributePathSelectsNoNamespace() {
    fixture.store(
        "<r><p xmlns:a='urn:t' id='qualified' a:validFrom='" + JANUARY + "'/><p id='plain' validFrom='" + JANUARY
            + "'/><p xmlns='urn:t' id='default-namespace' validFrom='" + JANUARY + "'/></r>",
        XmlValidTimeFixture.ATTRIBUTES);
    assertEquals("plain default-namespace", fixture.validAt(FEBRUARY));
  }

  @Test
  void childElementNamesAreComparedByNamespace() {
    fixture.store(
        "<r><p id='a'><a:from xmlns:a='urn:t'>" + JANUARY + "</a:from></p><p id='default'><from xmlns='urn:t'>"
            + JANUARY + "</from></p><p id='other'><a:from xmlns:a='urn:other'>" + JANUARY
            + "</a:from></p><p id='none'><from>" + JANUARY + "</from></p></r>",
        "'validFromPath':'Q{urn:t}from','validToPath':'Q{urn:t}to'");
    assertEquals("a default", fixture.validAt(FEBRUARY));
  }

  /** Attributes do not stand in for child elements, nor the reverse; other names are ignored. */
  @Test
  void thePathDecidesTheKindOfTheBound() {
    final String xml = "<r><p id='attribute' validFrom='" + JANUARY + "'/><p id='child'><validFrom>" + JANUARY
        + "</validFrom></p><p id='deep'><q><validFrom>" + JANUARY + "</validFrom></q></p></r>";
    fixture.store(xml, XmlValidTimeFixture.ATTRIBUTES);
    assertEquals("attribute", fixture.validAt(FEBRUARY));
    final XmlValidTimeFixture children = new XmlValidTimeFixture(directory.resolve("children"));
    children.store(xml, XmlValidTimeFixture.CHILDREN);
    assertEquals("child", children.validAt(FEBRUARY));
  }

  /** The first child of the name is the bound even when only the second one parses. */
  @Test
  void theFirstOfSeveralChildrenIsTheBound() {
    fixture.store("<r><p id='later-first'><validFrom>" + MARCH + "</validFrom><validFrom>" + JANUARY
        + "</validFrom></p><p id='earlier-first'><validFrom>" + JANUARY + "</validFrom><validFrom>" + MARCH
        + "</validFrom></p><p id='unparseable-first'><validFrom>x</validFrom><validFrom>" + JANUARY
        + "</validFrom></p><p id='unparseable-first-end'><validFrom>" + JANUARY + "</validFrom><validTo/><validTo>"
        + JANUARY + "</validTo></p></r>", XmlValidTimeFixture.CHILDREN);
    assertEquals("earlier-first unparseable-first-end", fixture.validAt(FEBRUARY));
  }

  /** The string value joins all descendant texts and nothing else. */
  @Test
  void aChildBoundIsTheStringValueOfTheElement() {
    fixture.store(
        "<r><p id='split'>before<validFrom>2026-<b>02-01</b>T00:<!--x-->00<?pi y?>:00Z</validFrom>after"
            + "<other/><validTo>" + MARCH + "</validTo></p><p id='attribute-only'><validFrom v='" + JANUARY
            + "'/></p><p id='comment-first'><validFrom><!--x-->" + FEBRUARY
            + "</validFrom></p><p id='wrapped'><validFrom><b><i>" + FEBRUARY + "</i></b></validFrom></p></r>",
        XmlValidTimeFixture.CHILDREN);
    assertEquals("", fixture.validAt("2026-01-31T00:00:00Z"));
    assertEquals("split comment-first wrapped", fixture.validAt(FEBRUARY));
    assertEquals("comment-first wrapped", fixture.validAt("2026-03-02T00:00:00Z"));
  }

  private static String record(final boolean attributes, final String id, final @Nullable String from,
      final @Nullable String to) {
    final StringBuilder record = new StringBuilder("<p id='").append(id).append('\'');
    if (attributes) {
      record.append(from == null
          ? ""
          : " validFrom='" + from + "'")
            .append(to == null
                ? ""
                : " validTo='" + to + "'");
      return record.append("/>").toString();
    }
    // The end comes first in the document: the order of the two bounds carries no meaning.
    return record.append('>')
                 .append(to == null
                     ? ""
                     : "<validTo>" + to + "</validTo>")
                 .append(from == null
                     ? ""
                     : "<validFrom>" + from + "</validFrom>")
                 .append("</p>")
                 .toString();
  }
}
