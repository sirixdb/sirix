package io.sirix.service.validtime;

import static io.sirix.service.validtime.JsonSplitExample.portion;
import static io.sirix.service.validtime.XmlRecords.expand;
import static io.sirix.service.validtime.XmlRecords.setCity;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.node.xml.XmlSubtreeDescription;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.axis.temporal.AllTimeAxis;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

/** The XML examples of the chapter, both kinds of bounds, namespaces, and every refusal. */
final class XmlValidTimeSplitTest {
  /** The record of the chapter; in its document it has the node keys 2 to 11. */
  private static final String C1 =
      "<c id='1' validFrom='Jan' validTo='Jul'><city>Berlin</city>note<b>x</b><!--k--></c>";

  @TempDir
  Path directory;

  private int stores;

  private XmlRecords store(final String xml) {
    return store(xml, UnaryOperator.identity());
  }

  private XmlRecords store(final String xml, final UnaryOperator<ResourceConfiguration.Builder> configuration) {
    return new XmlRecords(directory.resolve("database" + stores++), xml, configuration);
  }

  private XmlRecords store(final String xml, final String validFrom, final String validTo) {
    return store(xml, builder -> builder.validTimePaths(validFrom, validTo));
  }

  private static ValidTimeSplitResult update(final XmlRecords records, final @Nullable String from,
      final @Nullable String to, final String city, final long... nodeKeys) {
    return ValidTimeSplit.update(records.wtx, nodeKeys, 0, nodeKeys.length, portion(from, to), setCity(city));
  }

  private static ValidTimeSplitResult delete(final XmlRecords records, final @Nullable String from,
      final @Nullable String to, final long... nodeKeys) {
    return ValidTimeSplit.delete(records.wtx, nodeKeys, 0, nodeKeys.length, portion(from, to));
  }

  private static String c1(final String from, final String to, final String city) {
    return C1.replace("'Jan'", "'" + from + "'").replace("'Jul'", "'" + to + "'").replace("Berlin", city);
  }

  private static void assertRecords(final String expected, final XmlNodeReadOnlyTrx rtx) {
    assertEquals(expand(expected), StoredXml.readRecords(rtx));
  }

  @Test
  @Verifies("VTP-304")
  void theHistoryOfTheChangedPieceContinuesAndANewPieceStartsWithTheSplit() {
    try (XmlRecords records = store("<crm>" + C1 + "</crm>")) {
      update(records, "Mar", "Jun", "Munich", 2);
      records.wtx.commit();
      try (XmlNodeReadOnlyTrx rtx = records.session.beginNodeReadOnlyTrx()) {
        for (long node = 2; node < 32; node++) {
          assertEquals(node < 12
              ? List.of(1, 2)
              : List.of(2), revisions(records, rtx, node), "node " + node);
        }
        for (final long changed : new long[] {4, 5, 7}) {
          rtx.moveTo(changed);
          assertEquals(2, rtx.getLastModifiedRevisionNumber());
        }
      }
    }
  }

  /** The revisions that have the node. */
  private static List<Integer> revisions(final XmlRecords records, final XmlNodeReadOnlyTrx rtx, final long node) {
    rtx.moveTo(node);
    final List<Integer> revisions = new ArrayList<>();
    for (final var axis = new AllTimeAxis<>(records.session, rtx); axis.hasNext();) {
      try (XmlNodeReadOnlyTrx reader = axis.next()) {
        revisions.add(reader.getRevisionNumber());
      }
    }
    return revisions;
  }

  // The examples 16 to 21

  @Test
  @Verifies("VTP-301")
  @Verifies("VTP-305")
  void example16AnUpdateAtTheStart() {
    try (XmlRecords records = store("<crm>" + C1 + "</crm>")) {
      final ValidTimeSplitResult result = update(records, "Jan", "Mar", "Munich", 2);
      assertRecords(c1("Jan", "Mar", "Munich") + c1("Mar", "Jul", "Berlin"), records.wtx);
      assertEquals(List.of(2L, 12L), StoredXml.childKeys(records.wtx, 1));
      assertEquals(JsonSplitExample.expand(
          "{'operation':'update','baseRevision':1,'revision':2,'committed':false,'selected':1,'affected':1,'created':1,"
              + "'deleted':0,'records':[{'nodeKey':2,'from':'Jan','to':'Jul','portion':{'from':'Jan','to':'Mar'},"
              + "'pieces':[{'role':'changed','nodeKey':2,'from':'Jan','to':'Mar'},"
              + "{'role':'trailing','nodeKey':12,'from':'Mar','to':'Jul'}]}]}"),
          result.toJson());
      records.wtx.commit();
      try (XmlNodeReadOnlyTrx before = records.session.beginNodeReadOnlyTrx(1);
          XmlNodeReadOnlyTrx after = records.session.beginNodeReadOnlyTrx(2)) {
        assertRecords(C1, before);
        assertRecords(c1("Jan", "Mar", "Munich") + c1("Mar", "Jul", "Berlin"), after);
      }
    }
  }

  @Test
  @Verifies("VTP-301")
  @Verifies("VTP-204")
  void example17AnUpdateInTheMiddle() {
    try (XmlRecords records = store("<crm>" + C1 + "</crm>")) {
      final String before = StoredXml.nodes(records.wtx);
      update(records, "Mar", "Jun", "Munich", 2);
      assertRecords(c1("Jan", "Mar", "Berlin") + c1("Mar", "Jun", "Munich") + c1("Jun", "Jul", "Berlin"), records.wtx);
      assertEquals(List.of(12L, 2L, 22L), StoredXml.childKeys(records.wtx, 1));
      // Every node of the record is still there under its key, with the three new values.
      final String after = StoredXml.nodes(records.wtx)
                                    .lines()
                                    .filter(line -> Integer.parseInt(line.substring(0, line.indexOf(' '))) < 12)
                                    .collect(Collectors.joining("\n", "", "\n"));
      assertEquals(before.replace(JsonSplitExample.instant("Jan"), JsonSplitExample.instant("Mar"))
                         .replace(JsonSplitExample.instant("Jul"), JsonSplitExample.instant("Jun"))
                         .replace("Berlin", "Munich"),
          after);
    }
  }

  @Test
  @Verifies("VTP-204")
  void example18APrefixedAttributeOfAnOpenEndedRecord() {
    try (XmlRecords records = store(
        "<crm xmlns:o='urn:o' xmlns:t='urn:t'>" + "<t:c validFrom='Jan' t:k='1'><city>Berlin</city></t:c></crm>")) {
      update(records, "Mar", null, "Munich", 4);
      assertEquals(List.of(9L, 4L), StoredXml.childKeys(records.wtx, 1));
      // The parser decides the order of the attributes, so it is not looked at.
      records.wtx.moveTo(4);
      assertEquals(0, records.wtx.getNamespaceCount());
      assertEquals(2, records.wtx.getAttributeCount());
      assertEquals(JsonSplitExample.instant("Mar"), attribute(records.wtx, 4, "validFrom"));
      records.wtx.moveTo(9);
      assertEquals(0, records.wtx.getNamespaceCount());
      assertEquals(3, records.wtx.getAttributeCount());
      assertEquals(JsonSplitExample.instant("Jan"), attribute(records.wtx, 9, "validFrom"));
      assertEquals(JsonSplitExample.instant("Mar"), attribute(records.wtx, 9, "validTo"));
      for (final long piece : new long[] {4, 9}) {
        assertEquals("1", attribute(records.wtx, piece, "k"));
        records.wtx.moveTo(piece);
        assertEquals(new QNm("urn:t", "t", "c"), records.wtx.getName());
        assertEquals("t", records.wtx.getName().getPrefix());
      }
    }
  }

  private static String attribute(final XmlNodeReadOnlyTrx rtx, final long element, final String localName) {
    for (int i = 0;; i++) {
      rtx.moveTo(element);
      if (!rtx.moveToAttribute(i)) {
        throw new AssertionError("no attribute " + localName);
      }
      if (rtx.getName().getLocalName().equals(localName)) {
        return rtx.getValue();
      }
    }
  }

  @Test
  @Verifies("VTP-302")
  void example19ADeleteBetweenTwoTexts() {
    try (XmlRecords records = store("<crm>a" + C1 + "b</crm>")) {
      final ValidTimeSplitResult result = delete(records, "Mar", "Jun", 3);
      assertRecords("a" + c1("Jan", "Mar", "Berlin") + c1("Jun", "Jul", "Berlin") + "b", records.wtx);
      assertEquals(List.of(2L, 14L, 24L, 13L), StoredXml.childKeys(records.wtx, 1));
      assertEquals(1, result.getDeleted());
      assertFalse(records.wtx.moveTo(3));
    }
  }

  @Test
  @Verifies("VTP-302")
  void example20ADeleteOfAllOfItJoinsTheTexts() {
    try (XmlRecords records = store("<crm>a" + C1 + "b</crm>")) {
      final ValidTimeSplitResult result = delete(records, null, null, 3);
      assertRecords("ab", records.wtx);
      assertEquals(List.of(2L), StoredXml.childKeys(records.wtx, 1));
      assertTrue(result.getRecords().getFirst().getPieces().isEmpty());
      records.wtx.commit();
      try (XmlNodeReadOnlyTrx before = records.session.beginNodeReadOnlyTrx(1)) {
        assertTrue(before.moveTo(3));
      }
    }
  }

  @Test
  @Verifies("VTP-101")
  void example21TheDocumentElementIsNoRecord() {
    try (XmlRecords records = store(C1)) {
      assertRefused(records, ValidTimeSplitError.VTP0004, () -> update(records, "Mar", "Jun", "Munich", 1));
      assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Sep", null, 1));
      assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Sep", null, 0));
    }
  }

  /** The cases of the JSON examples: a dash is an open end, and nothing after the city a delete. */
  private static final String CASES = """
      Jan Jul | Jan Mar | Munich | Jan Mar Munich 2, Mar Jul Berlin 7
      Jan Jul | Mar Jun | Munich | Jan Mar Berlin 7, Mar Jun Munich 2, Jun Jul Berlin 12
      Jan Jul | Jun -   | Munich | Jan Jun Berlin 7, Jun Jul Munich 2
      Jan Jul | Jan Jul | Munich | Jan Jul Munich 2
      Jan Jul | Jul -   | Munich | Jan Jul Berlin 2
      Jan Jul | - Jan   | Munich | Jan Jul Berlin 2
      Jan Jul | Mar Jun | Berlin | Jan Mar Berlin 7, Mar Jun Berlin 2, Jun Jul Berlin 12
      Jan Jul | - Mar   |        | Mar Jul Berlin 7
      Jan Jul | Mar Jun |        | Jan Mar Berlin 7, Jun Jul Berlin 12
      Jan Jul | Jun -   |        | Jan Jun Berlin 7
      Jan Jul | - -     |        | ``
      Jan Jul | Jul -   |        | Jan Jul Berlin 2
      Jan -   | Mar Jun | Munich | Jan Mar Berlin 6, Mar Jun Munich 2, Jun - Berlin 11
      Jan -   | Mar -   | Munich | Jan Mar Berlin 6, Mar - Munich 2
      Jan -   | - Mar   | Munich | Jan Mar Munich 2, Mar - Berlin 6
      Jan -   | Mar Jun |        | Jan Mar Berlin 6, Jun - Berlin 11
      - Jul   | Mar Jun | Munich | - Mar Berlin 6, Mar Jun Munich 2, Jun Jul Berlin 10
      - Jul   | - Mar   | Munich | - Mar Munich 2, Mar Jul Berlin 6
      - Jul   | Mar -   | Munich | - Mar Berlin 6, Mar Jul Munich 2
      - Jul   | - Mar   |        | Mar Jul Berlin 6
      - Jul   | Mar -   |        | - Mar Berlin 6
      """;

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = CASES)
  @Verifies("VTP-201")
  @Verifies("VTP-301")
  @Verifies("VTP-302")
  void aSplitOfARecordWithAttributes(final String validity, final String portion, final String city,
      final String pieces) {
    assertSplit(validity, portion, city, pieces, "@validFrom", "@validTo", XmlValidTimeSplitTest::withAttributes);
  }

  /** The same cases; the keys differ, because the text of a bound is a node of its own. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = CASES)
  @Verifies("VTP-201")
  void aSplitOfARecordWithChildElements(final String validity, final String portion, final String city,
      final String pieces) {
    assertSplit(validity, portion, city, pieces, "validFrom", "validTo", XmlValidTimeSplitTest::withElements);
  }

  /** @param shape the record from its start, end, city, and whether the start was written last */
  private void assertSplit(final String validity, final String portion, final String city, final String pieces,
      final String validFrom, final String validTo, final Shape shape) {
    final String[] bounds = validity.split(" ");
    final String[] ends = portion.split(" ");
    final String from = ends[0].equals("-")
        ? null
        : ends[0];
    final String to = ends[1].equals("-")
        ? null
        : ends[1];
    try (XmlRecords records =
        store("<r>" + shape.of(bounds[0], bounds[1], "Berlin", false) + "</r>", validFrom, validTo)) {
      if (city == null) {
        delete(records, from, to, 2);
      } else {
        update(records, from, to, city, 2);
      }
      final StringBuilder expected = new StringBuilder();
      int position = 0;
      final List<Long> keys = StoredXml.childKeys(records.wtx, 1);
      for (final String piece : pieces.isEmpty()
          ? new String[0]
          : pieces.split(", ")) {
        final String[] parts = piece.split(" ");
        // A bound that the record did not have is written last.
        expected.append(shape.of(parts[0], parts[1], parts[2], bounds[0].equals("-")));
        assertEquals(parts[3].equals("2"), keys.get(position++) == 2, "only the changed piece keeps its key");
        if (validFrom.startsWith("@")) {
          assertEquals(Long.valueOf(parts[3]), keys.get(position - 1));
        }
      }
      assertRecords(expected.toString(), records.wtx);
    }
  }

  private interface Shape {
    String of(String from, String to, String city, boolean startIsLast);
  }

  private static String withAttributes(final String from, final String to, final String city,
      final boolean startIsLast) {
    final String start = from.equals("-")
        ? ""
        : " validFrom='" + from + "'";
    final String end = to.equals("-")
        ? ""
        : " validTo='" + to + "'";
    return "<c" + (startIsLast
        ? end + start
        : start + end) + "><city>" + city + "</city></c>";
  }

  private static String withElements(final String from, final String to, final String city, final boolean startIsLast) {
    final String start = from.equals("-")
        ? ""
        : "<validFrom>" + from + "</validFrom>";
    final String end = to.equals("-")
        ? ""
        : "<validTo>" + to + "</validTo>";
    return "<c><city>" + city + "</city>" + (startIsLast
        ? end + start
        : start + end) + "</c>";
  }

  /** Mixed content stays where it is; the new bound is the last child, also after a text. */
  @Test
  @Verifies("VTP-103")
  void aNewBoundElementIsAppendedLast() {
    try (XmlRecords records =
        store("<r><c>one<validFrom>Jan</validFrom>two<city>Berlin</city>three</c></r>", "validFrom", "validTo")) {
      update(records, "Mar", "Jun", "Munich", 2);
      final String piece = "<c>one<validFrom>%s</validFrom>two<city>%s</city>three<validTo>%s</validTo></c>";
      assertRecords(piece.formatted("Jan", "Berlin", "Mar") + piece.formatted("Mar", "Munich", "Jun")
          + piece.formatted("Jun", "Berlin", "").replace("<validTo></validTo>", ""), records.wtx);
    }
  }

  /**
   * Attributes of the document that look like bounds, and bounds deeper in the record, are content.
   */
  @Test
  @Verifies("VTP-101")
  void aRecordAtAnyDepthIsSplitInItsPlace() {
    final String record = "<c validFrom='Jan'><city>Berlin</city><c validTo='soon'/></c>";
    try (XmlRecords records = store("<r validFrom='x'><d>" + record + "tail</d><e/></r>")) {
      update(records, "Mar", null, "Munich", StoredXml.key(records.wtx, "c"));
      assertRecords("<d><c validFrom='Jan' validTo='Mar'><city>Berlin</city><c validTo='soon'/></c>"
          + "<c validFrom='Mar'><city>Munich</city><c validTo='soon'/></c>tail</d><e/>", records.wtx);
    }
  }

  @Test
  @Verifies("VTP-104")
  void aBatchSplitsEachRecordOnceInAnyOrder() {
    try (XmlRecords records = store("<r><c validFrom='Jan' validTo='Jul'><city>Berlin</city></c>"
        + "<c validFrom='May' validTo='Jul'><city>Berlin</city></c><c validFrom='Aug'><city>Berlin</city></c></r>")) {
      final ValidTimeSplitResult result = update(records, "Mar", "Jun", "Munich", 12, 7, 2, 7);
      assertEquals(3, result.getSelected());
      assertEquals(List.of(16L, 2L, 21L, 7L, 26L, 12L), StoredXml.childKeys(records.wtx, 1));
      assertRecords(
          "<c validFrom='Jan' validTo='Mar'><city>Berlin</city></c>"
              + "<c validFrom='Mar' validTo='Jun'><city>Munich</city></c>"
              + "<c validFrom='Jun' validTo='Jul'><city>Berlin</city></c>"
              + "<c validFrom='May' validTo='Jun'><city>Munich</city></c>"
              + "<c validFrom='Jun' validTo='Jul'><city>Berlin</city></c><c validFrom='Aug'><city>Berlin</city></c>",
          records.wtx);
    }
  }

  // Bounds

  /** The untouched edges keep the way they are written, and a bound element keeps its nodes. */
  @Test
  @Verifies("VTP-103")
  @Verifies("VTP-301")
  void onlyAnEdgeThatMovesIsWritten() {
    try (XmlRecords records =
        store("<r><c validFrom='2026-01-01T01:00:00+01:00' validTo='2026-07-01T00:00:00.000Z'/>" + "</r>")) {
      delete(records, "Mar", "Jun", 2);
      assertRecords("<c validFrom='2026-01-01T01:00:00+01:00' validTo='Mar'/>"
          + "<c validFrom='Jun' validTo='2026-07-01T00:00:00.000Z'/>", records.wtx);
    }
    final String record = "<c><validFrom xmlns:u='urn:u'>Jan</validFrom><validTo>Jul</validTo><city>Berlin</city></c>";
    try (XmlRecords records = store("<r>" + record + "</r>", "validFrom", "validTo")) {
      final String before = StoredXml.nodes(records.wtx);
      update(records, "Mar", "Jun", "Berlin", 2);
      final List<String> after = StoredXml.nodes(records.wtx).lines().toList();
      assertTrue(after.containsAll(before.replace(JsonSplitExample.instant("Jan"), JsonSplitExample.instant("Mar"))
                                         .replace(JsonSplitExample.instant("Jul"), JsonSplitExample.instant("Jun"))
                                         .lines()
                                         .toList()),
          after::toString);
    }
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      <c/>                                       | has no finite bound
      <c a='Jan'>Jul</c>                         | has no finite bound
      <c t:validFrom='Jan'/>                     | has no finite bound
      <c><validFrom>Jan</validFrom></c>          | has no finite bound
      <c validFrom='Jan' validTo=''/>            | has an end that is not an instant
      <c validFrom='' validTo='Jul'/>            | has a start that is not an instant
      <c validFrom=''/>                          | has a start that is not an instant
      <c validFrom=' 2026-01-01T00:00:00Z'/>     | has a start that is not an instant
      <c validFrom='soon' validTo='Jul'/>        | has a start that is not an instant
      <c validFrom='Jan' validTo='null'/>        | has an end that is not an instant
      <c validFrom='Jan' validTo='Jan'/>         | has a start that is not before its end
      <c validFrom='Jul' validTo='Jan'/>         | has a start that is not before its end
      """)
  @Verifies("VTP-103")
  void aRecordWithoutStrictAttributesIsRefused(final String record, final String reason) {
    assertNoStrictValidity(record, reason, "@validFrom", "@validTo");
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`',
      textBlock = """
          <c/>                                                                             | has no finite bound
          <c validFrom='Jan'/>                                                             | has no finite bound
          <c><t:validFrom>Jan</t:validFrom></c>                                            | has no finite bound
          <c><d><validFrom>Jan</validFrom></d></c>                                         | has no finite bound
          <c><validFrom/></c>                                                              | has a start that is not an instant
          <c><validFrom>Jan</validFrom><validTo/></c>                                      | has an end that is not an instant
          <c><validFrom>Jan</validFrom><validTo>soon</validTo></c>                         | has an end that is not an instant
          <c><validFrom>Jul</validFrom><validTo>Jan</validTo></c>                          | has a start that is not before its end
          <c><validFrom>Jan</validFrom><validFrom>Jan</validFrom></c>                      | has more than one validFrom
          <c><validTo>Jul</validTo><validFrom>Jan</validFrom><validTo/></c>                | has more than one validTo
          <c><validFrom z='1'>Jan</validFrom></c>                                          | has a validFrom that is not one text
          <c><validFrom><x/></validFrom></c>                                               | has a validFrom that is not one text
          <c><validFrom>Jan</validFrom><validTo><x>Jul</x></validTo></c>                   | has a validTo that is not one text
          <c><validFrom>2026-01-01T00:00:00Z<x/></validFrom></c>                           | has a validFrom that is not one text
          <c><validFrom><x/>2026-01-01T00:00:00Z</validFrom></c>                           | has a validFrom that is not one text
          <c><validFrom><!--from-->2026-01-01T00:00:00Z</validFrom></c>                    | has a validFrom that is not one text
          <c><validFrom>2026-01-01T00:00:00Z<?p i?></validFrom></c>                        | has a validFrom that is not one text
          """)
  @Verifies("VTP-103")
  void aRecordWithoutStrictBoundElementsIsRefused(final String record, final String reason) {
    assertNoStrictValidity(record, reason, "validFrom", "validTo");
  }

  private void assertNoStrictValidity(final String record, final String reason, final String validFrom,
      final String validTo) {
    final String valid = validFrom.startsWith("@")
        ? withAttributes("Jan", "Jul", "Berlin", false)
        : withElements("Jan", "Jul", "Berlin", false);
    try (XmlRecords records = store("<r xmlns:t='urn:t'>" + valid + record + "</r>", validFrom, validTo)) {
      final List<Long> keys = StoredXml.childKeys(records.wtx, 1);
      for (final String from : new String[] {"Jan", "Sep"}) { // whether or not the portion touches a record
        final ValidTimeSplitException refusal = assertRefused(records, ValidTimeSplitError.VTP0003,
            () -> update(records, from, null, "Munich", keys.get(0), keys.get(1)));
        assertEquals("VTP0003: the record with node key " + keys.get(1) + " " + reason, refusal.getMessage());
      }
      // A record that was not selected is not checked.
      assertEquals(1, update(records, "Jan", null, "Munich", keys.get(0)).getRecords().size());
    }
  }

  // Namespaces

  /**
   * Two prefixes for one namespace, and one prefix for two: the URI decides, and a new bound gets the
   * nearest.
   */
  @Test
  @Verifies("VTP-103")
  void boundsInANamespaceAreFoundByTheirUri() {
    try (XmlRecords records = store("<r xmlns:p='urn:t'><c p:validFrom='Jan'/>"
        + "<x xmlns:p='urn:o' xmlns:q='urn:t'><d q:validFrom='Jan'/><e p:validFrom='soon' q:validFrom='Jan'/></x>"
        + "<f xmlns:n='urn:t' n:validFrom='Jan'/></r>", "@Q{urn:t}validFrom", "@Q{urn:t}validTo")) {
      final long[] keys = {StoredXml.key(records.wtx, "c"), StoredXml.key(records.wtx, "d"),
          StoredXml.key(records.wtx, "e"), StoredXml.key(records.wtx, "f")};
      delete(records, "Mar", "Jun", keys);
      final String xml = StoredXml.readRecords(records.wtx);
      assertEquals(expand("<c p:validFrom='Jan' p:validTo='Mar'/><c p:validFrom='Jun'/>"),
          xml.substring(0, xml.indexOf("<x")));
      assertTrue(xml.contains(expand("<d q:validFrom='Jan' q:validTo='Mar'/><d q:validFrom='Jun'/>")), xml);
      assertTrue(xml.contains("p:validFrom='soon'") && !xml.contains("p:validTo='" + JsonSplitExample.instant("Jun")),
          xml);
      assertEquals(2, xml.split("<e ", -1).length - 1);
      assertTrue(
          xml.endsWith(expand(
              "<f xmlns:n='urn:t' n:validFrom='Jan' n:validTo='Mar'/>" + "<f xmlns:n='urn:t' n:validFrom='Jun'/>")),
          xml);
    }
  }

  /** The default namespace serves an element; a declaration on the record itself is in scope too. */
  @Test
  @Verifies("VTP-103")
  void aBoundElementCanUseTheDefaultNamespace() {
    try (XmlRecords records =
        store("<r xmlns='urn:t'><c><validFrom>Jan</validFrom></c></r>", "Q{urn:t}validFrom", "Q{urn:t}validTo")) {
      delete(records, "Mar", "Jun", StoredXml.key(records.wtx, "c"));
      assertRecords("<c><validFrom>Jan</validFrom><validTo>Mar</validTo></c><c><validFrom>Jun</validFrom></c>",
          records.wtx);
      records.wtx.moveTo(StoredXml.key(records.wtx, "validTo"));
      assertEquals("urn:t", records.wtx.getNamespaceURI());
    }
    try (XmlRecords records =
        store("<r xmlns='urn:t'><c xmlns=''><validFrom>Jan</validFrom></c></r>", "validFrom", "validTo")) {
      delete(records, "Mar", null, StoredXml.key(records.wtx, "c"));
      assertRecords("<c xmlns=''><validFrom>Jan</validFrom><validTo>Mar</validTo></c>", records.wtx);
    }
  }

  /**
   * A new bound may need a prefix that nothing declares. Each case: the document with the record c,
   * the paths, and why its end cannot be written.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`',
      textBlock = """
          <r><c validFrom='Jan'/></r>                                                             | @validFrom         | @Q{urn:t}validTo | nothing declares the namespace
          <r xmlns='urn:t'><c validFrom='Jan'/></r>                                               | @validFrom         | @Q{urn:t}validTo | an attribute cannot use the default one
          <r xmlns:t='urn:t'><d xmlns:t='urn:o'><c validFrom='Jan'/></d></r>                      | @validFrom         | @Q{urn:t}validTo | its prefix means another one here
          <r><c><t:validFrom xmlns:t='urn:t'>Jan</t:validFrom></c></r>                            | Q{urn:t}validFrom  | Q{urn:t}validTo  | only the other bound declares it
          <r xmlns='urn:o'><c><validFrom xmlns=''>Jan</validFrom></c></r>                         | validFrom          | validTo          | a default namespace is in scope
          """)
  @Verifies("VTP-103")
  void aBoundThatCannotBeWrittenIsRefusedBeforeTheFirstChange(final String document, final String validFrom,
      final String validTo, final String why) {
    try (XmlRecords records = store(document, validFrom, validTo)) {
      final long record = StoredXml.key(records.wtx, "c");
      for (final Runnable needsAnEnd : List.<Runnable>of(() -> delete(records, "Mar", null, record),
          () -> delete(records, "Mar", "Jun", record), () -> update(records, "Mar", null, "Munich", record),
          () -> update(records, null, "Mar", "Munich", record))) {
        final ValidTimeSplitException refusal = assertRefused(records, ValidTimeSplitError.VTP0003, needsAnEnd);
        assertEquals("VTP0003: the record with node key " + record + " has no " + validTo
            + " and no prefix in scope to write one with", refusal.getMessage(), why);
      }
      // A call that writes no end is none of its business.
      assertEquals(0, delete(records, null, "Jan", record).getRecords().size());
      delete(records, null, "Mar", record);
      assertEquals(1, StoredXml.childKeys(records.wtx, parent(records.wtx, StoredXml.key(records.wtx, "c"))).size());
      records.wtx.rollback();
      delete(records, null, null, record);
      assertFalse(records.wtx.moveTo(record));
    }
  }

  private static long parent(final XmlNodeReadOnlyTrx rtx, final long nodeKey) {
    rtx.moveTo(nodeKey);
    return rtx.getParentKey();
  }

  /** The start has the same rule, for the pieces that need one. */
  @Test
  @Verifies("VTP-103")
  void aStartThatCannotBeWrittenIsRefusedToo() {
    try (XmlRecords records =
        store("<r><c validTo='Jul'><city>Berlin</city></c></r>", "@Q{urn:t}validFrom", "@validTo")) {
      for (final Runnable needsAStart : List.<Runnable>of(() -> delete(records, null, "Mar", 2),
          () -> delete(records, "Mar", "Jun", 2), () -> update(records, "Mar", null, "Munich", 2),
          () -> update(records, null, "Mar", "Munich", 2))) {
        final ValidTimeSplitException refusal = assertRefused(records, ValidTimeSplitError.VTP0003, needsAStart);
        assertTrue(String.valueOf(refusal.getMessage()).contains("has no @Q{urn:t}validFrom and no prefix"),
            refusal.getMessage());
      }
      update(records, null, null, "Munich", 2);
      records.wtx.rollback();
      delete(records, "Mar", null, 2);
      assertRecords("<c validTo='Mar'><city>Berlin</city></c>", records.wtx);
    }
  }

  // Which records

  @ParameterizedTest
  @ValueSource(strings = {"text", "comment", "instruction", "attribute", "namespace"})
  @Verifies("VTP-101")
  void aNodeThatIsNoElementIsNoRecord(final String kind) {
    try (XmlRecords records = store("<r><c validFrom='Jan' xmlns:t='urn:t'>text<!--comment--><?p i?></c></r>")) {
      records.wtx.moveTo(2);
      switch (kind) {
        case "attribute" -> records.wtx.moveToAttribute(0);
        case "namespace" -> records.wtx.moveToNamespace(0);
        case "comment" -> {
          records.wtx.moveToFirstChild();
          records.wtx.moveToRightSibling();
        }
        case "instruction" -> records.wtx.moveToLastChild();
        default -> records.wtx.moveToFirstChild();
      }
      final long node = records.wtx.getNodeKey();
      final ValidTimeSplitException refusal =
          assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Sep", null, node));
      assertEquals("VTP0004: the node with node key " + node + " is not an element inside an element",
          refusal.getMessage());
    }
  }

  @Test
  @Verifies("VTP-101")
  @Verifies("VTP-603")
  void aRecordInsideAnotherSelectedOneIsRefused() {
    try (XmlRecords records = store("<r><c validFrom='Jan'><x><d validFrom='Jan'/></x></c><e validFrom='Jan'/></r>")) {
      final long inner = StoredXml.key(records.wtx, "d");
      final long next = StoredXml.key(records.wtx, "e");
      final ValidTimeSplitException refusal =
          assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Sep", null, next, inner, 2));
      assertEquals("VTP0004: the node with node key 2 contains the selected node with the node key " + inner,
          refusal.getMessage());
      assertEquals(2, delete(records, "Mar", null, inner, next).getRecords().size());
    }
  }

  @Test
  @Verifies("VTP-101")
  void aResourceWithoutValidTimeIsRefused() {
    try (XmlRecords records =
        store("<r>" + C1 + "</r>", builder -> ResourceConfiguration.newBuilder(XmlRecords.RESOURCE))) {
      assertRefused(records, ValidTimeSplitError.VTP0005, () -> delete(records, "Jan", null, 2));
      assertRefused(records, ValidTimeSplitError.VTP0005, () -> update(records, "Jan", null, "Munich", 2));
    }
  }

  /** A resource of an earlier version can hold such paths; a new one cannot be created with them. */
  @ParameterizedTest
  @CsvSource({"$.validFrom,$.validTo", "@validFrom,validTo", "@validFrom,@validFrom", "a/b,a/c"})
  @Verifies("VTP-101")
  void aResourceWithOtherPathsIsRefused(final String from, final String to) {
    try (XmlRecords records = store("<r>" + C1 + "</r>")) {
      final ValidTimeSplitException refusal = assertThrows(ValidTimeSplitException.class,
          () -> new XmlValidTimeRecords((InternalXmlNodeTrx) records.wtx, new ValidTimeConfig(from, to)));
      assertEquals(ValidTimeSplitError.VTP0005, refusal.getCode());
      assertTrue(
          String.valueOf(refusal.getMessage()).contains(from) && String.valueOf(refusal.getMessage()).contains(to),
          refusal.getMessage());
    }
  }

  // Order of the errors, arguments

  @Test
  @Verifies("VTP-603")
  void theFirstErrorOfTheOrderIsReported() {
    final ValidTimeSplitPatch namesABound = ValidTimeSplitPatch.forXml("[{\"op\":\"remove\",\"path\":\"@validTo\"}]");
    try (XmlRecords records = store("<r><c validFrom='soon'/>text</r>")) {
      assertRefused(records, ValidTimeSplitError.VTP0004, () -> delete(records, "Jan", null, 2, 4));
      assertThrows(IllegalArgumentException.class, () -> delete(records, "Jan", null, 2, 4, 99));
      assertRefused(records, ValidTimeSplitError.VTP0006,
          () -> ValidTimeSplit.update(records.wtx, new long[] {99}, 0, 1, portion("Jan", null), namesABound));
      records.wtx.moveTo(1);
      records.wtx.insertElementAsFirstChild(new QNm("new"));
      assertEquals(ValidTimeSplitError.VTP0008,
          assertThrows(ValidTimeSplitException.class, () -> delete(records, "Jan", null, 99)).getCode());
    }
    try (XmlRecords records = store("<r>text</r>", builder -> ResourceConfiguration.newBuilder(XmlRecords.RESOURCE))) {
      assertThrows(IllegalArgumentException.class, () -> delete(records, "Jan", null, 99));
      assertRefused(records, ValidTimeSplitError.VTP0005, () -> delete(records, "Jan", null, 2));
    }
  }

  /** A bound that is a child element hides in a path, too. */
  @ParameterizedTest
  @CsvSource({"validFrom,@validFrom,false", "validFrom,validFrom,true", "validFrom,validTo/x,true",
      "validFrom,validTo/@x,true", "validFrom,x/validTo,false", "@validFrom,@validTo,true", "@validFrom,validTo,false",
      "@validFrom,@Q{}validTo,true", "@validFrom,@Q{urn:t}validTo,false", "@validFrom,validFrom/@validTo,false"})
  @Verifies("VTP-203")
  void aPatchThatNamesABoundIsRefusedEvenIfNoRecordIsAffected(final String validFrom, final String path,
      final boolean isRefused) {
    final boolean attributes = validFrom.startsWith("@");
    final String record = attributes
        ? withAttributes("Jan", "Jul", "Berlin", false)
        : withElements("Jan", "Jul", "Berlin", false);
    try (XmlRecords records = store("<r>" + record + "</r>", validFrom, validFrom.replace("From", "To"))) {
      final ValidTimeSplitPatch patch = ValidTimeSplitPatch.forXml("[{\"op\":\"remove\",\"path\":\"" + path + "\"}]");
      final Runnable call = () -> ValidTimeSplit.update(records.wtx, new long[] {2}, 0, 1, portion("Sep", null), patch);
      if (isRefused) {
        final ValidTimeSplitException refusal = assertRefused(records, ValidTimeSplitError.VTP0006, call);
        assertTrue(String.valueOf(refusal.getMessage()).contains("names a bound: " + path), refusal.getMessage());
      } else {
        call.run();
      }
    }
  }

  @Test
  @Verifies("VTP-601")
  @SuppressWarnings("NullAway") // null on purpose
  void theArgumentsAreChecked() {
    try (XmlRecords records = store("<crm>" + C1 + "</crm>")) {
      final ValidTimeRange all = ValidTimeRange.unbounded();
      final long[] keys = {2};
      assertThrows(NullPointerException.class, () -> ValidTimeSplit.delete((XmlNodeTrx) null, keys, 0, 1, all));
      assertThrows(NullPointerException.class, () -> ValidTimeSplit.delete(records.wtx, null, 0, 1, all));
      assertThrows(NullPointerException.class, () -> ValidTimeSplit.delete(records.wtx, keys, 0, 1, null));
      assertThrows(NullPointerException.class, () -> ValidTimeSplit.update(records.wtx, keys, 0, 1, all, null));
      assertThrows(IndexOutOfBoundsException.class, () -> ValidTimeSplit.delete(records.wtx, keys, 0, 2, all));
      final IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class,
          () -> ValidTimeSplit.delete(records.wtx, new long[] {100, 2, 99}, 0, 3, all));
      assertEquals("There is no node with node key 99", refusal.getMessage());
      final ValidTimeSplitPatch forJson = JsonSplitExample.setCity("Munich");
      assertEquals("The patch was compiled for JSON records, and the records are XML",
          assertThrows(IllegalArgumentException.class,
              () -> ValidTimeSplit.update(records.wtx, keys, 0, 1, all, forJson)).getMessage());
      // Nothing of this changed the writer.
      assertEquals(1, delete(records, "Mar", null, 2).getRecords().size());
    }
  }

  @Test
  @Verifies("VTP-601")
  void aPatchForXmlDoesNotFitAJsonRecord() {
    try (JsonRecords records =
        new JsonRecords(directory.resolve("json"), "[{\"validFrom\":\"2026-01-01T00:00:00Z\"}]")) {
      final IllegalArgumentException refusal =
          assertThrows(IllegalArgumentException.class, () -> ValidTimeSplit.update(records.wtx, new long[] {2}, 0, 1,
              ValidTimeRange.unbounded(), setCity("Munich")));
      assertEquals("The patch was compiled for XML records, and the records are JSON", refusal.getMessage());
      assertEquals(1,
          ValidTimeSplit.delete(records.wtx, new long[] {2}, 0, 1, ValidTimeRange.unbounded()).getDeleted());
    }
  }

  // Copies

  /**
   * What an import cannot store and an update can: white space at the ends of a text and alone, an
   * empty comment. Every piece has it, and so has the changed one.
   */
  @ParameterizedTest
  @CsvSource({"false,NONE", "true,ROLLING"})
  @Verifies("VTP-204")
  void everyPieceHasTheContentOfTheRecordNodeByNode(final boolean deweyIds, final HashType hashType) {
    try (
        XmlRecords records = store("<r xmlns='urn:d' xmlns:p='urn:t'>before<c validFrom='Jan' validTo='Jul'/>after</r>",
            builder -> builder.useDeweyIDs(deweyIds).hashType(hashType))) {
      final long record = StoredXml.key(records.wtx, "c");
      writeOddContent(records.wtx, record);
      records.wtx.commit();
      final List<String> original = content(records.wtx, record);
      assertTrue(original.toString().contains("[ lead]") && original.toString().contains("[\n\t ]"),
          original.toString());

      ValidTimeSplit.update(records.wtx, new long[] {record}, 0, 1, portion("Mar", "Jun"), ValidTimeSplitPatch.forXml(
          "[{\"op\":\"add\",\"path\":\"@n\",\"value\":\"1\"},{\"op\":\"remove\",\"path\":\"@n\"}]"));
      records.wtx.commit();
      try (XmlNodeReadOnlyTrx rtx = records.session.beginNodeReadOnlyTrx()) {
        final List<Long> children = StoredXml.childKeys(rtx, 1);
        assertEquals(5, children.size());
        assertEquals("before", StoredXml.read(rtx, children.get(0)));
        for (final long piece : children.subList(1, 4)) {
          assertEquals(original, content(rtx, piece));
        }
        assertEquals("after", StoredXml.read(rtx, children.get(4)));
      }
    }
  }

  private static void writeOddContent(final XmlNodeTrx wtx, final long record) {
    final Consumer<QNm> element = name -> {
      wtx.moveTo(record);
      wtx.moveToLastChild();
      wtx.insertElementAsRightSibling(name);
    };
    wtx.moveTo(record);
    wtx.insertNamespace(new QNm("urn:o", "p", ""));
    wtx.moveTo(record);
    wtx.insertAttribute(new QNm("urn:o", "p", "k"), " a\n'\"<&> ");
    wtx.moveTo(record);
    wtx.insertTextAsFirstChild(" lead");
    wtx.insertCommentAsRightSibling("");
    wtx.insertTextAsRightSibling("\n\t ");
    wtx.insertPIAsRightSibling("target", "data ");
    element.accept(new QNm("urn:o", "p", "one"));
    wtx.insertTextAsFirstChild(" ");
    element.accept(new QNm("urn:t", "q", "two"));
    wtx.insertNamespace(new QNm("urn:t", "q", ""));
    element.accept(new QNm("urn:d", "", "empty"));
    wtx.insertTextAsRightSibling("trail ");
  }

  /** The record node by node, without its two bounds. */
  private static List<String> content(final XmlNodeReadOnlyTrx rtx, final long record) {
    return XmlSubtreeDescription.describe(rtx, record)
                                .stream()
                                .filter(line -> !line.contains("ATTRIBUTE :valid"))
                                .toList();
  }

  @Test
  @Verifies("VTP-204")
  void aDuplicatedIdIsTheConcernOfTheCaller() {
    try (XmlRecords records = store("<r><c xml:id='k' validFrom='Jan'/></r>")) {
      delete(records, "Mar", "Jun", 2);
      assertEquals(2, StoredXml.readRecords(records.wtx).split("xml:id='k'", -1).length - 1);
    }
  }

  /** Runs a call that is refused before the first change and checks that the writer is as it was. */
  private static ValidTimeSplitException assertRefused(final XmlRecords records, final ValidTimeSplitError code,
      final Runnable call) {
    final String before = StoredXml.nodes(records.wtx);
    final long mutations = records.wtx.getMutationSequence();
    final long cursor = records.wtx.getNodeKey();
    final ValidTimeSplitException refusal = assertThrows(ValidTimeSplitException.class, call::run);
    assertEquals(code, refusal.getCode());
    assertEquals(mutations, records.wtx.getMutationSequence());
    assertEquals(cursor, records.wtx.getNodeKey());
    assertEquals(before, StoredXml.nodes(records.wtx));
    return refusal;
  }
}
