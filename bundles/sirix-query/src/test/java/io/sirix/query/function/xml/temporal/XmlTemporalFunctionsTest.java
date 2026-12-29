package io.sirix.query.function.xml.temporal;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Iter;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.StoreTextFiles;
import io.sirix.access.ValidTimeConfig;
import io.sirix.access.XmlValidTimePaths;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBCollection;
import io.sirix.query.node.XmlDBNode;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** {@code xn:valid-at}, {@code xn:open-bitemporal} and the bound readers for XML (QRY-910). */
@Verifies("QRY-910")
final class XmlTemporalFunctionsTest {
  /** The example of the requirement. */
  private static final String PRICES =
      "<prices>" + "<price id='1' validFrom='2026-01-01T00:00:00Z' validTo='2026-07-01T00:00:00Z'>95</price>"
          + "<price id='2' validFrom='2026-07-01T00:00:00Z'>99</price>"
          + "<price id='3' validFrom='soon' validTo='2026-03-01T00:00:00Z'>90</price><price id='4'>80</price></prices>";
  private static final String FEBRUARY = "2026-02-01T00:00:00Z";
  private static final String JULY = "2026-07-01T00:00:00Z";
  /** Every case in which a temporal function finds no document, for either prefix. */
  private static final List<String> ABSENT_DOCUMENT_CALLS = List.of(
      // A transaction time before the first commit of a resource that has one.
      "%s:open-bitemporal('db','prices',xs:dateTime('2020-01-01T00:00:00Z'),xs:dateTime('" + FEBRUARY + "'))",
      // A resource whose only revision is the internal empty one.
      "%s:open-bitemporal('db','empty',xs:dateTime('" + XmlValidTimeFixture.LATEST + "'),xs:dateTime('" + FEBRUARY
          + "'))",
      "%s:valid-at('db','empty',xs:dateTime('" + FEBRUARY + "'))",
      // A resource that does not exist.
      "%s:open-bitemporal('db','absent',xs:dateTime('" + XmlValidTimeFixture.LATEST + "'),xs:dateTime('" + FEBRUARY
          + "'))",
      "%s:valid-at('db','absent',xs:dateTime('" + FEBRUARY + "'))");

  @TempDir
  Path directory;

  private XmlValidTimeFixture fixture;

  @BeforeEach
  void createFixture() {
    fixture = new XmlValidTimeFixture(directory.resolve("stores"));
  }

  private void storePrices() {
    fixture.store(PRICES, XmlValidTimeFixture.ATTRIBUTES);
  }

  @Test
  void theExampleOfTheRequirement() {
    storePrices();
    assertEquals("1 3", fixture.openBitemporal(FEBRUARY));
    assertEquals("1 3", fixture.validAt(FEBRUARY));
    assertEquals("2", fixture.openBitemporal(JULY));
    assertEquals("1 2", fixture.validAt(JULY));
    assertEquals("2", fixture.openBitemporal("2027-01-01T00:00:00Z"));
    assertEquals("2", fixture.validAt("2027-01-01T00:00:00Z"));
  }

  @Test
  void theResultIsTheElementItself() {
    storePrices();
    assertEquals("90", fixture.query(
        "for $r in xn:valid-at('db','prices',xs:dateTime('" + FEBRUARY + "')) where $r/@id = '3' return string($r)"));
    assertEquals("prices", fixture.query("for $r in xn:valid-at('db','prices',xs:dateTime('" + JULY
        + "')) where $r/@id = '1' return local-name($r/..)"));
    // Consuming one result while moving through others leaves both where they were.
    assertEquals("11 13 31 33",
        fixture.query("for $a in xn:valid-at('db','prices',xs:dateTime('" + FEBRUARY
            + "')) for $b in xn:open-bitemporal('db','prices',xs:dateTime('" + XmlValidTimeFixture.LATEST
            + "'),xs:dateTime('" + FEBRUARY + "')) return concat($a/@id,$b/@id)"));
  }

  @Test
  void anEarlierTransactionTimeAnswersTheRevisionOfThatTime() {
    storePrices();
    // Revision 2: record 1 ends earlier and a record is added before it; revision 3 removes record 3.
    fixture.edit(wtx -> {
      moveToRecord(wtx, "1");
      wtx.moveToAttributeByName(new QNm("validTo"));
      wtx.setValue("2026-01-15T00:00:00Z");
      moveToRecord(wtx, "1");
      wtx.insertElementAsLeftSibling(new QNm("price"));
      final long added = wtx.getNodeKey();
      wtx.insertAttribute(new QNm("id"), "5");
      wtx.moveTo(added);
      wtx.insertAttribute(new QNm("validFrom"), "2026-01-20T00:00:00Z");
    });
    fixture.edit(wtx -> {
      moveToRecord(wtx, "3");
      wtx.remove();
    });

    assertEquals("5", fixture.validAt(FEBRUARY));
    assertEquals("5", fixture.openBitemporal(FEBRUARY));
    final String first = fixture.committed(1).toString();
    assertEquals("1 3", fixture.openBitemporal(first, FEBRUARY));
    assertEquals("1 3", fixture.openBitemporal(fixture.committed(2).minusNanos(1_000).toString(), FEBRUARY));
    assertEquals("5 3", fixture.openBitemporal(fixture.committed(2).toString(), FEBRUARY));
    assertEquals("5 3", fixture.openBitemporal(fixture.committed(3).minusNanos(1_000).toString(), FEBRUARY));
    assertEquals("5", fixture.openBitemporal(fixture.committed(3).toString(), FEBRUARY));
    // The bounds are read in the revision of the element, not in the latest one.
    assertEquals("2026-07-01T00:00:00Z", fixture.query("for $r in xn:open-bitemporal('db','prices'," + "xs:dateTime('"
        + first + "'),xs:dateTime('" + FEBRUARY + "')) where $r/@id = '1' return xs:string(sdb:valid-to($r))"));
    assertThrows(QueryException.class, () -> fixture.openBitemporal("2020-01-01T00:00:00Z", FEBRUARY));
  }

  /**
   * A point after the last commit selects the revision current at the call, also on a store that
   * answered the same point before the commit.
   */
  @Test
  void aCommitIsVisibleAtATransactionTimeThatWasReadBefore() {
    storePrices();
    final String query = "for $r in xn:open-bitemporal('db','prices',xs:dateTime('" + XmlValidTimeFixture.LATEST
        + "'),xs:dateTime('" + FEBRUARY + "')) return string($r/@id)";
    final String opened =
        "count(xn:open('db','prices',xs:dateTime('" + XmlValidTimeFixture.LATEST + "'))/prices/price)";
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(fixture.location()).build();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      assertEquals("1 3", XmlValidTimeFixture.evaluate(chain, context, query));
      assertEquals("4", XmlValidTimeFixture.evaluate(chain, context, opened));
      final XmlDBCollection collection = (XmlDBCollection) store.lookup("db");
      // The store's own session: closing it would close the store's readers with it.
      final var session = collection.getDatabase().beginResourceSession("prices");
      try (final XmlNodeTrx wtx = session.beginNodeTrx()) {
        moveToRecord(wtx, "3");
        wtx.remove();
        wtx.commit();
      }
      assertEquals("1", XmlValidTimeFixture.evaluate(chain, context, query));
      assertEquals("3", XmlValidTimeFixture.evaluate(chain, context, opened));
    }
  }

  /** The scan sees the uncommitted changes of the writer its document belongs to. */
  @Test
  void aWriterViewSeesItsOwnChanges() {
    storePrices();
    final XmlValidTimePaths paths = XmlValidTimePaths.of(new ValidTimeConfig("@validFrom", "@validTo"));
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(fixture.location()).build()) {
      final XmlDBCollection collection = (XmlDBCollection) store.lookup("db");
      try (final var session = collection.getDatabase().beginResourceSession("prices");
          final XmlNodeTrx wtx = session.beginNodeTrx()) {
        wtx.moveToDocumentRoot();
        final var scan =
            XmlValidTimeScan.sequence(new XmlDBNode(wtx, collection), Instant.parse(FEBRUARY), paths, false);
        assertEquals(List.of("1", "3"), ids(scan.iterate()));
        moveToRecord(wtx, "4");
        wtx.insertAttribute(new QNm("validTo"), "2026-02-01T00:00:00Z");
        moveToRecord(wtx, "1");
        wtx.remove();
        assertEquals(List.of("3", "4"), ids(scan.iterate()));
        wtx.rollback();
      }
    }
  }

  @Test
  void theBoundReadersReturnTheParsedBound() {
    fixture.store(
        "<r><p id='1' validFrom='2026-01-01T02:00:00+02:00' validTo='x'><q validFrom='2026-05-01T00:00:00.000001Z'/>t</p></r>",
        XmlValidTimeFixture.ATTRIBUTES);
    final String first = "xn:doc('db','prices')/r/p";
    assertEquals("2026-01-01T00:00:00Z", fixture.query("xs:string(sdb:valid-from(" + first + "))"));
    assertEquals("true", fixture.query("sdb:valid-from(" + first + ") eq xs:dateTime('2026-01-01T00:00:00Z')"));
    // Unparseable, missing, on an element that is no record, and on nodes that are no elements.
    assertEquals("0", fixture.query("count(sdb:valid-to(" + first + "))"));
    assertEquals("0", fixture.query("count(sdb:valid-to(" + first + "/q))"));
    assertEquals("1", fixture.query("count(sdb:valid-from(" + first + "/q))"));
    assertEquals("0", fixture.query("count(sdb:valid-from(" + first + "/text()))"));
    assertEquals("0", fixture.query("count(sdb:valid-from(" + first + "/@validFrom))"));
    assertEquals("0", fixture.query("count(sdb:valid-from(xn:doc('db','prices')))"));
  }

  @Test
  void theBoundReadersFollowTheConfiguredChildren() {
    fixture.store(
        "<r><p validFrom='2020-01-01T00:00:00Z'><validTo>2026-02-<b>01</b>T00:00:00Z</validTo>"
            + "<validFrom>2026-01-01T00:00:00Z</validFrom><validFrom>2027-01-01T00:00:00Z</validFrom></p></r>",
        XmlValidTimeFixture.CHILDREN);
    assertEquals("2026-01-01T00:00:00Z", fixture.query("xs:string(sdb:valid-from(xn:doc('db','prices')/r/p))"));
    assertEquals("2026-02-01T00:00:00Z", fixture.query("xs:string(sdb:valid-to(xn:doc('db','prices')/r/p))"));
  }

  /**
   * One text means the same in both models: as a start, as an end and as the bound a reader answers.
   */
  @ParameterizedTest
  @ValueSource(strings = {"2026-02-01T00:00:00Z", "2026-02-01T00:00:00.000Z", "2026-02-01T00:00:00.000001Z",
      "2026-02-01T00:00:00.000000001Z", "2026-01-31T19:00:00-05:00", "2026-02-01T24:00:00Z", "2026-02-01T00:00Z",
      "2026-02-30T00:00:00Z", "2026-02-01T00:00:60Z", "2026-02-01T00:00:00", "2026-02-01", "2026-02-01t00:00:00z",
      "0000-01-01T00:00:00Z", "+123456-01-01T00:00:00Z", "-0044-03-15T00:00:00Z", "", " 2026-02-01T00:00:00Z", "null"})
  void aBoundReadsAsInJson(final String text) {
    fixture.store("<r><p id='from' validFrom='" + text + "'/><p id='to' validTo='" + text + "'/></r>",
        XmlValidTimeFixture.ATTRIBUTES);
    final String readers =
        "for $r in %s return concat($r%sid,':',xs:string(sdb:valid-from($r)),'|'," + "xs:string(sdb:valid-to($r)))";
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory.resolve("json")).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      XmlValidTimeFixture.evaluate(chain, context,
          "jn:store('db','prices','[{\"id\":\"from\",\"validFrom\":\"" + text + "\"},{\"id\":\"to\",\"validTo\":\""
              + text
              + "\"}]',{'validFromPath':'validFrom','validToPath':'validTo','autoCreateValidTimeIndex':false()})");
      for (final String point : List.of("0001-01-01T00:00:00Z", "2026-01-31T23:59:59.999999Z", FEBRUARY,
          "2026-02-01T00:00:00.000001Z", "2026-02-01T00:00:01Z", "2026-02-02T00:00:00Z", "9999-01-01T00:00:00Z")) {
        final String at = "valid-at('db','prices',xs:dateTime('" + point + "'))";
        final String open = "open-bitemporal('db','prices',xs:dateTime('" + XmlValidTimeFixture.LATEST
            + "'),xs:dateTime('" + point + "'))";
        assertEquals(jsonIds(chain, context, at), fixture.validAt(point), point);
        assertEquals(jsonIds(chain, context, open), fixture.openBitemporal(point), point);
      }
      assertEquals(
          XmlValidTimeFixture.evaluate(chain, context, readers.formatted("jn:doc('db','prices')[]", "."))
                             .replace("\"", ""),
          fixture.query(readers.formatted("xn:doc('db','prices')/r/p", "/@")).replace("\"", ""));
    }
  }

  /** The error is the one {@code jn:} raises, word for word. */
  @Test
  void aResourceWithoutPathsRaisesTheErrorOfJson() {
    fixture.query("xn:store('db','prices'," + PRICES + ")");
    final String json;
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory.resolve("json")).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      XmlValidTimeFixture.evaluate(chain, context, "jn:store('db','prices','[]')");
      json = requireNonNull(assertThrows(QueryException.class, () -> XmlValidTimeFixture.evaluate(chain, context,
          "jn:valid-at('db','prices',xs:dateTime('" + FEBRUARY + "'))")).getMessage());
    }
    assertTrue(json.contains("valid time configuration"), json);
    assertEquals(json, assertThrows(QueryException.class, () -> fixture.validAt(FEBRUARY)).getMessage());
    assertEquals(json, assertThrows(QueryException.class, () -> fixture.openBitemporal(FEBRUARY)).getMessage());
    assertEquals("0", fixture.query("count(for $r in xn:doc('db','prices')/prices/price return sdb:valid-from($r))"));
  }

  /**
   * QRY-910: where a temporal function finds no document it raises what the {@code jn:} function of
   * the same name raises, in every case that reaches it.
   */
  @Test
  @Verifies("QRY-910")
  void anAbsentDocumentRaisesTheErrorOfJson() {
    storePrices();
    try (final var database = Databases.openXmlDatabase(fixture.location().resolve(XmlValidTimeFixture.DATABASE))) {
      createEmptyResource(database, "@validFrom", "@validTo");
    }
    final Path jsonLocation = directory.resolve("json");
    final List<RuntimeException> expected = new ArrayList<>();
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(jsonLocation).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      XmlValidTimeFixture.evaluate(chain, context, "jn:store('db','prices','[{\"id\":\"1\"}]',"
          + "{'validFromPath':'validFrom','validToPath':'validTo','autoCreateValidTimeIndex':false()})");
      createEmptyResource(store.lookup("db").getDatabase(), "validFrom", "validTo");
      for (final String call : ABSENT_DOCUMENT_CALLS) {
        expected.add(assertThrows(RuntimeException.class,
            () -> XmlValidTimeFixture.evaluate(chain, context, call.formatted("jn"))));
      }
    }
    for (int i = 0; i < ABSENT_DOCUMENT_CALLS.size(); i++) {
      final String call = ABSENT_DOCUMENT_CALLS.get(i);
      final RuntimeException raised = assertThrows(RuntimeException.class, () -> fixture.query(call.formatted("xn")));
      final RuntimeException json = expected.get(i);
      assertEquals(json.getClass(), raised.getClass(), call);
      assertEquals(withoutStoreLocation(requireNonNull(json.getMessage()), jsonLocation),
          withoutStoreLocation(requireNonNull(raised.getMessage()), fixture.location()), call);
    }
  }

  /** A resource whose only revision is the internal empty one: created and never written. */
  private static void createEmptyResource(final Database<?> database, final String from, final String to) {
    assertTrue(database.createResource(ResourceConfiguration.newBuilder("empty").validTimePaths(from, to).build()));
  }

  /** The refusal to open an unknown resource names its path, which differs between the two stores. */
  private static String withoutStoreLocation(final String message, final Path location) {
    return message.replace(location.toString(), "");
  }

  /**
   * CONF-112: a resource created before the paths were checked stays usable. The functions that need
   * the paths name the one they cannot read; the bound readers answer nothing, as before.
   */
  @Test
  @Verifies("CONF-112")
  void aResourceWithAPathOfAnEarlierVersionIsRefusedByNameAndStaysReadable() throws IOException {
    storePrices();
    final Path settings = fixture.location()
                                 .resolve(XmlValidTimeFixture.DATABASE)
                                 .resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                                 .resolve(XmlValidTimeFixture.RESOURCE)
                                 .resolve(ResourceConfiguration.ResourcePaths.CONFIG_BINARY.getPath());
    final String written = StoreTextFiles.readSettings(settings);
    final String earlier = written.replace("\"@validFrom\"", "\"$.validFrom\"");
    assertNotEquals(written, earlier);
    StoreTextFiles.writeSettings(settings, earlier);

    for (final Executable call : List.<Executable>of(() -> fixture.validAt(FEBRUARY),
        () -> fixture.openBitemporal(FEBRUARY))) {
      final QueryException refused = assertThrows(QueryException.class, call);
      final String message = requireNonNull(refused.getMessage());
      assertTrue(message.contains("'$.validFrom'"), message);
    }
    assertEquals("0", fixture.query("count(for $r in xn:doc('db','prices')/prices/price return sdb:valid-from($r))"));
    assertEquals("0", fixture.query("count(for $r in xn:doc('db','prices')/prices/price return sdb:valid-to($r))"));
  }

  @Test
  void anUnknownCollectionIsAnError() {
    storePrices();
    for (final String call : List.of("xn:valid-at('absent','prices',",
        "xn:open-bitemporal('absent','prices',xs:dateTime('" + FEBRUARY + "'),")) {
      final QueryException refused =
          assertThrows(QueryException.class, () -> fixture.query(call + "xs:dateTime('" + FEBRUARY + "'))"));
      final String message = requireNonNull(refused.getMessage());
      assertTrue(message.contains("absent"), message);
    }
  }

  private static String jsonIds(final SirixCompileChain chain, final SirixQueryContext context, final String call) {
    return XmlValidTimeFixture.evaluate(chain, context, "for $r in jn:" + call + " return $r.id").replace("\"", "");
  }

  private static List<String> ids(final Iter records) {
    final List<String> ids = new ArrayList<>();
    for (XmlDBNode record; (record = (XmlDBNode) records.next()) != null;) {
      ids.add(record.getAttribute(new QNm("id")).getValue().stringValue());
    }
    records.close();
    return ids;
  }

  private static void moveToRecord(final XmlNodeTrx wtx, final String id) {
    wtx.moveToDocumentRoot();
    wtx.moveToFirstChild();
    wtx.moveToFirstChild();
    do {
      final long record = wtx.getNodeKey();
      if (wtx.moveToAttributeByName(new QNm("id"))) {
        final boolean found = wtx.getValue().equals(id);
        wtx.moveTo(record);
        if (found) {
          return;
        }
      }
    } while (wtx.moveToRightSibling());
    throw new AssertionError("no record " + id);
  }
}
