package io.sirix.query.function.xml.temporal;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.query.MutationAuthorizer;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code xn:update-valid-time-portion} and {@code xn:delete-valid-time-portion}. {@code 'Jan'}
 * stands for the first instant of that month in 2026, UTC, in every query and result here, and
 * {@code SPLIT} for an update of the first record in the middle of its validity.
 */
final class XmlValidTimeSplitFunctionsTest {
  /** The records have the node keys 2, 8 and 14, and the first new one is 20. */
  private static final String R1 = row("r1", "Jan", "Jul", "Berlin");
  private static final String R2 = row("r2", "May", "Jul", "Berlin");
  private static final String R3 = row("r3", "Aug", "Sep", "Berlin");
  private static final String RECORDS = "xn:doc('crm','customers')/crm/c";
  private static final String MUNICH = "[{'op':'replace','path':'city','value':'Munich'}]";
  private static final String SPLIT =
      "xn:update-valid-time-portion(" + RECORDS + "[?@id eq 'r1'],'Mar','Jun'," + MUNICH + ")";
  private static final String R1_IN_THREE =
      row("r1", "Jan", "Mar", "Berlin") + row("r1", "Mar", "Jun", "Munich") + row("r1", "Jun", "Jul", "Berlin");

  @TempDir
  Path directory;

  private BasicXmlDBStore store;
  private SirixCompileChain chain;

  @BeforeEach
  void open() {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve("crm")));
    create("customers", R1 + R2 + R3);
    openStore();
  }

  private void openStore() {
    store = BasicXmlDBStore.newBuilder().location(directory).build();
    chain = SirixCompileChain.createWithNodeStore(store);
  }

  @AfterEach
  void close() {
    chain.close();
    store.close();
  }

  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-305")
  void anUpdateReturnsTheMappingAndCommits() {
    assertEquals(text("{'operation':'update','baseRevision':1,'revision':2,'committed':true,"
        + "'selected':1,'affected':1,'created':2,'deleted':0,'records':[{'nodeKey':2,'from':'Jan','to':'Jul',"
        + "'portion':{'from':'Mar','to':'Jun'},'pieces':[{'role':'leading','nodeKey':20,'from':'Jan','to':'Mar'},"
        + "{'role':'changed','nodeKey':2,'from':'Mar','to':'Jun'},"
        + "{'role':'trailing','nodeKey':26,'from':'Jun','to':'Jul'}]}]}"), run(SPLIT));
    assertStored(2, R1_IN_THREE + R2 + R3);
    assertNoWriter();
  }

  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-305")
  void aDeleteReturnsTheMappingAndCommits() {
    assertEquals(
        text("{'operation':'delete','baseRevision':1,'revision':2,'committed':true,"
            + "'selected':3,'affected':2,'created':1,'deleted':2,'records':["
            + "{'nodeKey':2,'from':'Jan','to':'Jul','portion':{'from':'Mar','to':'Jul'},'pieces':["
            + "{'role':'leading','nodeKey':20,'from':'Jan','to':'Mar'}]},"
            + "{'nodeKey':8,'from':'May','to':'Jul','portion':{'from':'May','to':'Jul'},'pieces':[]}]}"),
        run("xn:delete-valid-time-portion(" + RECORDS + ",'Mar','Jul')"));
    assertStored(2, row("r1", "Jan", "Mar", "Berlin") + R3);
  }

  @Test
  @Verifies("VTP-601")
  void theMappingCanBeUsedInTheQuery() {
    assertEquals("2 20", run("let $m := " + SPLIT + " return ($m.revision, $m.records[0].pieces[0].nodeKey)"));
  }

  /** Bounds and values are strings, and an attribute of a record becomes one by {@code string()}. */
  @Test
  @Verifies("VTP-601")
  void theBoundsAndThePatchCanBeComputed() {
    run("let $c := " + RECORDS + " return xn:update-valid-time-portion($c[?@id eq 'r1'], string($c[?2]/@validFrom), (),"
        + "[{'op':'add','path':'@was','value':string($c[?1]/city)},{'op':'remove','path':'city'}])");
    assertStored(2,
        row("r1", "Jan", "May", "Berlin") + "<c id='r1' validFrom='May' validTo='Jul' was='Berlin'/>" + R2 + R3);
  }

  /** What is around the call decides neither whether it runs nor how often. */
  @ParameterizedTest
  @ValueSource(strings = {"let $m := SPLIT return 7", "let $m := (for $i in (1) return SPLIT) return 7",
      "let $m := (for $i in (1) return SPLIT) return ($m, $m)", "let $m := (7, SPLIT)[?1] return 7", "[SPLIT]",
      "for $i in (1) return SPLIT", "<r>{SPLIT.revision}</r>",
      "declare function local:f() { SPLIT }; let $m := (local:f(), 7) return ($m, $m)",
      "declare function local:g($a) { 7 }; local:g((for $i in (1) return SPLIT))"})
  @Verifies("VTP-601")
  void aCallRunsExactlyOnce(final String query) {
    run(query.replace("SPLIT", SPLIT));
    assertStored(2, R1_IN_THREE + R2 + R3);
  }

  @ParameterizedTest
  @ValueSource(strings = {"declare variable $m := SPLIT; 7", "declare variable $m := DELETE; 7",
      "(SPLIT, insert nodes <x/> into xn:doc('crm','customers')/crm)",
      "let $m := SPLIT return replace value of node xn:doc('crm','customers')/crm/c[?2]/city with 'Bonn'",
      "let $m := DELETE return delete node xn:doc('crm','customers')/crm/c[?2]/city",
      "let $m := SPLIT return rename node xn:doc('crm','customers')/crm/c[?2]/city as 'town'"})
  @Verifies("VTP-601")
  void aSplitThatCannotBeAloneIsRefusedBeforeTheQueryRuns(final String query) {
    assertRefused("VTP0008",
        query.replace("SPLIT", SPLIT).replace("DELETE", "xn:delete-valid-time-portion(" + RECORDS + ",'Mar','Jun')"));
  }

  @Test
  @Verifies("VTP-601")
  void aLoopIsRefusedAndNamesTheRevisionOfTheFirstSplit() {
    final QueryException refusal = assertThrows(QueryException.class,
        () -> run("for $c in " + RECORDS + " return xn:update-valid-time-portion($c,'Mar','Jun'," + MUNICH + ")"));
    assertEquals(code("VTP0008"), refusal.getCode());
    assertTrue(String.valueOf(refusal.getMessage()).contains("revision 2"), refusal.getMessage());
    assertStored(2, R1_IN_THREE + R2 + R3);
    assertNoWriter();
  }

  @Test
  @Verifies("VTP-601")
  void explicitCommitWaitsForTheCaller() {
    final SirixQueryContext context = context(CommitStrategy.EXPLICIT);
    final String result = evaluate(context, SPLIT);
    assertTrue(result.contains("\"baseRevision\":1,\"revision\":2,\"committed\":false,"), result);
    assertStored(1, R1 + R2 + R3);

    final QueryException refusal = assertThrows(QueryException.class,
        () -> evaluate(context, "xn:delete-valid-time-portion(" + RECORDS + ",(),())"));
    assertEquals(code("VTP0008"), refusal.getCode());

    final XmlNodeTrx writer = session("customers").getNodeTrx().orElseThrow();
    writer.commit();
    writer.close();
    assertStored(2, R1_IN_THREE + R2 + R3);
  }

  @Test
  @Verifies("VTP-601")
  void anExplicitQueryCanCommitItsSplit() {
    evaluate(context(CommitStrategy.EXPLICIT),
        "let $doc := xn:doc('crm','customers') let $m := " + SPLIT + " return sdb:commit($doc)");
    assertStored(2, R1_IN_THREE + R2 + R3);
    session("customers").getNodeTrx().ifPresent(XmlNodeTrx::close);
  }

  /** The XML store drops what was not committed, for a split as for every other explicit update. */
  @ParameterizedTest
  @ValueSource(strings = {SPLIT, "delete node xn:doc('crm','customers')/crm/c[?2]"})
  @Verifies("VTP-601")
  void closingTheStoreDropsWhatWasNotCommitted(final String change) {
    evaluate(context(CommitStrategy.EXPLICIT), change);
    assertTrue(session("customers").getNodeTrx().isPresent());
    chain.close();
    store.close();
    openStore();
    assertStored(1, R1 + R2 + R3);
  }

  @Test
  @Verifies("VTP-601")
  void aSplitNeedsThePermissionToWriteAndLeavesNoTraceWithoutIt() {
    final XmlDBStore readOnly = (XmlDBStore) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] {XmlDBStore.class, MutationAuthorizer.class}, (ignored, method, arguments) -> {
          if (method.getDeclaringClass() == MutationAuthorizer.class) {
            throw new IllegalStateException(method.getName() + " " + arguments[0] + " " + arguments[1]);
          }
          return method.invoke(store, arguments);
        });
    final RuntimeException refusal =
        assertThrows(RuntimeException.class, () -> evaluate(SirixQueryContext.createWithNodeStore(readOnly), SPLIT));
    assertEquals("authorizeWrite crm customers", refusal.getMessage());
    assertNoWriter();
    assertStored(1, R1 + R2 + R3);
  }

  @Test
  @Verifies("VTP-601")
  void itemsTheQueryHoldsKeepTheirRevision() {
    assertEquals(instant("Jan") + " 5", run("let $c := " + RECORDS + "[?1] let $m := " + SPLIT
        + " return (string($c/@validFrom), count(xn:doc('crm','customers')/crm/c))"));
  }

  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-305")
  void anEmptySelectionReturnsZeroCounts() {
    assertEquals(
        text("{'operation':'update','baseRevision':null,'revision':null,'committed':false,"
            + "'selected':0,'affected':0,'created':0,'deleted':0,'records':[]}"),
        run(SPLIT.replace("'r1'", "'nobody'")));
    assertEquals(
        text("{'operation':'delete','baseRevision':null,'revision':null,'committed':false,"
            + "'selected':0,'affected':0,'created':0,'deleted':0,'records':[]}"),
        run("xn:delete-valid-time-portion((),'Mar','Jun')"));
    assertStored(1, R1 + R2 + R3);
  }

  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-305")
  void aSelectionThatIsNotAffectedCreatesNoRevision() {
    final String result = run("xn:delete-valid-time-portion(" + RECORDS + ",'Sep',())");
    assertTrue(result.contains("\"baseRevision\":1,\"revision\":1,\"committed\":false,\"selected\":3,\"affected\":0"),
        result);
    assertStored(1, R1 + R2 + R3);
    assertNoWriter();
  }

  /**
   * The items are of revision 1; revision 2 changed a record that is neither selected nor next to it.
   */
  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-402")
  void olderItemsAreSplitOnTheNewestRevision() {
    run("replace value of node " + RECORDS + "[?3]/city with 'Bonn'");
    final String result = run(SPLIT.replace("'customers'", "'customers',1"));
    assertTrue(result.contains("\"baseRevision\":2,\"revision\":3,"), result);
    assertStored(3, R1_IN_THREE + R2 + R3.replace("Berlin", "Bonn"));
  }

  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-402")
  void aStaleItemIsRefusedAndNothingIsReverted() {
    run("replace value of node " + RECORDS + "[?1]/city with 'Bonn'");
    assertThrows(SirixPreconditionFailedException.class,
        () -> run("xn:delete-valid-time-portion(xn:doc('crm','customers',1)/crm/c,'Mar','Jun')"));
    assertStored(2, R1.replace("Berlin", "Bonn") + R2 + R3);
    assertNoWriter();
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
      "VTP0001 | xn:delete-valid-time-portion(RECORDS,'Mar','Mar') | start",
      "VTP0002 | xn:delete-valid-time-portion((),'Mar','soon') | end",
      "VTP0006 | xn:update-valid-time-portion(RECORDS,'Mar','Jun',()) | patch",
      "VTP0006 | xn:update-valid-time-portion(RECORDS,'Mar','Jun',[{'op':'replace','path':'city','value':7}]) | string",
      "VTP0006 | xn:update-valid-time-portion(RECORDS,'Mar','Jun',[{'op':'replace','path':'/city','value':'x'}]) | no name",
      "VTP0006 | xn:update-valid-time-portion(RECORDS,'Mar','Jun',[{'op':'remove','path':'@validTo'}]) | @validTo",
      "VTP0004 | xn:delete-valid-time-portion(xn:doc('crm','customers')/crm,'Mar','Jun') | node key 1 ",
      "VTP0004 | xn:delete-valid-time-portion(xn:doc('crm','customers'),'Mar','Jun') | node key 0 ",
      "VTP0004 | xn:delete-valid-time-portion(RECORDS/@id,'Mar','Jun') | node key 3 ",
      "VTP0003 | xn:delete-valid-time-portion(RECORDS/city,'Mar','Jun') | node key 6 ",
      "VTP0007 | xn:update-valid-time-portion(RECORDS,'Mar','Jun',[{'op':'remove','path':'zip'}]) | node key 2"})
  @Verifies("VTP-601")
  @Verifies("VTP-603")
  void aRefusalHasItsCodeAndChangesNothing(final String code, final String query, final String named) {
    final QueryException refusal = assertRefused(code, query.replace("RECORDS", RECORDS));
    assertTrue(String.valueOf(refusal.getMessage()).contains(named), refusal.getMessage());
    assertNoWriter();
  }

  /** The writer of a Java caller stays open; what it holds is not committed by a query. */
  @Test
  @Verifies("VTP-601")
  @Verifies("VTP-401")
  void aWriterThatIsOpenIsUsedOnlyWithoutPendingChanges() {
    try (XmlNodeTrx writer = session("customers").beginNodeTrx()) {
      run(SPLIT);
      assertStored(2, R1_IN_THREE + R2 + R3);
      assertFalse(writer.isClosed());

      writer.moveTo(8);
      writer.remove();
      final QueryException refusal =
          assertThrows(QueryException.class, () -> run("xn:delete-valid-time-portion(" + RECORDS + ",(),())"));
      assertEquals(code("VTP0008"), refusal.getCode());
      writer.rollback();
    }
    assertStored(2, R1_IN_THREE + R2 + R3);
  }

  @ParameterizedTest
  @ValueSource(strings = {"<c validFrom='Jan'/>", "7", "{'validFrom':'Jan'}",
      "(xn:doc('crm','customers')/crm/c[?1], xn:doc('crm','other')/crm/c[?1])"})
  @Verifies("VTP-601")
  void whatIsNotAStoredRecordOfOneResourceIsRefused(final String records) {
    create("other", R1);
    final QueryException refusal =
        assertThrows(QueryException.class, () -> run("xn:delete-valid-time-portion(" + records + ",(),())"));
    assertEquals(new QNm("https://sirix.io/xml", "SIRIXDBF0005"), refusal.getCode());
    assertStored(1, R1 + R2 + R3);
    assertStored("other", 1, R1);
    assertNoWriter();
  }

  /** Each library takes the records of its own data model, and one query can use both. */
  @Test
  @Verifies("VTP-601")
  void theFunctionsOfTheTwoLibrariesDoNotTakeEachOthersRecords() {
    final Path orders = directory.resolve("json").resolve("orders");
    Databases.createJsonDatabase(new DatabaseConfiguration(orders));
    try (var database = Databases.openJsonDatabase(orders)) {
      database.createResource(ResourceConfiguration.newBuilder("open").validTimePaths("validFrom", "validTo").build());
      try (var session = database.beginResourceSession("open"); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text("[{'validFrom':'Jan'}]")));
      }
    }
    try (BasicJsonDBStore json = BasicJsonDBStore.newBuilder().location(directory.resolve("json")).build();
        SirixCompileChain both = SirixCompileChain.createWithNodeAndJsonStore(store, json);
        SirixQueryContext context =
            SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(store, json, CommitStrategy.AUTO)) {
      final String order = "jn:doc('orders','open')[]";
      assertNotTaken(both, context, "xn:delete-valid-time-portion(" + order + ",(),())", "https://sirix.io/xml",
          "an XML resource");
      assertNotTaken(both, context, "jn:delete-valid-time-portion(" + RECORDS + ",(),())", JSONFun.JSON_NSURI,
          "a JSON resource");
      assertStored(1, R1 + R2 + R3);
      assertEquals("2 2",
          serialize(new Query(both,
              text("(" + SPLIT + ".revision, jn:delete-valid-time-portion(" + order + ",'Mar',()).revision)")).evaluate(
                  context)));
    }
    assertStored(2, R1_IN_THREE + R2 + R3);
  }

  private static void assertNotTaken(final SirixCompileChain chain, final SirixQueryContext context, final String query,
      final String namespace, final String needed) {
    final QueryException refusal =
        assertThrows(QueryException.class, () -> serialize(new Query(chain, text(query)).evaluate(context)));
    assertEquals(new QNm(namespace, "SIRIXDBF0005"), refusal.getCode());
    assertTrue(String.valueOf(refusal.getMessage()).contains(needed), refusal.getMessage());
  }

  /** The closed read has two answers at the instant of a split, the half-open one has one. */
  @Test
  @Verifies("VTP-202")
  void theInstantOfASplitBelongsToTheLaterPiece() {
    run(SPLIT);
    assertEquals("Berlin Munich",
        run("for $c in xn:valid-at('crm','customers',xs:dateTime('Mar')) return string($c/city)"));
    assertEquals("Munich", run("for $c in xn:open-bitemporal('crm','customers',xs:dateTime('2099-01-01T00:00:00Z'),"
        + "xs:dateTime('Mar')) return string($c/city)"));
  }

  private QueryException assertRefused(final String code, final String query) {
    final QueryException refusal = assertThrows(QueryException.class, () -> run(query));
    assertEquals(code(code), refusal.getCode(), refusal.getMessage());
    assertStored(1, R1 + R2 + R3);
    return refusal;
  }

  private void assertStored(final int head, final String records) {
    assertStored("customers", head, records);
  }

  private void assertStored(final String resource, final int head, final String records) {
    final XmlResourceSession session = session(resource);
    assertEquals(head, session.getMostRecentRevisionNumber());
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, head).build().call();
    assertEquals(text("<crm>" + records + "</crm>"), out.toString(StandardCharsets.UTF_8));
  }

  private void assertNoWriter() {
    assertFalse(session("customers").getNodeTrx().isPresent());
  }

  private String run(final String query) {
    return evaluate(context(CommitStrategy.AUTO), query);
  }

  private String evaluate(final SirixQueryContext context, final String query) {
    return serialize(new Query(chain, text(query)).evaluate(context));
  }

  private static String serialize(final @Nullable Sequence result) {
    final StringWriter out = new StringWriter();
    try (PrintWriter writer = new PrintWriter(out)) {
      new StringSerializer(writer).serialize(result);
    }
    return out.toString();
  }

  private SirixQueryContext context(final CommitStrategy strategy) {
    return SirixQueryContext.createWithNodeStoreAndCommitStrategy(store, strategy);
  }

  private XmlResourceSession session(final String resource) {
    return store.lookup("crm").getDatabase().beginResourceSession(resource);
  }

  private void create(final String resource, final String records) {
    try (var database = Databases.openXmlDatabase(directory.resolve("crm"))) {
      database.createResource(
          ResourceConfiguration.newBuilder(resource).validTimePaths("@validFrom", "@validTo").build());
      try (var session = database.beginResourceSession(resource); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(text("<crm>" + records + "</crm>")));
      }
    }
  }

  private static String row(final String id, final String from, final String to, final String city) {
    return "<c id='" + id + "' validFrom='" + from + "' validTo='" + to + "'><city>" + city + "</city></c>";
  }

  private static QNm code(final String code) {
    return new QNm("https://sirix.io", "sdb", code);
  }

  /** Double quotes for single ones, and the instants for the names of the months. */
  private static String text(final String shorthand) {
    String text = shorthand;
    for (final String month : new String[] {"Jan", "Mar", "May", "Jun", "Jul", "Aug", "Sep"}) {
      text = text.replace("'" + month + "'", "'" + instant(month) + "'");
    }
    return text.replace('\'', '"');
  }

  private static String instant(final String month) {
    return "2026-0" + ("JanFebMarAprMayJunJulAugSep".indexOf(month) / 3 + 1) + "-01T00:00:00Z";
  }
}
