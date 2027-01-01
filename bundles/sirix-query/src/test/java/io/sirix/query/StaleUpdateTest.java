package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.type.SequenceType;
import io.brackit.query.module.Functions;
import io.brackit.query.module.Namespaces;
import io.brackit.query.module.StaticContext;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBItem;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBNode;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-811: an update never drops a revision it has not seen. {@code t:after($item)} lets another
 * caller commit to the item's resource after the query has read the item.
 */
@Verifies("QRY-811")
final class StaleUpdateTest {

  private static final String JSON = "{\"o\":{\"a\":1,\"b\":2},\"arr\":[1,2,3]}";
  private static final String JSON_ROW = "{\"valid_from\":\"2020-01-01T00:00:00Z\",\"valid_to\":\"2021-01-01T00:00:00Z\",\"n\":1}";
  private static final String XML = "<r><a k=\"v\">text</a><b/></r>";

  private static final String JSON_DOC = "t:after(jn:doc('j','r'))";
  private static final String XML_DOC = "t:after(xn:doc('x','r'))";

  @TempDir
  Path directory;

  private BasicJsonDBStore json;
  private BasicXmlDBStore xml;

  /** Commits through a database handle of its own, as another request or another caller does. */
  private static final class After extends AbstractFunction {
    private After() {
      super(new QNm("urn:stale", "t", "after"), new Signature(SequenceType.ITEM, SequenceType.ITEM), true);
    }

    @Override
    public Sequence execute(final StaticContext context, final QueryContext query, final Sequence[] arguments) {
      if (arguments[0] instanceof JsonDBItem item) {
        commitJson(item.getTrx().getResourceSession().getResourceConfig().getResource());
      } else if (arguments[0] instanceof XmlDBNode node) {
        commitXml(node.getTrx().getResourceSession().getResourceConfig().getResource());
      }
      return arguments[0];
    }

    private static void commitJson(final Path resource) {
      try (final Database<JsonResourceSession> database =
          Databases.openJsonDatabase(resource.getParent().getParent());
          final JsonResourceSession session = database.beginResourceSession(resource.getFileName().toString());
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        if (writer.isObject()) {
          writer.insertObjectRecordAsLastChild("foreign", new NumberValue(7));
        } else {
          writer.insertNumberValueAsLastChild(7);
        }
        writer.commit();
      }
    }

    private static void commitXml(final Path resource) {
      try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(resource.getParent().getParent());
          final XmlResourceSession session = database.beginResourceSession(resource.getFileName().toString());
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertElementAsFirstChild(new QNm("foreign"));
        writer.commit();
      }
    }
  }

  /** {@code t:commit('db/resource')} does the same without reading the resource. */
  private static final class CommitTo extends AbstractFunction {
    private static Path stores;

    private CommitTo() {
      super(new QNm("urn:stale", "t", "commit"), new Signature(SequenceType.ITEM, SequenceType.ITEM), true);
    }

    @Override
    public Sequence execute(final StaticContext context, final QueryContext query, final Sequence[] arguments) {
      final String[] name = arguments[0].toString().split("/");
      final Path resource = stores.resolve(name[0]).resolve("resources").resolve(name[1]);
      if (name[0].equals("x")) {
        After.commitXml(resource);
      } else {
        After.commitJson(resource);
      }
      return new Int32(1);
    }
  }

  @BeforeAll
  static void registerOverlap() {
    Namespaces.predefine("t", "urn:stale");
    Functions.predefine(new After());
    Functions.predefine(new CommitTo());
  }

  @BeforeEach
  void createResources() {
    CommitTo.stores = directory;
    json = BasicJsonDBStore.newBuilder().location(directory).build();
    xml = BasicXmlDBStore.newBuilder().location(directory).build();
    json.create("j", "r", JSON);
    xml.create("x", "r", new DocumentParser(XML)).close();
    xml.close();
    xml = BasicXmlDBStore.newBuilder().location(directory).build();
  }

  @AfterEach
  void closeStores() {
    json.close();
    xml.close();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "insert json {'new':1} into $d",
      "insert json {'new':1} into $d.o",
      "insert json 9 into $d.arr",
      "insert json 9 into $d.arr at position 1",
      "append json 9 into $d.arr",
      "replace json value of $d.o with 9",
      "replace json value of $d.arr[1] with 9",
      "replace json value of sdb:select-item($d, 4) with 9",
      "rename json $d.o as 'renamed'",
      "delete json $d.o",
      "delete json $d.arr[0]",
      "jn:create-cas-index($d,'xs:integer','/arr/[]')",
      "jn:create-name-index($d,'a')",
      "jn:create-path-index($d,'/arr/[]')",
      "sdb:commit($d)",
      "sdb:commit($d.o)"})
  void aChangeOfTheNewestJsonRevisionIsRefusedOnceAnotherCallerHasCommitted(final String change) {
    assertConflict("let $d := " + JSON_DOC + " return " + change, "j", "r");
    assertTrue(json.lookup("j").getDatabase().beginResourceSession("r").getNodeTrx().isEmpty(), "a writer is left");
    assertEquals("{\"o\":{\"a\":1,\"b\":2},\"arr\":[1,2,3],\"foreign\":7}", serialized("jn:doc('j','r')"));
    assertEquals(2, newest("jn:doc('j','r')"));
    assertWriterReleased("jn:doc('j','r')");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "insert node <n/> into $d/r",
      "insert nodes <n/> as first into $d/r",
      "insert nodes <n/> as last into $d/r",
      "insert nodes <n/> before $d/r/b",
      "insert nodes <n/> after $d/r/b",
      "insert nodes attribute {'m'} {'w'} into $d/r/a",
      "replace node $d/r/b with <n/>",
      "replace value of node $d/r/a with 'new'",
      "replace value of node $d/r/a/@k with 'new'",
      "replace value of node $d/r/a/text() with 'new'",
      "rename node $d/r/b as 'n'",
      "delete node $d/r/a",
      "xn:create-cas-index($d,'xs:string','/r/a')",
      "xn:create-name-index($d,())",
      "xn:create-path-index($d,'/r/a')",
      "sdb:commit($d)"})
  void aChangeOfTheNewestXmlRevisionIsRefusedOnceAnotherCallerHasCommitted(final String change) {
    assertConflict("let $d := " + XML_DOC + " return " + change, "x", "r");
    assertTrue(xml.lookup("x").getDatabase().beginResourceSession("r").getNodeTrx().isEmpty(), "a writer is left");
    assertEquals("<r><foreign/><a k=\"v\">text</a><b/></r>", serialized("xn:doc('x','r')"));
    assertEquals(2, newest("xn:doc('x','r')"));
    assertWriterReleased("xn:doc('x','r')");
  }

  /** The functions whose index needs a period or a projection, on a resource that has them. */
  @ParameterizedTest
  @ValueSource(strings = {
      "jn:create-valid-time-index($d)",
      "jn:create-projection-index($d,'/[]',('/[]/n'),('long'))",
      "jn:create-temporal-aggregate-index($d,'/[]','n','sum(n)')"})
  void anIndexIsNotCreatedOnAStaleRevision(final String change) {
    createRows();
    if (change.contains("create-valid-time")) {
      // The resource got one when it was created.
      run("let $d := jn:doc('p','rows') let $v := jn:drop-valid-time-index($d) return sdb:commit($d)");
      reopenStores();
    }
    if (change.contains("aggregate")) {
      run("let $d := jn:doc('p','rows') let $v := jn:create-valid-time-index($d) "
          + "let $p := jn:create-projection-index($d,'/[]',('/[]/n','/[]/valid_from','/[]/valid_to'),"
          + "('long','string','string')) return sdb:commit($d)");
      reopenStores();
    }
    final int before = newest("jn:doc('p','rows')");
    assertConflict("let $d := t:after(jn:doc('p','rows')) return " + change, "p", "rows");
    assertEquals(before + 1, newest("jn:doc('p','rows')"));
    assertEquals("2", serialized("count(jn:doc('p','rows')[])"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"jn:drop-valid-time-index($d)", "jn:drop-projection-index($d)",
      "jn:drop-temporal-aggregate-index($d)"})
  void anIndexIsNotDroppedOnAStaleRevision(final String change) {
    createRows();
    run("let $d := jn:doc('p','rows') let $v := jn:create-valid-time-index($d) "
        + "let $p := jn:create-projection-index($d,'/[]',('/[]/n','/[]/valid_from','/[]/valid_to'),"
        + "('long','string','string')) return sdb:commit($d)");
    reopenStores();
    if (change.contains("aggregate")) {
      run("jn:create-temporal-aggregate-index(jn:doc('p','rows'),'/[]','n','sum(n)')");
      run("sdb:commit(jn:doc('p','rows'))");
      reopenStores();
    }
    final int before = newest("jn:doc('p','rows')");
    assertConflict("let $d := t:after(jn:doc('p','rows')) return " + change, "p", "rows");
    assertEquals(before + 1, newest("jn:doc('p','rows')"));
    assertEquals("2", serialized("count(jn:doc('p','rows')[])"));
  }

  @ParameterizedTest
  @EnumSource(CommitStrategy.class)
  void theCommitStrategyDoesNotMatter(final CommitStrategy strategy) {
    final QueryException failure = assertThrows(QueryException.class,
        () -> run(strategy, "insert json {'new':1} into " + JSON_DOC));
    assertEquals("SIRIXDBF0008", failure.getCode().getLocalName());
    assertEquals(2, newest("jn:doc('j','r')"));
    assertWriterReleased("jn:doc('j','r')");
  }

  /** The caller bound the item and did not say that its revision was asked for. */
  @Test
  void anItemACallerBoundWithoutNamingItsRevisionIsRefused() {
    final JsonDBItem item = json.lookup("j").getDocument("r");
    run("insert json {'foreign':7} into jn:doc('j','r')");
    final QueryException failure =
        assertThrows(QueryException.class, () -> runWith(item, "insert json {'new':1} into $$"));
    assertEquals("SIRIXDBF0008", failure.getCode().getLocalName());
    assertEquals("{\"o\":{\"a\":1,\"b\":2},\"arr\":[1,2,3],\"foreign\":7}", serialized("jn:doc('j','r')"));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "jn:doc('j','r',1)",
      "jn:open('j','r',sdb:timestamp(jn:doc('j','r')))"})
  void aNamedJsonRevisionIsTheStartOfTheChange(final String named) {
    run("insert json {'new':1} into t:after(" + named + ")");
    assertEquals("{\"o\":{\"a\":1,\"b\":2},\"arr\":[1,2,3],\"new\":1}", serialized("jn:doc('j','r')"));
    assertEquals(3, newest("jn:doc('j','r')"));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "xn:doc('x','r',1)",
      "xn:open('x','r',sdb:timestamp(xn:doc('x','r')))"})
  void aNamedXmlRevisionIsTheStartOfTheChange(final String named) {
    run("let $d := t:after(" + named + ") return insert nodes <n/> as last into $d/r");
    assertEquals("<r><a k=\"v\">text</a><b/><n xmlns=\"\"/></r>", serialized("xn:doc('x','r')"));
    assertEquals(3, newest("xn:doc('x','r')"));
  }

  /** What is read through an item has the origin of the item, also where a reader of its own is opened. */
  @ParameterizedTest
  @ValueSource(strings = {
      "let $o := jn:doc('j','r',1).o.a return replace json value of jn:doc('j','r',1).o.a with 9",
      "let $d := jn:doc('j','r',1) return replace json value of sdb:select-item($d, 4) with 9"})
  void whatIsReachedFromANamedRevisionStartsFromIt(final String query) {
    foreignJson();
    run(query);
    assertEquals(3, newest("jn:doc('j','r')"));
    assertTrue(!serialized("jn:doc('j','r')").contains("foreign"));
  }

  @Test
  void aRevisionReachedThroughTheHistoryIsTheStartOfTheChange() {
    foreignJson();
    run("insert json {'new':1} into jn:previous(jn:doc('j','r'))");
    assertEquals("{\"o\":{\"a\":1,\"b\":2},\"arr\":[1,2,3],\"new\":1}", serialized("jn:doc('j','r')"));
    foreignXml();
    run("insert nodes <n/> as last into xn:doc('x','r')/r/previous::node()");
    assertEquals("<r><a k=\"v\">text</a><b/><n xmlns=\"\"/></r>", serialized("xn:doc('x','r')"));
  }

  /** The newest revision at the end of a history walk was not named. */
  @ParameterizedTest
  @ValueSource(strings = {
      "jn:last(jn:doc('j','r',1))",
      "jn:next(jn:doc('j','r',1))",
      "jn:all-times(jn:doc('j','r'))",
      "jn:future(jn:doc('j','r',1))"})
  void theNewestRevisionOfAHistoryWalkIsNotANamedOne(final String walk) {
    foreignJson();
    final QueryException failure = assertThrows(QueryException.class,
        () -> run("for $v in " + walk + " where sdb:revision($v) eq 2 return insert json {'new':1} into t:after($v)"));
    assertEquals("SIRIXDBF0008", failure.getCode().getLocalName());
    assertEquals(3, newest("jn:doc('j','r')"));
  }

  @Test
  void theHistoryOfAnItemNamesEveryRevisionButTheNewest() {
    run("replace json value of jn:doc('j','r').o.a with 5");
    final String change = "for $v in sdb:item-history(jn:doc('j','r',1).o.a) where sdb:revision($v) eq %d "
        + "return replace json value of t:after($v) with 6";
    final QueryException failure = assertThrows(QueryException.class, () -> run(change.formatted(2)));
    assertEquals("SIRIXDBF0008", failure.getCode().getLocalName());
    assertEquals("{\"o\":{\"a\":5,\"b\":2},\"arr\":[1,2,3],\"foreign\":7}", serialized("jn:doc('j','r')"));
    run(change.formatted(1));
    assertEquals("{\"o\":{\"a\":6,\"b\":2},\"arr\":[1,2,3]}", serialized("jn:doc('j','r')"));
  }

  @Test
  void everyChangeOfANamedRevisionIsApplied() {
    foreignJson();
    run("let $d := jn:doc('j','r',1) return (insert json {'new':1} into $d, replace json value of $d.o with 9, "
        + "insert json 4 into $d.arr, delete json $d.arr[0])");
    assertEquals("{\"o\":9,\"arr\":[2,3,4],\"new\":1}", serialized("jn:doc('j','r')"));
    assertEquals(3, newest("jn:doc('j','r')"));
    foreignXml();
    run("let $d := xn:doc('x','r',1) return (insert nodes <n/> as last into $d/r, "
        + "replace value of node $d/r/a with 'new', delete node $d/r/b)");
    assertEquals("<r><a k=\"v\">new</a><n xmlns=\"\"/></r>", serialized("xn:doc('x','r')"));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "insert json {'new':1} into jn:doc('j','r'), insert json {'old':1} into jn:doc('j','r',1)",
      "insert json {'old':1} into jn:doc('j','r',1), insert json {'new':1} into jn:doc('j','r')",
      "insert nodes <n/> into xn:doc('x','r')/r, insert nodes <o/> into xn:doc('x','r',1)/r",
      "insert nodes <o/> into xn:doc('x','r',1)/r, insert nodes <n/> into xn:doc('x','r')/r"})
  void changesThatStartFromTwoRevisionsAreRefusedTogether(final String changes) {
    foreignJson();
    foreignXml();
    final QueryException failure = assertThrows(QueryException.class, () -> run("(" + changes + ")"));
    assertEquals("SIRIXDBF0009", failure.getCode().getLocalName());
    assertEquals(2, newest("jn:doc('j','r')"));
    assertEquals(2, newest("xn:doc('x','r')"));
    assertWriterReleased("jn:doc('j','r')");
    assertWriterReleased("xn:doc('x','r')");
  }

  /** Commits of the writer the change is applied with are not foreign. */
  @Test
  void commitsOfTheSameWriterDoNotMakeAnItemStale() {
    final JsonDBItem item = json.lookup("j").getDocument("r");
    try (final JsonNodeTrx writer = item.getTrx().getResourceSession().beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertObjectRecordAsLastChild("own", new NumberValue(5));
      writer.commit();
      runWith(item, "insert json {'new':1} into $$");
    }
    assertEquals("{\"o\":{\"a\":1,\"b\":2},\"arr\":[1,2,3],\"own\":5,\"new\":1}", serialized("jn:doc('j','r')"));
  }

  @Test
  void anIndexAndAnUpdateOfOneQueryAreSavedTogether() {
    run("let $d := jn:doc('j','r') let $i := jn:create-name-index($d,'a') return insert json {'new':1} into $d");
    assertEquals("{\"o\":{\"a\":1,\"b\":2},\"arr\":[1,2,3],\"new\":1}", serialized("jn:doc('j','r')"));
    assertEquals(2, newest("jn:doc('j','r')"));
  }

  /** The value a change writes is as old as the revision it was read from. */
  @ParameterizedTest
  @ValueSource(strings = {
      "let $v := t:after(jn:doc('j','r')).o.a return replace json value of jn:doc('j','r').o.a with $v + 1",
      "let $n := count(t:after(jn:doc('j','r')).arr[]) return insert json $n into jn:doc('j','r').arr",
      "let $v := t:after(jn:last(jn:doc('j','r',1))).o.a return replace json value of jn:doc('j','r').o.a with $v + 1",
      "let $v := jn:doc('j','r').o.a, $f := t:commit('j/r') return replace json value of jn:doc('j','r').o.a with $v + 1",
      "let $v := sdb:most-recent-revision(jn:doc('j','r',1)), $f := t:commit('j/r') "
          + "return insert json {'of':$v} into jn:doc('j','r')",
      "let $v := jn:doc('j','r').o.a, $f := t:commit('j/r') let $d := jn:doc('j','r') "
          + "let $i := jn:create-name-index($d,'a') return replace json value of $d.o.a with $v + 1"})
  void aJsonChangeComputedFromAnOverwrittenRevisionIsRefused(final String query) {
    assertConflict(query, "j", "r");
    assertEquals("{\"o\":{\"a\":1,\"b\":2},\"arr\":[1,2,3],\"foreign\":7}", serialized("jn:doc('j','r')"));
    assertEquals(2, newest("jn:doc('j','r')"));
    assertWriterReleased("jn:doc('j','r')");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "let $v := string(t:after(xn:doc('x','r'))/r/a) return replace value of node xn:doc('x','r')/r/a with $v",
      "let $n := count(t:after(xn:doc('x','r'))/r/*) return replace value of node xn:doc('x','r')/r/a with $n",
      "let $v := xn:open('x','r',()), $f := t:commit('x/r') return delete node xn:doc('x','r')/r/b"})
  void anXmlChangeComputedFromAnOverwrittenRevisionIsRefused(final String query) {
    assertConflict(query, "x", "r");
    assertEquals("<r><foreign/><a k=\"v\">text</a><b/></r>", serialized("xn:doc('x','r')"));
    assertEquals(2, newest("xn:doc('x','r')"));
    assertWriterReleased("xn:doc('x','r')");
  }

  /** The value comes out of an index or a scan that opens the resource itself. */
  @ParameterizedTest
  @ValueSource(strings = {
      "count(for $i in jn:doc('p','rows')[] where $i.n eq 1 return $i)",
      "string-join(for $i in jn:doc('p','rows')[] where $i.n eq 1 return string($i.n), ',')",
      "sum(for $i in jn:doc('p','rows')[] return $i.n)",
      "sum(for $i in jn:doc('p','rows')[] return $i.n) + 1",
      "count(for $i in jn:doc('p','rows')[] where $i.n gt 0 return $i)",
      "string-join(for $i in jn:doc('p','rows')[] order by $i.n descending return string($i.n), ',')",
      "sum(for $i in jn:doc('p','rows')[] let $k := $i.n group by $k return count($i))",
      "count(jn:valid-at('p','rows',xs:dateTime('2020-06-01T00:00:00Z')))"})
  void aValueAnIndexOrAScanAnsweredIsAsOldAsItsRevision(final String value) {
    createRows();
    run("let $d := jn:doc('p','rows') let $i := jn:create-cas-index($d,'xs:integer','/[]/n') return sdb:commit($d)");
    reopenStores();
    assertConflict("let $v := " + value + ", $f := t:commit('p/rows') return insert json $v into jn:doc('p','rows')",
        "p", "rows");
    assertEquals("2", serialized("count(jn:doc('p','rows')[])"));
  }

  /** A query that names a point in time gets the value of then, and may write it into the newest revision. */
  @Test
  void aValueAnIndexAnsweredForAPointInTimeIsNotStale() {
    createRows();
    run("let $d := jn:doc('p','rows') let $i := jn:create-cas-index($d,'xs:integer','/[]/n') return sdb:commit($d)");
    reopenStores();
    final String timestamp;
    try (final var reader = json.lookup("p").getDatabase().beginResourceSession("rows").beginNodeReadOnlyTrx()) {
      timestamp = reader.getRevisionTimestamp().toString();
    }
    run("insert json {'n':1} into jn:doc('p','rows')");
    final String rows = "count(for $i in jn:open('p','rows',xs:dateTime('" + timestamp
        + "'))[] where $i.n eq 1 return $i)";
    assertEquals("1", serialized(rows));
    run("let $v := " + rows + ", $f := t:commit('p/rows') return insert json {'then':$v} into jn:doc('p','rows')");
    assertEquals("1", serialized("for $i in jn:doc('p','rows')[] where exists($i.then) return $i.then"));
  }

  /** As above, for the rows, the groups and the values a projection answers without the documents. */
  @ParameterizedTest
  @ValueSource(strings = {
      "sum(for $i in jn:doc('p','rows')[] return $i.n)",
      "count(for $i in jn:doc('p','rows')[] where $i.n gt 0 return $i)",
      "string-join(for $i in jn:doc('p','rows')[] where $i.n gt 0 return string($i.n), ',')",
      "sum(for $i in jn:doc('p','rows')[] where $i.n gt 0 return $i.n)",
      "string-join(for $i in jn:doc('p','rows')[] where $i.n gt 0 order by $i.n descending return string($i.n), ',')",
      "count(for $i in jn:doc('p','rows')[] where $i.n gt 0 order by $i.n return $i)",
      "string-join(for $i in jn:doc('p','rows')[] let $k := $i.n group by $k "
          + "return string(sum($i.n)), ',')"})
  void aValueAProjectionAnsweredIsAsOldAsItsRevision(final String value) {
    createRows();
    run("let $d := jn:doc('p','rows') let $i := jn:create-projection-index($d,'/[]',('/[]/n'),('long')) "
        + "return sdb:commit($d)");
    reopenStores();
    assertConflict("let $v := " + value + ", $f := t:commit('p/rows') return insert json $v into jn:doc('p','rows')",
        "p", "rows");
    assertEquals("2", serialized("count(jn:doc('p','rows')[])"));
  }

  @Test
  void whatACallerBoundCountsOnceTheQueryReadsIt() {
    final JsonDBItem item = json.lookup("j").getDocument("r");
    foreignJson();
    for (final String read : List.of("$$", "$bound")) {
      final QueryException failure = assertThrows(QueryException.class,
          () -> evaluate(CommitStrategy.AUTO, (read.equals("$$")
              ? ""
              : "declare variable $bound external; ") + "let $v := " + read
              + ".o.a return replace json value of jn:doc('j','r').o.a with $v + 1", context -> {
                context.setContextItem(item);
                context.bind(new QNm("bound"), item);
              }));
      assertEquals("SIRIXDBF0008", failure.getCode().getLocalName(), read);
    }
    runWith(item, "replace json value of jn:doc('j','r').o.a with 5");
    assertEquals("{\"o\":{\"a\":5,\"b\":2},\"arr\":[1,2,3],\"foreign\":7}", serialized("jn:doc('j','r')"));
  }

  @Test
  void aNestedEvaluationReadsForTheQueryThatCallsIt() {
    final String change = "replace json value of jn:doc('j','r').o.a with ";
    for (final String query : List.of(
        "bit:eval(\"let $v := t:after(jn:doc('j','r')).o.a return " + change + "$v + 1\")",
        "let $v := t:after(jn:doc('j','r')).o.a return bit:eval(\"" + change + "9\")",
        "let $v := bit:eval(\"t:after(jn:doc('j','r')).o.a\") return " + change + "$v + 1")) {
      final int before = newest("jn:doc('j','r')");
      assertThrows(QueryException.class, () -> run(query), query);
      assertEquals(before + 1, newest("jn:doc('j','r')"), query);
      assertEquals("1", serialized("jn:doc('j','r').o.a"), query);
    }
  }

  /** What the query saved itself, what it named and what it read elsewhere does not refuse a change. */
  @ParameterizedTest
  @ValueSource(strings = {
      "let $v := jn:doc('j','r').o.a let $c := sdb:commit(jn:doc('j','r')) "
          + "return replace json value of jn:doc('j','r').o.a with $v + 1",
      "let $v := string(xn:doc('x','r')/r/a) "
          + "let $e := bit:eval(\"insert nodes <own/> as last into xn:doc('x','r')/r\") "
          + "return (replace value of node xn:doc('x','r')/r/a with $v, "
          + "replace json value of jn:doc('j','r').o.a with 2)",
      "let $v := jn:doc('j','r').o.a let $e := bit:eval(\"replace json value of jn:doc('j','r').o.a with 1\") "
          + "return replace json value of jn:doc('j','r').o.a with $v + 1",
      "let $v := t:after(jn:doc('j','r',1)).o.a return replace json value of jn:doc('j','r').o.a with $v + 1",
      "let $v := t:after(jn:doc('p','rows'))[0].n return replace json value of jn:doc('j','r').o.a with $v + 1",
      "let $v := jn:doc('j','r').o.a, $f := t:commit('j/r') return insert json 3 into jn:doc('p','rows')"})
  void readingAnOlderRevisionRefusesOnlyChangesThatWouldLoseOne(final String query) {
    createRows();
    run(query);
    if (!query.contains("into jn:doc('p'")) {
      assertEquals("2", serialized("jn:doc('j','r').o.a"));
    }
  }

  /** A context that serves one query after the other starts each of them anew. */
  @Test
  void theReadsOfAnEarlierQueryDoNotCount() {
    final SirixQueryContext context =
        SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xml, json, CommitStrategy.AUTO);
    final SirixCompileChain chain = SirixCompileChain.createWithNodeAndJsonStore(xml, json);
    new Query(chain, "t:after(jn:doc('j','r')).o.a").evaluate(context);
    new Query(chain, "replace json value of jn:doc('j','r').o.a with 5").evaluate(context);
    assertEquals("{\"o\":{\"a\":5,\"b\":2},\"arr\":[1,2,3],\"foreign\":7}", serialized("jn:doc('j','r')"));
  }

  /** What a query reads once more is not forgotten, and what it read before its own commit neither. */
  @ParameterizedTest
  @ValueSource(strings = {
      "let $o := jn:doc('j','r').o.a, $v := jn:doc('p','rows')[0].n, $f := t:commit('p/rows') "
          + "return insert json $v into jn:doc('p','rows')",
      "let $n := jn:doc('j','r').o.a, $f := t:commit('j/r'), $m := jn:doc('j','r').o.a "
          + "return insert json {'sum':$n + $m} into jn:doc('j','r')",
      "let $v := jn:doc('j','r').o.a let $e := bit:eval(\"insert json {'own':1} into jn:doc('j','r')\"), "
          + "$f := t:commit('j/r') return replace json value of jn:doc('j','r').o.a with $v + 1",
      "let $v := string(xn:doc('x','r')/r/a) "
          + "let $e := bit:eval(\"insert nodes <own/> as last into xn:doc('x','r')/r\"), $f := t:commit('x/r') "
          + "return replace value of node xn:doc('x','r')/r/a with $v"})
  void whatWasReadStaysReadUntilTheEndOfTheQuery(final String query) {
    createRows();
    final QueryException failure = assertThrows(QueryException.class, () -> run(query));
    assertEquals("SIRIXDBF0008", failure.getCode().getLocalName());
  }

  /** The older of two revisions counts, also if it is read last. */
  @Test
  void anOlderBoundItemReadAfterTheNewestRevisionIsRefused() {
    final JsonDBItem item = json.lookup("j").getDocument("r");
    foreignJson();
    final QueryException failure = assertThrows(QueryException.class, () -> runWith(item,
        "let $n := jn:doc('j','r').o.a let $v := $$.o.a return insert json {'sum':$n + $v} into jn:doc('j','r')"));
    assertEquals("SIRIXDBF0008", failure.getCode().getLocalName());
  }

  /** What the query wrote itself is not something it has read. */
  @Test
  void aChangeOfANamedRevisionDoesNotCountAsRead() {
    run("let $e := bit:eval(\"let $i := jn:create-name-index(jn:doc('j','r',1),'a') "
        + "return insert json {'own':1} into jn:doc('j','r',1)\"), $f := t:commit('j/r') "
        + "return insert json {'new':1} into jn:doc('j','r')");
    assertEquals("{\"o\":{\"a\":1,\"b\":2},\"arr\":[1,2,3],\"own\":1,\"foreign\":7,\"new\":1}", serialized("jn:doc('j','r')"));
  }

  /** The rows of a sorted scan are items of the revision the query named. */
  @Test
  void aRowOfAScanStartsFromTheNamedRevision() {
    createRows();
    run("t:after(jn:doc('p','rows'))");
    run("for $i in jn:doc('p','rows',1)[] where $i.n ge 1 order by $i.n return replace json value of $i.n with 5");
    assertEquals("1", serialized("count(jn:doc('p','rows')[])"));
    assertEquals("5", serialized("jn:doc('p','rows')[0].n"));
    final QueryException failure = assertThrows(QueryException.class, () -> run("for $i in t:after(jn:doc('p','rows'))[] "
        + "where $i.n ge 1 order by $i.n return replace json value of $i.n with 6"));
    assertEquals("SIRIXDBF0008", failure.getCode().getLocalName());
  }

  /** An index answers items of the revision the query named. */
  @Test
  void anItemAnIndexFoundStartsFromTheNamedRevision() {
    createRows();
    run("let $d := jn:doc('p','rows') let $i := jn:create-cas-index($d,'xs:integer','/[]/n') return sdb:commit($d)");
    reopenStores();
    run("t:after(jn:doc('p','rows'))");
    run("for $i in jn:doc('p','rows',2)[] where $i.n eq 1 return replace json value of $i.n with 5");
    assertEquals("1", serialized("count(jn:doc('p','rows')[])"));
    assertEquals("5", serialized("jn:doc('p','rows')[0].n"));
    final QueryException failure = assertThrows(QueryException.class, () -> run("for $i in jn:doc('p','rows')[] "
        + "where $i.n eq 5 return replace json value of t:after($i).n with 6"));
    assertEquals("SIRIXDBF0008", failure.getCode().getLocalName());
  }

  /** A scan of an item the caller bound reads at the revision of the item, named or not. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aScanOfABoundItemHasTheOriginOfTheItem(final boolean named) {
    createRows();
    final JsonDBItem rows = named
        ? json.lookup("p").getDocument("rows", 1)
        : json.lookup("p").getDocument("rows");
    run("t:after(jn:doc('p','rows'))");
    for (final String scan : List.of("sum(for $i in $d[] return $i.n)", "count(for $i in $d[] where $i.n eq 1 return $i)",
        "(for $i in $d[] where $i.n eq 1 order by $i.n return $i.n)")) {
      final String query = "declare variable $d external; let $v := " + scan
          + " return insert json $v into jn:doc('p','rows')";
      if (named) {
        evaluate(CommitStrategy.AUTO, query, context -> context.bind(new QNm("d"), rows));
      } else {
        final QueryException failure = assertThrows(QueryException.class,
            () -> evaluate(CommitStrategy.AUTO, query, context -> context.bind(new QNm("d"), rows)), scan);
        assertEquals("SIRIXDBF0008", failure.getCode().getLocalName(), scan);
      }
    }
  }

  private void foreignJson() {
    run("t:after(jn:doc('j','r'))");
  }

  private void foreignXml() {
    run("t:after(xn:doc('x','r'))");
  }

  private void createRows() {
    run("jn:store('p','rows','[" + JSON_ROW + "]',{'validFromPath':'valid_from','validToPath':'valid_to'})");
  }

  private void assertConflict(final String query, final String database, final String resource) {
    final int evaluated = newest((database.equals("x") ? "xn" : "jn") + ":doc('" + database + "','" + resource + "')");
    final QueryException failure = assertThrows(QueryException.class, () -> run(query));
    assertEquals("sdb:SIRIXDBF0008", failure.getCode().getPrefix() + ":" + failure.getCode().getLocalName());
    final RevisionConflictException conflict = assertInstanceOf(RevisionConflictException.class, failure);
    assertEquals(database, conflict.databaseName());
    assertEquals(resource, conflict.resourceName());
    assertEquals(evaluated, conflict.revision());
    assertEquals(evaluated + 1, conflict.newestRevision());
    for (final String part : new String[] {database, resource, "revision " + evaluated, "revision " + (evaluated + 1)}) {
      assertTrue(failure.getMessage().contains(part), failure.getMessage());
    }
  }

  private void assertWriterReleased(final String document) {
    // A writer left behind would be committed, or would keep the next one waiting.
    reopenStores();
    assertEquals(2, newest(document));
    run(document.startsWith("jn")
        ? "insert json {'next':1} into " + document
        : "insert node <next/> into " + document + "/r");
    assertEquals(3, newest(document));
  }

  private void reopenStores() {
    closeStores();
    json = BasicJsonDBStore.newBuilder().location(directory).build();
    xml = BasicXmlDBStore.newBuilder().location(directory).build();
  }

  private int newest(final String document) {
    return Integer.parseInt(serialized("sdb:most-recent-revision(" + document + ")"));
  }

  private void run(final String query) {
    run(CommitStrategy.AUTO, query);
  }

  private void run(final CommitStrategy strategy, final String query) {
    evaluate(strategy, query, context -> {
    });
  }

  private void runWith(final JsonDBItem item, final String query) {
    evaluate(CommitStrategy.AUTO, query, context -> context.setContextItem(item));
  }

  private void evaluate(final CommitStrategy strategy, final String query, final Consumer<SirixQueryContext> prepare) {
    final SirixQueryContext context =
        SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xml, json, strategy);
    prepare.accept(context);
    new Query(SirixCompileChain.createWithNodeAndJsonStore(xml, json), query).evaluate(context);
  }

  private String serialized(final String query) {
    final SirixQueryContext context =
        SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xml, json, CommitStrategy.AUTO);
    final StringWriter out = new StringWriter();
    new Query(SirixCompileChain.createWithNodeAndJsonStore(xml, json), query).serialize(context, new PrintWriter(out));
    return out.toString();
  }
}
