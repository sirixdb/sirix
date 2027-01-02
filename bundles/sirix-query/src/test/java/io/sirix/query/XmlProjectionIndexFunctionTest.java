package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexType;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.XmlProjectionOracle;
import io.sirix.query.json.ProjectionSpec;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.PrintStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-911: {@code xn:create-projection-index}, {@code xn:find-} and
 * {@code xn:drop-projection-index}.
 */
@Verifies("QRY-911")
final class XmlProjectionIndexFunctionTest {

  private static final String ORDERS = "<orders><order id='1'><total>7.5</total><who>Ann</who></order>"
      + "<order id='2'><total>3</total><who>Bob</who></order></orders>";
  private static final String FIELDS = "('/orders/order/@id','/orders/order/total','/orders/order/who')";
  private static final String TYPES = "('long','double','string')";
  private static final String DOC = "let $doc := xn:doc('db','r') ";
  private static final String CREATE = "xn:create-projection-index($doc,'/orders/order'," + FIELDS + "," + TYPES + ")";

  @TempDir
  Path directory;

  private BasicXmlDBStore store;
  private SirixCompileChain chain;
  private SirixQueryContext ctx;

  @BeforeEach
  void open() {
    store = BasicXmlDBStore.newBuilder().location(directory).buildPathSummary(true).build();
    chain = SirixCompileChain.createWithNodeStore(store);
    ctx = SirixQueryContext.createWithNodeStore(store);
    ProjectionIndexCatalog.clearCache();
  }

  @AfterEach
  void close() {
    ctx.close();
    chain.close();
    store.close();
  }

  private void load(final String xml) {
    store.create("db", "r", new DocumentParser(xml));
  }

  private String run(final String query) {
    final var out = new ByteArrayOutputStream();
    new Query(chain, query).serialize(ctx, new PrintStream(out, true, StandardCharsets.UTF_8));
    return out.toString(StandardCharsets.UTF_8);
  }

  /** Runs an update once; serializing would evaluate an updating FLWOR expression again. */
  private void update(final String query) {
    new Query(chain, query).evaluate(ctx);
  }

  private void create() {
    update(DOC + "let $i := " + CREATE + " return sdb:commit($doc)");
  }

  @Test
  void createdIndexHoldsTheRowsOfTheDocument() {
    load(ORDERS);
    create();
    withIndexes(2, definitions -> assertEquals(1, definitions.size()));
  }

  @Test
  void theFunctionReturnsTheDefinitionAndCommitsNothing() {
    load(ORDERS);
    assertTrue(run(DOC + "return " + CREATE).startsWith("<index type=\"PROJECTION\" dbType=\"XML\" id=\"0\">"));
    withIndexes(1, definitions -> assertTrue(definitions.isEmpty()));
  }

  @Test
  void fieldsWithoutTypesAreStrings() {
    load(ORDERS);
    update(DOC + "let $i := xn:create-projection-index($doc,'/orders/order'," + FIELDS + ") return sdb:commit($doc)");
    assertEquals("0", run(DOC + "return xn:find-projection-index($doc,'/orders/order'," + FIELDS + ")"));
    withIndexes(2,
        definitions -> assertTrue(definitions.getFirst()
                                             .getProjectionFieldTypes()
                                             .stream()
                                             .allMatch(type -> type.toString().contains("string"))));
  }

  @Test
  void sameShapeIsReusedAndAnotherShapeIsAnotherIndex() {
    load(ORDERS);
    create();
    create();
    update(DOC + "let $i := xn:create-projection-index($doc,'//order','//order/who','string') return sdb:commit($doc)");
    withIndexes(4, definitions -> assertEquals(2, definitions.size()));
    assertEquals("0", run(DOC + "return xn:find-projection-index($doc,'/orders/order'," + FIELDS + ")"));
    assertEquals("1", run(DOC + "return xn:find-projection-index($doc,'//order','//order/who')"));
    assertEquals("-1", run(DOC + "return xn:find-projection-index($doc,'//order','//order/total')"));
  }

  @Test
  void droppingRemovesTheIndexFromTheNextRevisionOnly() {
    load(ORDERS);
    create();
    update(DOC + "let $i := xn:create-projection-index($doc,'//order','//order/who','string') return sdb:commit($doc)");
    update(DOC + "return sdb:commit(xn:drop-projection-index($doc, 0))");
    withIndexes(4, definitions -> assertEquals(List.of(1), definitions.stream().map(IndexDef::getID).toList()));
    withIndexes(3, definitions -> assertEquals(2, definitions.size()));
    update(DOC + "return sdb:commit(xn:drop-projection-index($doc))");
    withIndexes(5, definitions -> assertTrue(definitions.isEmpty()));
    assertThrows(QueryException.class, () -> run(DOC + "return xn:drop-projection-index($doc, 7)"));
  }

  @Test
  void sortColumnsGiveASortedView() {
    load(ORDERS);
    update(DOC + "let $i := xn:create-projection-index($doc,'/orders/order'," + FIELDS + "," + TYPES
        + ",('/orders/order/who','/orders/order/@id')) return sdb:commit($doc)");
    withIndexes(2, definitions -> assertNotNull(definitions.getFirst().getProjectionSortedSpec()));
  }

  @Test
  void prefixesAreThoseOfTheQueryAndDoNotCount() {
    load("<a:orders xmlns:a='urn:o'><a:order><a:who>Ann</a:who></a:order><order><who>Bob</who></order></a:orders>");
    final String urn = "declare namespace p='urn:o'; ";
    update(urn + DOC + "let $i := xn:create-projection-index($doc,'/p:orders/p:order','/p:orders/p:order/p:who') "
        + "return sdb:commit($doc)");
    withIndexes(2, definitions -> assertEquals(1, definitions.size()));
    assertEquals("0", run("declare namespace q='urn:o'; " + DOC
        + "return xn:find-projection-index($doc,'/q:orders/q:order','/q:orders/q:order/q:who')"));
    assertEquals("-1", run("declare namespace p='urn:other'; " + DOC
        + "return xn:find-projection-index($doc,'/p:orders/p:order','/p:orders/p:order/p:who')"));
    assertEquals("0", run("declare default element namespace 'urn:o'; " + DOC
        + "return xn:find-projection-index($doc,'/orders/order','/orders/order/who')"));
    assertEquals("0", run(DOC + "return xn:find-projection-index($doc,"
        + "'namespace z=\"urn:o\"; /z:orders/z:order','namespace z=\"urn:o\"; /z:orders/z:order/z:who')"));
    assertThrows(QueryException.class,
        () -> run(DOC + "return xn:find-projection-index($doc,'/none:orders','/none:orders/none:order')"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"'/orders/order/@id','/orders/order/@id','long'", "'/orders/order','/orders/who','string'",
      "'/orders/order','/orders/order','string'", "'/orders/order',(),()",
      "'/orders/order',('/orders/order/who','/orders/order/who'),('string','string')",
      "'/orders/order','/orders/order/who',('string','long')", "'/orders/order','/orders/order/who','colour'",
      "'/orders/order','/orders/order/../who','string'", "'orders/order','orders/order/who','string'",
      "'/orders/order[','/orders/order/who','string'", "'/u:orders','/u:orders/order','string'"})
  void aRefusedDeclarationTouchesNoTransaction(final String arguments) {
    load(ORDERS);
    final String call = DOC + "return xn:create-projection-index($doc," + arguments + ")";
    assertThrows(QueryException.class, () -> run(call));
    try (final var database = Databases.openXmlDatabase(directory.resolve("db"));
        final var session = database.beginResourceSession("r")) {
      assertFalse(session.hasRunningNodeWriteTrx());
    }
    create();
  }

  @Test
  void indexBuiltByTheLoadEqualsOneCreatedAfterwards() {
    final StringBuilder xml = new StringBuilder("<orders>");
    for (int order = 0; order < 3_000; order++) {
      xml.append("<order id='")
         .append(order)
         .append("'><total>")
         .append(order % 7)
         .append(".5</total><who>w")
         .append(order % 11)
         .append("</who></order>");
    }
    xml.append("</orders>");
    store.create("db", "r", new DocumentParser(xml.toString()), new ProjectionSpec("/orders/order",
        List.of("/orders/order/@id", "/orders/order/total", "/orders/order/who"), List.of("long", "double", "string")));
    withIndexes(1, definitions -> assertEquals(1, definitions.size()));
    assertEquals("0", run(DOC + "return xn:find-projection-index($doc,'/orders/order'," + FIELDS + ")"));
  }

  @Test
  void aRefusedDeclarationForTheLoadCreatesNothing() {
    assertThrows(IllegalArgumentException.class, () -> store.create("db", "r", new DocumentParser(ORDERS),
        new ProjectionSpec("/orders/order", List.of("/orders/who"), List.of("string"))));
    assertFalse(Files.exists(directory.resolve("db")));
  }

  @Test
  void aFailedLoadLeavesNoIndexBehind() {
    final var spec = new ProjectionSpec("/orders/order", List.of("/orders/order/who"), List.of("string"));
    assertThrows(RuntimeException.class,
        () -> store.create("db", "r", new DocumentParser("<orders><order><who>x</order>"), spec));
    store.create("db", "r", new DocumentParser(ORDERS), spec);
    withIndexes(1, definitions -> assertEquals(1, definitions.size()));
  }

  /** The projection definitions of a revision; each index is compared with its document. */
  private void withIndexes(final int revision, final Consumer<List<IndexDef>> check) {
    try (final var database = Databases.openXmlDatabase(directory.resolve("db"));
        final var session = database.beginResourceSession("r")) {
      final List<IndexDef> definitions = session.getRtxIndexController(revision)
                                                .getIndexes()
                                                .getIndexDefs()
                                                .stream()
                                                .filter(definition -> definition.getType() == IndexType.PROJECTION)
                                                .toList();
      definitions.forEach(definition -> XmlProjectionOracle.assertIndex(session, revision, definition, "function"));
      check.accept(definitions);
    }
  }
}
