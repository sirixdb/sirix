package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.module.Variables;
import io.brackit.query.module.Module;
import io.brackit.query.jdm.Expr;
import io.brackit.query.atomic.Str;
import io.brackit.query.QueryException;
import io.brackit.query.QueryContext;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Signature;
import io.brackit.query.jdm.type.AtomicType;
import io.brackit.query.jdm.type.Cardinality;
import io.brackit.query.jdm.type.SequenceType;
import io.brackit.query.module.Functions;
import io.brackit.query.module.Namespaces;
import io.brackit.query.module.StaticContext;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.compiler.EvaluatedOnceModule;
import io.sirix.query.compiler.optimizer.stats.Histogram;
import io.sirix.query.compiler.optimizer.stats.StatisticsCatalog;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** QRY-813: an updating query is evaluated once. {@code o:tick()} counts how often it is called. */
@Verifies("QRY-813")
final class UpdatingQueryEvaluationTest {

  private static final AtomicInteger TICKS = new AtomicInteger();

  @TempDir
  Path directory;

  private BasicJsonDBStore json;
  private BasicXmlDBStore xml;
  private SirixCompileChain chain;
  private SirixQueryContext context;

  private static final class Tick extends AbstractFunction {
    private Tick() {
      super(new QNm("urn:once", "o", "tick"), new Signature(new SequenceType(AtomicType.INT, Cardinality.One)), true);
    }

    @Override
    public Sequence execute(final StaticContext statics, final QueryContext query, final Sequence[] arguments) {
      return new Int32(TICKS.incrementAndGet());
    }
  }

  @BeforeAll
  static void register() {
    Namespaces.predefine("o", "urn:once");
    Functions.predefine(new Tick());
  }

  @BeforeEach
  void open() {
    TICKS.set(0);
    json = BasicJsonDBStore.newBuilder().location(directory).build();
    xml = BasicXmlDBStore.newBuilder().location(directory).build();
    json.create("j", "r", "[{\"a\":1},2]");
    xml.create("x", "r", new DocumentParser("<r><a/></r>")).close();
    xml.close();
    xml = BasicXmlDBStore.newBuilder().location(directory).build();
    chain = SirixCompileChain.createWithNodeAndJsonStore(xml, json);
    context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xml, json, CommitStrategy.AUTO);
  }

  @AfterEach
  void close() {
    context.close();
    chain.close();
    json.close();
    xml.close();
  }

  /**
   * An updating expression answers nothing, so a second evaluation shows in its side effects only.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "let $t := o:tick() return insert json $t into jn:doc('j','r')|[{\"a\":1},2,1]|1",
      "for $i in (10, 20) return insert json $i + o:tick() into jn:doc('j','r')|[{\"a\":1},2,11,22]|2",
      "if (o:tick() eq 1) then delete json jn:doc('j','r')[0] else insert json 1 idiv 0 into jn:doc('j','r')|[2]|1",
      "(append json o:tick() into jn:doc('j','r'), replace json value of jn:doc('j','r')[1] with o:tick())|[{\"a\":1},2,1]|2",
      "bit:eval(\"let $t := o:tick() return insert json $t into jn:doc('j','r')\")|[{\"a\":1},2,1]|1"})
  void everySideEffectHappensOnce(final String query, final String saved, final int calls) {
    assertEquals("", serialized(query));
    assertEquals(calls, TICKS.get());
    assertEquals(saved, serialized("jn:doc('j','r')"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"let $t := o:tick() return insert node <n/> into xn:doc('x','r')/r",
      "if (o:tick() eq 1) then rename node xn:doc('x','r')/r/a as 'b' else insert node <n/> into (1 idiv 0)"})
  void everySideEffectOfAnXmlUpdateHappensOnce(final String query) {
    assertEquals("", serialized(query));
    assertEquals(1, TICKS.get());
    try (var session = xml.lookup("x").getDatabase().beginResourceSession("r")) {
      assertEquals(2, session.getMostRecentRevisionNumber());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aResultThatIsReadAgainIsNotEvaluatedAgain(final boolean execute) {
    final Query query = new Query(chain, "let $t := o:tick() return insert json $t into jn:doc('j','r')");
    final Sequence result = execute
        ? query.execute(context)
        : query.evaluate(context);
    assertEquals(List.of(), items(result));
    assertEquals(List.of(), items(result));
    context.applyUpdates();
    assertEquals(1, TICKS.get());
    assertEquals("[{\"a\":1},2,1]", serialized("jn:doc('j','r')"));
  }

  /** The query may run again as a whole: each run is one evaluation. */
  @Test
  void everyRunOfACompiledQueryIsOneEvaluation() {
    final Query query = new Query(chain, "let $t := o:tick() return insert json $t into jn:doc('j','r')");
    query.execute(context);
    query.execute(context);
    assertEquals("[{\"a\":1},2,1,2]", serialized("jn:doc('j','r')"));
  }

  /** The second evaluation created the index once more, and left it uncommitted. */
  @ParameterizedTest
  @ValueSource(strings = {
      "let $i := jn:create-name-index(jn:doc('j','r'),'a') return insert json 5 into jn:doc('j','r')",
      "let $i := jn:create-cas-index(jn:doc('j','r'),'xs:integer','/[]/a') return delete json jn:doc('j','r')[1]",
      "let $i := jn:create-path-index(jn:doc('j','r'),'/[]/a') return replace json value of jn:doc('j','r')[1] with 7"})
  void anIndexCreatedWithAnUpdateIsSavedOnceInTheSameRevision(final String query) {
    serialized(query);
    try (var session = json.lookup("j").getDatabase().beginResourceSession("r")) {
      assertTrue(session.getNodeTrx().isEmpty());
      assertEquals(2, session.getMostRecentRevisionNumber());
      assertEquals(1, session.getRtxIndexController(2).getIndexes().getIndexDefs().size());
    }
  }

  /** Estimates that describe the content before the change must not steer a later query. */
  @ParameterizedTest
  @ValueSource(strings = {"insert json 5 into jn:doc('j','r')", "insert node <n/> into xn:doc('x','r')/r"})
  void aSavedChangeDropsTheStatisticsOfItsResource(final String query) {
    final StatisticsCatalog catalog = StatisticsCatalog.getInstance();
    final String database = query.contains("json")
        ? "j"
        : "x";
    final Histogram values = new Histogram.Builder(1).addValue(1).build();
    catalog.put(database, "r", "a", values);
    catalog.put(database, "other", "a", values);
    try {
      serialized(query);
      assertNull(catalog.get(database, "r", "a"));
      assertSame(values, catalog.get(database, "other", "a"));
    } finally {
      catalog.invalidateDatabase(database);
    }
  }

  /** A scan answers something, so it is no part of an updating expression. */
  @Test
  void aScanBesideAnUpdateIsRefused() {
    final String update = "insert json 5 into jn:doc('j','r')";
    for (final String scan : List.of("sum(for $i in jn:doc('j','r')[] return $i.a)",
        "count(for $i in jn:doc('j','r')[] where $i.a gt 0 return $i)",
        "count(distinct-values(for $i in jn:doc('j','r')[] return $i.a))")) {
      for (final String query : List.of("(" + update + ", " + scan + ")", "(" + scan + ", " + update + ")",
          "if (jn:doc('j','r')[1] eq 2) then " + update + " else " + scan,
          "if (jn:doc('j','r')[1] eq 3) then " + scan + " else " + update)) {
        assertRefusedBesideAScan(query);
      }
    }
  }

  private void assertRefusedBesideAScan(final String query) {
    final QueryException failure = assertThrows(QueryException.class, () -> serialized(query), query);
    assertEquals("XUST0001", failure.getCode().getLocalName());
    assertEquals("[{\"a\":1},2]", serialized("jn:doc('j','r')"));
  }

  /** Only the evaluation of the body differs from the query as it was compiled. */
  @Test
  void theRestOfTheQueryIsAsItWasCompiled() {
    final Module compiled = mock(Module.class);
    final Expr body = mock(Expr.class);
    final QNm option = new QNm("option");
    when(compiled.getBody()).thenReturn(body);
    assertSame(compiled, EvaluatedOnceModule.of(compiled));
    when(body.isUpdating()).thenReturn(true);
    when(compiled.getTargetNS()).thenReturn("urn:target");
    when(compiled.getImportedModules()).thenReturn(List.of(compiled));
    when(compiled.getOptions()).thenReturn(Map.of(option, new Str("set")));
    when(compiled.getStaticContext()).thenReturn(mock(StaticContext.class));
    when(compiled.getVariables()).thenReturn(mock(Variables.class));
    final Module module = EvaluatedOnceModule.of(compiled);
    assertEquals("urn:target", module.getTargetNS());
    assertEquals(compiled.getImportedModules(), module.getImportedModules());
    assertEquals(compiled.getOptions(), module.getOptions());
    assertSame(compiled.getStaticContext(), module.getStaticContext());
    assertSame(compiled.getVariables(), module.getVariables());
    module.importModule(compiled);
    verify(compiled).importModule(compiled);
    module.addOption(option, new Str("new"));
    verify(compiled).addOption(option, new Str("new"));

    final Item answer = new Int32(5);
    when(body.evaluate(context, null)).thenReturn(answer);
    assertTrue(module.getBody().isUpdating());
    assertFalse(module.getBody().isVacuous());
    assertSame(answer, module.getBody().evaluate(context, null));
    assertSame(answer, module.getBody().evaluateToItem(context, null));
    when(body.isVacuous()).thenReturn(true);
    assertTrue(module.getBody().isVacuous());
  }

  @Test
  void aQueryThatOnlyReadsStaysLazy() {
    final Sequence result = new Query(chain, "for $i in (10, 20) return $i + o:tick()").execute(context);
    assertEquals(0, TICKS.get());
    assertEquals(List.of("11", "22"), items(result));
    assertEquals(2, TICKS.get());
  }

  private static List<String> items(final Sequence sequence) {
    final List<String> items = new ArrayList<>();
    try (final Iter iterator = sequence.iterate()) {
      for (Item item = iterator.next(); item != null; item = iterator.next()) {
        items.add(item.toString());
      }
    }
    return items;
  }

  private String serialized(final String query) {
    final StringWriter out = new StringWriter();
    new Query(chain, query).serialize(context, new PrintWriter(out, true));
    return out.toString();
  }
}
