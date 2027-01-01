package io.sirix.query;

import io.brackit.query.Query;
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
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

  /** An updating expression answers nothing, so a second evaluation shows in its side effects only. */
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
  @ValueSource(strings = {
      "let $t := o:tick() return insert node <n/> into xn:doc('x','r')/r",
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
