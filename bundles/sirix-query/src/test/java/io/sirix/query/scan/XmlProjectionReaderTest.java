package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.compiler.optimizer.Optimizer;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.module.StaticContext;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.compiler.optimizer.SirixOptimizer;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBNode;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * QRY-912, item 4: which way of its plan answers a query, and when the index has to decline. Ways
 * are numbered in the order of the plan, which XmlProjectionPlanTest checks; -1 is the document.
 */
@Verifies("QRY-912")
@TestInstance(Lifecycle.PER_CLASS)
final class XmlProjectionReaderTest {

  /** Every cell has a value of its type in the plain form, or is missing; record 4 has no s. */
  private static final String PLAIN = """
      <rs><r id="1"><n>a</n><s>10</s><d>1.5</d><b>true</b></r><r id="2"><n>b</n><s>2</s><d>0.1</d><b>false</b></r>\
      <r id="3"><n>a</n><s>-4</s><d>0.2</d><b>true</b></r><r id="4"><n></n><d>7</d></r></rs>""";

  /** The numbers can be read, but their texts are not the plain form. */
  private static final String PADDED = """
      <rs><r id="1"><n>a</n><s> 10</s><d>1.50</d><b>true</b></r><r id="2"><n>b</n><s>2</s><d>0.1</d></r></rs>""";

  /** One cell of s, and one of d, is no number. */
  private static final String NO_NUMBER = """
      <rs><r id="1"><n>a</n><s>x</s><d>1.5</d></r><r id="2"><n>b</n><s>2</s><d/></r></rs>""";

  /** Added as doubles these give 2^53, added exactly 2^53 + 2. */
  private static final String LARGE =
      """
          <rs><r id="1"><n>a</n><s>9007199254740992</s></r><r id="2"><n>a</n><s>1</s></r><r id="3"><n>a</n><s>1</s></r></rs>""";

  @TempDir
  static Path directory;

  private BasicXmlDBStore store;
  private BasicJsonDBStore jsonStore;
  private SirixCompileChain chain;
  private SirixQueryContext ctx;
  private XmlProjectionReader reader;

  @BeforeAll
  void load() {
    store = BasicXmlDBStore.newBuilder().location(directory).buildPathSummary(true).build();
    jsonStore = BasicJsonDBStore.newBuilder().location(directory).build();
    chain = SirixCompileChain.createWithNodeStore(store);
    ctx = SirixQueryContext.createWithNodeStore(store);
    reader = new XmlProjectionReader(new SirixVectorizedExecutor.ExecutionLifecycle());
    for (final Map.Entry<String, String> resource : Map.of("plain", PLAIN, "padded", PADDED, "noNumber", NO_NUMBER,
        "large", LARGE).entrySet()) {
      store.create(resource.getKey(), "r", new DocumentParser(resource.getValue()));
      new Query(chain,
          "let $doc := xn:doc('" + resource.getKey() + "','r') let $index := xn:create-projection-index($doc, '/rs/r', "
              + "('/rs/r/@id', '/rs/r/n', '/rs/r/s', '/rs/r/d', '/rs/r/b'), "
              + "('long', 'string', 'long', 'double', 'boolean')) return sdb:commit($doc)").evaluate(ctx);
    }
  }

  @AfterAll
  void close() {
    reader.close();
    ctx.close();
    chain.close();
    jsonStore.close();
    store.close();
  }

  @ParameterizedTest(name = "{0}: {1}")
  @CsvSource(delimiter = '|', value = {
      // Aggregates.
      "plain | count(R) | 0", "plain | count(R[?s > 1 and n = 'a']) | 0", "plain | count(R[?s < 3 or @id > 3]) | 0",
      "plain | count(R[?s > 100]) | 0", "plain | count(R/s) | 1", "plain | sum(R/s) | 0", "plain | avg(R/s) | 0",
      "plain | min(R/s) | 0", "plain | max(R/@id) | 0", "plain | sum(R/d) | 0", "plain | min(R/d) | 0",
      "plain | sum(for $r in R where $r/s > 100 return $r/s) | 0",
      "plain | max(for $r in R where $r/s > 100 return $r/s) | 0",
      "plain | avg(for $r in R where $r/s > 100 return $r/d) | 0",
      // Texts are no numbers: the texts of the rows are added, which gives the error of the document.
      // A number column holds no texts to compare.
      "plain | count(R[?n = 2]) | -1", "plain | count(R[?s = '2']) | -1", "plain | sum(R/n) | 1",
      "plain | count(R[?b = 'true']) | -1", "plain | count(R[?missing = 1]) | -1", "plain | count(R[?s > -5]) | 0",
      "plain | count(R[?-5.5 < d]) | 0", "plain | count(R[?s = -4e0]) | 0", "plain | count(R[?d >= +1]) | 0",
      "plain | count(R[?contains(n, 'a')]) | 0", "plain | count(R[?contains(s, '1')]) | -1",
      "plain | count(R[?s > 1 or s = '2']) | -1",
      // The kernel that counts under `or` and `not` takes whole numbers only.
      "plain | count(R[?n = 'a' or n = 'b']) | -1", "plain | count(R[?d > 1 or s > 1]) | -1",
      "plain | count(R[?not(s > 1)]) | 0", "plain | sum(for $r in R where $r/s > 1 or $r/@id > 1 return $r/s) | 0",
      // Groups.
      "plain | for $r in R let $k := $r/n group by $k return <g k='{$k}'>{count($r), sum($r/s), max($r/s)}</g> | 0",
      "plain | for $r in R let $k := $r/s group by $k return <g k='{$k}'>{count($r)}</g> | 0",
      "plain | for $r in R let $k := $r/n group by $k return <g>{avg($r/d)}</g> | 1",
      // Fields of each record, with the plain number and the boolean as texts.
      "plain | for $r in R return <x>{string($r/@id), string($r/d), string($r/b), $r/s + 1}</x> | 0",
      // Records; a record without the sort key has a place that the index does not know.
      "plain | subsequence(for $r in R where $r/@id < 4 order by xs:double($r/s) return $r, 1, 2) | 0",
      "plain | subsequence(for $r in R where $r/@id > 1 order by xs:double($r/s) return $r, 1, 2) | 1",
      "plain | subsequence(for $r in R order by xs:double($r/d) return $r, 1, 2) | 0",
      "plain | subsequence(for $r in R order by xs:double($r/d) descending return $r, 1, 2) | 0",
      "plain | R[?@id = 2] | 0", "plain | for $r in R where $r/n = 'a' return $r/d | 0",
      // The number is known, the text is not. Such a column is neither filtered nor added as a column.
      "padded | sum(R/d) | 1", "padded | count(R[?d > 1]) | -1", "padded | sum(R/@id) | 0",
      "padded | for $r in R return string($r/d) | -1", "padded | for $r in R return $r/d + 1 | 0",
      "padded | for $r in R let $k := $r/d group by $k return <g>{count($r)}</g> | -1",
      "padded | for $r in R let $k := $r/s group by $k return <g>{count($r)}</g> | -1",
      // The document raises the error, so no use of that column is answered; the others are.
      "noNumber | sum(R/s) | -1", "noNumber | count(R[?s > 1]) | -1", "noNumber | sum(R/d) | -1",
      "noNumber | count(R[?d > 1]) | -1", "noNumber | count(R[?n = 'a']) | 0", "noNumber | sum(R/@id) | 0",
      // Doubles do not hold every sum above 2^53: the rows are added as the document adds them.
      "large | sum(R/s) | 1", "large | avg(R/s) | 1", "large | max(R/s) | 0", "large | min(R/s) | 0",
      "large | sum(for $r in R where $r/@id > 1 return $r/s) | 0",
      "large | for $r in R let $k := $r/n group by $k return <g>{sum($r/s)}</g> | 1",
      "large | for $r in R let $k := $r/n group by $k return <g>{max($r/s)}</g> | 0"})
  void theFirstWayThatIsExactAnswers(final String database, final String query, final int way) {
    final XmlProjectionReader.Answer answer = reader.answer(ctx, document(database), plan(query));
    assertEquals(way, answer == null
        ? -1
        : answer.route());
  }

  @Test
  void aFaultInTheIndexLeavesTheQueryToTheNextWayOrTheDocument() {
    final XmlProjectionPlan plan = plan("count(R/s)");
    final XmlProjectionPlan.Route whole = plan.routes().get(1);
    // No plan has a route without the path of its records: to look for its index throws.
    final XmlProjectionPlan.Route faulty = new XmlProjectionPlan.Aggregate(null, whole.fields(), null, "count", "s");
    final long failed = XmlProjectionReader.failedCount();

    assertNull(reader.answer(ctx, document("plain"), new XmlProjectionPlan(plan.document(), List.of(faulty))));
    assertEquals(failed + 1, XmlProjectionReader.failedCount());

    final XmlProjectionReader.Answer answer =
        reader.answer(ctx, document("plain"), new XmlProjectionPlan(plan.document(), List.of(faulty, whole)));
    assertNotNull(answer);
    assertEquals(1, answer.route());
    assertEquals(failed + 2, XmlProjectionReader.failedCount());
  }

  @Test
  void aWriterReadsItsNodes() {
    final XmlDBNode document = (XmlDBNode) document("plain");
    try (final var trx = document.getTrx().getResourceSession().getNodeTrx().orElseThrow()) {
      trx.moveToDocumentRoot();
      assertNull(reader.answer(ctx, new XmlDBNode(trx, document.getCollection()), plan("count(R)")));
    }
  }

  @Test
  void onlyTheDocumentNodeStandsForTheResource() {
    final Sequence record = new Query(chain, "xn:doc('plain','r')/rs").execute(ctx);
    assertNull(reader.answer(ctx, (Sequence) record.iterate().next(), plan("count(R)")));
    assertNull(reader.answer(ctx, null, plan("count(R)")));
  }

  @Test
  void aRevisionBeforeTheIndexIsReadFromTheDocument() {
    final Sequence first = new Query(chain, "xn:doc('plain','r',1)").execute(ctx);
    assertNull(reader.answer(ctx, first, plan("count(R)")));
    assertNull(reader.answer(ctx, first, plan("count(R)")), "asked again");
    assertNotNull(reader.answer(ctx, document("plain"), plan("count(R)")));
  }

  @Test
  void moreRevisionsThanExecutorsAreKeptAreAllAnswered() {
    store.create("many", "r", new DocumentParser("<rs><r><s>1</s></r></rs>"));
    new Query(chain, "let $doc := xn:doc('many','r') let $index := xn:create-projection-index($doc, '/rs/r', "
        + "'/rs/r/s', 'long') return sdb:commit($doc)").evaluate(ctx);
    final int first = 2;
    final int last = 24;
    for (int revision = first + 1; revision <= last; revision++) {
      new Query(chain, "insert nodes <r><s>1</s></r> into xn:doc('many','r')/rs").evaluate(ctx);
    }
    final XmlProjectionPlan count = plan("count(R)");
    for (int pass = 0; pass < 2; pass++) {
      for (int revision = first; revision <= last; revision++) {
        final Sequence document = new Query(chain, "xn:doc('many','r'," + revision + ")").execute(ctx);
        final XmlProjectionReader.Answer answer = reader.answer(ctx, document, count);
        assertNotNull(answer, "revision " + revision);
        assertEquals(Integer.toString(revision - first + 1), answer.rows().toString(), "revision " + revision);
      }
    }
  }

  @Test
  void aRevisionIsAnsweredAgainAndAgain() {
    final XmlProjectionPlan count = plan("count(R)");
    for (int time = 0; time < 3; time++) {
      assertNotNull(reader.answer(ctx, document("plain"), count));
    }
  }

  @Test
  void aClosedReaderLeavesEveryQueryToTheDocument() {
    final XmlProjectionReader closed = new XmlProjectionReader(new SirixVectorizedExecutor.ExecutionLifecycle());
    final XmlProjectionPlan count = plan("count(R)");
    assertNotNull(closed.answer(ctx, document("plain"), count));
    closed.close();
    assertNull(closed.answer(ctx, document("plain"), count));
  }

  private Sequence document(final String database) {
    return new Query(chain, "xn:doc('" + database + "','r')").execute(ctx);
  }

  private XmlProjectionPlan plan(final String query) {
    final List<XmlProjectionPlan> plans = new ArrayList<>();
    final Optimizer optimizer = new SirixOptimizer(Map.of(), null, jsonStore) {
      @Override
      public AST optimize(final StaticContext context, final AST ast) {
        final AST optimized = super.optimize(context, ast);
        collect(optimized, plans);
        return optimized;
      }
    };
    new Query(new CompileChain() {
      @Override
      protected Optimizer getOptimizer(final Map<QNm, Str> options) {
        return optimizer;
      }
    }, query.replace('\'', '"').replace("R", "xn:doc('d','r')/rs/r"));
    assertEquals(1, plans.size(), query);
    return plans.getFirst();
  }

  private static void collect(final AST node, final List<XmlProjectionPlan> plans) {
    if (node.getProperty(XmlProjectionPlan.PROPERTY) instanceof XmlProjectionPlan plan) {
      plans.add(plan);
    }
    for (int child = 0; child < node.getChildCount(); child++) {
      collect(node.getChild(child), plans);
    }
  }
}
