package io.sirix.query.compiler.optimizer;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.compiler.optimizer.Optimizer;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.brackit.query.module.StaticContext;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Aggregate;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Field;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Groups;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Records;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Route;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Rows;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * QRY-912, item 2: which ways through an index a query is offered, the one with the least work
 * first. The answers are the matter of XmlProjectionQueryTest; an answer from a worse way is right
 * as well, so only the plan shows it.
 */
@Verifies("QRY-912")
final class XmlProjectionPlanTest {

  @TempDir
  static Path directory;

  private static BasicXmlDBStore xmlStore;
  private static BasicJsonDBStore jsonStore;

  @BeforeAll
  static void open() {
    // Registers the functions of SirixDB.
    SirixCompileChain.create().close();
    xmlStore = BasicXmlDBStore.newBuilder().location(directory).build();
    jsonStore = BasicJsonDBStore.newBuilder().location(directory).build();
  }

  @AfterAll
  static void close() {
    xmlStore.close();
    jsonStore.close();
  }

  static Stream<Arguments> plans() {
    return Stream.of(
        // The path itself may be one of records, or of a field of the records above.
        arguments("count(R)", "count /rs/r | count(r) /rs r | rows /rs r"),
        arguments("count(R/n)", "count /rs/r/n | count(n) /rs/r n | rows /rs/r n | count(r/n) /rs r/n | rows /rs r/n"),
        arguments("count(R[?s > 1 and n = \"a\"])",
            "count /rs/r s:number= n:text= if s gt 1 and n = a | rows /rs/r s:number= n:text= if s gt 1 and n = a"
                + " | records /rs/r s:number= n:text= if s gt 1 and n = a"),
        arguments("count(R[?s < 3 or @id > 11])",
            "count /rs/r s:number= @id:number= if (s lt 3 or @id gt 11)"
                + " | rows /rs/r s:number= @id:number= if (s lt 3 or @id gt 11)"
                + " | records /rs/r s:number= @id:number= if (s lt 3 or @id gt 11)"),
        arguments("count(R[?not(s = 10)])",
            "count /rs/r s:number= if not(s eq 10) | rows /rs/r s:number= if not(s eq 10)"
                + " | records /rs/r s:number= if not(s eq 10)"),
        arguments("sum(R/s)",
            "sum(s) /rs/r s:number= | rows /rs/r s:number" + " | sum(r/s) /rs r/s:number= | rows /rs r/s:number"),
        arguments("avg(for $r in R where $r/n = \"a\" return $r/d)",
            "avg(d) /rs/r n:text= d:number= if n = a | rows /rs/r n:text= d:number if n = a"
                + " | records /rs/r n:text= if n = a"),
        arguments("sum(for $r in R return $r/s * 2)", "rows /rs/r s:number"),
        // Groups.
        arguments("for $r in R let $k := $r/n group by $k return <g k=\"{$k}\">{count($r), sum($r/s)}</g>",
            "groups by n: count() sum(s) /rs/r n:text s:whole | rows /rs/r n:text s:number"),
        arguments("for $r in R let $k := $r/n group by $k order by $k return <g k=\"{$k}\">{count($r)}</g>",
            "groups by n: count() /rs/r n:text | rows /rs/r n:text"),
        arguments("for $r in R let $k := $r/n group by $k let $c := count($r) where $c > 1 order by $c descending"
            + " return <g k=\"{$k}\">{$c}</g>", "groups by n: count() /rs/r n:text | rows /rs/r n:text"),
        arguments("for $r in R let $k := $r/n let $j := $r/@k group by $k, $j return <g k=\"{$k}\">{max($r/d)}</g>",
            "groups by n @k: max(d) /rs/r n:text @k:text d:whole | rows /rs/r n:text @k:text d:number"),
        arguments("for $r in R let $k := $r/n group by $k return <g>{count($r), count($r) * 2, sum($r/s)}</g>",
            "groups by n: count() sum(s) /rs/r n:text s:whole | rows /rs/r n:text s:number"),
        // The kernels count the rows of a group, not the cells of a field.
        arguments("for $r in R where $r/s > 1 let $k := $r/n group by $k return <g>{count($r/s)}</g>",
            "rows /rs/r s:number= n:text if s gt 1"),
        // Fields of each record.
        arguments("for $r in R where $r/s > 1 return <x i=\"{$r/@id}\">{string($r/n)}</x>",
            "rows /rs/r s:number= @id:text n:text if s gt 1 | records /rs/r s:number= if s gt 1"),
        arguments("for $r in R order by $r/n return string($r/@id)", "rows /rs/r n:text @id:text"),
        // The engine compares the text, so the index only gives it.
        arguments("for $r in R where $r/@id eq 2 return string($r/n)", "rows /rs/r @id:text n:text"),
        arguments("for $r in R where $r/s > $r/d return string($r/n)", "rows /rs/r s:text d:text n:text"),
        // A limit reaches the sort.
        arguments("subsequence(for $r in R order by xs:double($r/s) descending return $r, 1, 2)",
            "records by s descending to 2 /rs/r s:number="),
        arguments("subsequence(for $r in R where $r/s > 1 order by $r/n return string($r/n), 2, 3)",
            "records by n to 4 /rs/r s:number= n:text= if s gt 1 | rows /rs/r s:number= n:text if s gt 1"
                + " | records /rs/r s:number= if s gt 1"),
        // The records themselves.
        arguments("R[?@id = 2]", "records /rs/r @id:number= if @id eq 2"),
        arguments("R[?@id = 2]/n", "records /rs/r @id:number= if @id eq 2"),
        arguments("for $r in R where $r/@id = 2 return $r", "records /rs/r @id:number= if @id eq 2"),
        // Nothing to gain: every record is needed.
        arguments("for $r in R return $r", ""), arguments("R", ""));
  }

  @ParameterizedTest
  @MethodSource("plans")
  void aQueryIsOfferedTheWaysThroughAnIndex(final String query, final String expected) {
    final List<XmlProjectionPlan> plans = new ArrayList<>();
    final Optimizer optimizer = new SirixOptimizer(Map.of(), xmlStore, jsonStore) {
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
    }, query.replace("R", "xn:doc('d','r')/rs/r"));
    final StringJoiner ways = new StringJoiner(" | ");
    for (final XmlProjectionPlan plan : plans) {
      plan.routes().forEach(route -> ways.add(describe(route)));
    }
    assertEquals(expected, ways.toString());
  }

  private static void collect(final AST node, final List<XmlProjectionPlan> plans) {
    if (node.getProperty(XmlProjectionPlan.PROPERTY) instanceof XmlProjectionPlan plan) {
      plans.add(plan);
    }
    for (int child = 0; child < node.getChildCount(); child++) {
      collect(node.getChild(child), plans);
    }
  }

  private static String describe(final Route route) {
    final StringBuilder text = new StringBuilder(switch (route) {
      case Aggregate aggregate -> aggregate.function() + (aggregate.column() == null
          ? ""
          : "(" + aggregate.column() + ")");
      case Groups groups -> groups(groups);
      case Rows rows -> "rows";
      case Records records -> records(records);
    });
    text.append(' ').append(route.records());
    for (final Field field : route.fields()) {
      text.append(' ').append(field.column()).append(use(field.use()));
    }
    if (route.predicate() != null) {
      text.append(" if ").append(predicate(route.predicate()));
    }
    return text.toString();
  }

  private static String groups(final Groups groups) {
    final StringBuilder text = new StringBuilder("groups by ").append(String.join(" ", groups.keys())).append(':');
    for (int part = 0; part < groups.functions().length; part++) {
      final String column = groups.columns()[part];
      text.append(' ')
          .append(groups.functions()[part])
          .append('(')
          .append(column == null
              ? ""
              : column)
          .append(')');
    }
    return text.toString();
  }

  private static String records(final Records records) {
    if (records.sortedBy() == null) {
      return "records";
    }
    final StringBuilder text = new StringBuilder("records by");
    for (int key = 0; key < records.sortedBy().length; key++) {
      text.append(' ')
          .append(records.sortedBy()[key])
          .append(records.descending()[key]
              ? " descending"
              : "");
    }
    return text.append(" to ").append(records.limit()).toString();
  }

  private static String use(final int use) {
    return switch (use) {
      case 0 -> "";
      case XmlProjectionPlan.NUMBER -> ":number";
      case XmlProjectionPlan.TEXT -> ":text";
      case XmlProjectionPlan.COMPARED_TEXT -> ":text=";
      case XmlProjectionPlan.WHOLE_NUMBER -> ":whole";
      case XmlProjectionPlan.COMPARED_NUMBER -> ":number=";
      default -> ":" + use;
    };
  }

  private static String predicate(final PredicateNode node) {
    return switch (node) {
      case PredicateNode.And and ->
        String.join(" and ", and.children().stream().map(XmlProjectionPlanTest::predicate).toList());
      case PredicateNode.Or or ->
        "(" + String.join(" or ", or.children().stream().map(XmlProjectionPlanTest::predicate).toList()) + ")";
      case PredicateNode.Not not -> "not(" + predicate(not.child()) + ")";
      case PredicateNode.NumCmp compare -> compare.field() + " " + compare.op() + " " + compare.value();
      case PredicateNode.StrEq equal -> equal.field() + " = " + equal.value();
      default -> node.toString();
    };
  }
}
