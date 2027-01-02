package io.sirix.query.compiler.optimizer;

import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.brackit.query.compiler.optimizer.Stage;
import io.brackit.query.compiler.optimizer.walker.topdown.VectorizedGroupByDetection;
import io.brackit.query.module.StaticContext;
import io.brackit.query.util.path.Path;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Aggregate;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Field;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Groups;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Records;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Route;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan.Rows;
import io.sirix.query.compiler.optimizer.XmlRowTranslation.Unsupported;
import io.sirix.query.function.xml.XMLFun;
import io.sirix.query.node.XmlDBStore;
import io.sirix.query.scan.XmlProjectionReader;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Finds the expressions over XML records that a projection index may answer (QRY-912).
 *
 * <p>
 * Path expressions and loops over XML are brought to the one form that JSON queries have, a loop
 * over rows whose fields are dereferenced, and the detection for JSON decides there what the
 * kernels can do. The result is an {@link XmlProjectionPlan} at the expression. The expression
 * itself stays as it is, and is evaluated wherever no index answers.
 */
public final class XmlProjectionStage implements Stage {

  /** Marks the part of an expression with a plan that gives the document. */
  public static final String DOCUMENT = "SIRIX_XML_PROJECTION_DOCUMENT";

  private static final QNm GROUP = new QNm("sirix-projection-group");
  /** The property by which the detection for JSON tells its later stages where the rows come from. */
  private static final String SOURCE_PATH = "VECTORIZED_SOURCE_PATH_PREFIX";
  private static final long LARGEST_EXACT_INTEGER = 1L << 53;
  private static final QNm DOC = new QNm(XMLFun.XML_NSURI, XMLFun.XML_PREFIX, "doc");
  private static final Set<String> AGGREGATES = Set.of("count", "sum", "avg", "min", "max");
  private static final Set<String> CONDITIONS =
      Set.of("not", "exists", "empty", "boolean", "contains", "starts-with", "ends-with", "matches");

  /**
   * The detection for JSON, made when the first query over XML needs it: each compilation has a
   * stage.
   */
  private @Nullable Detection detection;
  private final @Nullable XmlDBStore store;
  /** What the variables of {@code let} and {@code for} clauses around the current expression read. */
  private @Nullable Map<Object, AST> bindings;
  private @Nullable AST asked;
  private boolean askedAnswer;

  /**
   * @param store where the documents of queries are, or {@code null} to plan for every document
   */
  public XmlProjectionStage(final @Nullable XmlDBStore store) {
    this.store = store;
  }

  @Override
  public AST rewrite(final StaticContext context, final AST ast) {
    walk(ast);
    return ast;
  }

  private void walk(final AST node) {
    final XmlProjectionPlan plan = switch (node.getType()) {
      case XQ.FunctionCall -> call(node);
      case XQ.PipeExpr -> pipe(node);
      case XQ.PathExpr -> path(node);
      default -> null;
    };
    if (plan != null) {
      plan.document().setProperty(DOCUMENT, Boolean.TRUE);
      node.setProperty(XmlProjectionPlan.PROPERTY, plan);
      return;
    }
    if ((node.getType() == XQ.LetBind || node.getType() == XQ.ForBind) && node.getChildCount() == 3) {
      final AST bound = node.getChild(1);
      walk(bound);
      if (bindings == null) {
        if (bound.getType() != XQ.PathExpr && bound.getType() != XQ.FunctionCall) {
          walk(node.getChild(2)); // tells nothing about a document, as in a query over JSON
          return;
        }
        bindings = new HashMap<>();
      }
      final QNm variable = variableOf(node);
      final AST before = bindings.put(variable, bound);
      walk(node.getChild(2));
      if (before == null) {
        bindings.remove(variable);
      } else {
        bindings.put(variable, before);
      }
      return;
    }
    for (int child = 0; child < node.getChildCount(); child++) {
      walk(node.getChild(child));
    }
  }

  /**
   * Whether a document can have a projection index. Without one a query pays for no plan (QRY-912,
   * item 7). Where the query does not name the resource by literals, only its evaluation can tell.
   */
  private boolean mayHaveProjections(final AST document) {
    if (store == null) {
      return true;
    }
    if (document != asked) {
      askedAnswer = lookUpProjections(store, document);
      asked = document;
    }
    return askedAnswer;
  }

  /** Whether an expression is a path down to elements or attributes, as the source of a loop is. */
  private static boolean givesNoDocument(final AST expression) {
    if (expression.getType() != XQ.PathExpr || expression.getLastChild().getType() != XQ.StepExpr) {
      return false;
    }
    final int axis = expression.getLastChild().getChild(0).getChild(0).getType();
    return axis == XQ.CHILD || axis == XQ.DESCENDANT || axis == XQ.ATTRIBUTE;
  }

  private boolean lookUpProjections(final XmlDBStore documents, final AST document) {
    AST call = document;
    for (int hops = bindings == null
        ? 0
        : bindings.size(); call != null && call.getType() == XQ.VariableRef && hops > 0; hops--) {
      call = bindings.get(call.getValue());
    }
    if (call != null && givesNoDocument(call)) {
      return false;
    }
    if (call == null || call.getType() != XQ.FunctionCall || !DOC.equals(call.getValue()) || call.getChildCount() < 2
        || call.getChildCount() > 3 || !(call.getChild(0).getValue() instanceof Str database)
        || !(call.getChild(1).getValue() instanceof Str resource)) {
      return true;
    }
    int revision = -1;
    if (call.getChildCount() == 3) {
      if (!(call.getChild(2).getValue() instanceof Int32 number) || number.intValue() < 1) {
        return true;
      }
      revision = number.intValue();
    }
    return XmlProjectionReader.mayHaveProjections(documents, database.stringValue(), resource.stringValue(), revision);
  }

  // ---------------- the forms of a query ----------------

  /**
   * A loop over records.
   *
   * @param document the expression that gives the document
   * @param records the path of the records
   * @param filters the predicates of the record's step
   * @param clauses the clauses after the {@code for}, without what follows each
   * @param result the {@code return}
   * @param resultInFilterScope whether the result is a path that begins at the record
   */
  private record Loop(AST document, Path<QNm> records, QNm record, List<AST> filters, List<AST> clauses, AST result,
      boolean resultInFilterScope) {
  }

  /** The path to the records at the start of a path expression. */
  private record Source(AST document, Path<QNm> records, List<AST> filters, int steps) {
  }

  private record Detection(VectorizedGroupByDetection scans, SortedScanDetectionStage sorts,
      GroupAggregateDetectionStage groups) {
  }

  private Detection detection() {
    if (detection == null) {
      detection = new Detection(new VectorizedGroupByDetection(true), new SortedScanDetectionStage(),
          new GroupAggregateDetectionStage());
    }
    return detection;
  }

  /**
   * {@code sum(...)} and other functions over a loop or a path;
   * {@code subsequence(loop, start, length)}.
   */
  private @Nullable XmlProjectionPlan call(final AST call) {
    if (!(call.getValue() instanceof QNm name) || call.getChildCount() == 0) {
      return null;
    }
    final AST argument = call.getChild(0);
    if (argument.getType() == XQ.PipeExpr) {
      final Loop loop = loop(argument);
      if (loop == null) {
        return null;
      }
      final long limit = limit(call, name);
      if (limit < 0 && XmlRowTranslation.placeOf(name, call.getChildCount()) == XmlRowTranslation.NODE) {
        return null;
      }
      return planOrNull(loop.document, routes(loop, call, name, limit));
    }
    if (argument.getType() != XQ.PathExpr
        || XmlRowTranslation.placeOf(name, call.getChildCount()) == XmlRowTranslation.NODE
        || !mayHaveProjections(argument.getChild(0))) {
      return null;
    }
    final List<Route> routes = new ArrayList<>();
    AST document = null;
    for (final Loop loop : loops(argument, countsOnly(name))) {
      document = loop.document;
      routes.addAll(routes(loop, call, name, -1L));
    }
    return document == null
        ? null
        : planOrNull(document, routes);
  }

  private static boolean countsOnly(final QNm name) {
    return Set.of("count", "min", "max").contains(name.getLocalName());
  }

  private @Nullable XmlProjectionPlan pipe(final AST pipe) {
    final Loop loop = loop(pipe);
    return loop == null
        ? null
        : planOrNull(loop.document, routes(loop, null, null, -1L));
  }

  private static @Nullable XmlProjectionPlan planOrNull(final AST document, final List<Route> routes) {
    return routes.isEmpty()
        ? null
        : new XmlProjectionPlan(document, List.copyOf(routes));
  }

  /**
   * {@code doc/rs/r[filter]/rest}: the filtered records, then the rest of the path from their nodes.
   */
  private @Nullable XmlProjectionPlan path(final AST path) {
    final Source source = source(path);
    if (source == null || source.filters.isEmpty() || !mayHaveProjections(source.document)) {
      return null;
    }
    final XmlRowTranslation rows = new XmlRowTranslation(GROUP);
    final Served served = new Served(rows);
    final List<AST> open = served.filters(source.filters);
    final PredicateNode predicate = served.predicate();
    if (predicate == null) {
      return null;
    }
    final AST rest = nodesAfter(path, source.steps, open);
    return new XmlProjectionPlan(source.document,
        List.of(new Records(source.records, fields(rows), predicate, null, null, -1L, rest)));
  }

  /**
   * The records bound to {@link XmlProjectionPlan#ROWS}, the open filters, and the rest of their
   * path.
   */
  private static AST nodesAfter(final AST path, final int steps, final List<AST> open) {
    final AST rows = new AST(XQ.VariableRef, XmlProjectionPlan.ROWS);
    if (open.isEmpty() && steps + 1 == path.getChildCount()) {
      return rows;
    }
    final AST rest = new AST(XQ.PathExpr);
    rest.setStaticContext(path.getStaticContext());
    rest.addChild(rows);
    if (!open.isEmpty()) {
      final AST self = new AST(XQ.StepExpr);
      final AST axis = new AST(XQ.AxisSpec);
      axis.addChild(new AST(XQ.SELF));
      self.addChild(axis);
      self.addChild(new AST(XQ.KindTestAnyKind));
      for (final AST filter : open) {
        final AST predicate = new AST(XQ.Predicate);
        predicate.addChild(filter.copyTree());
        self.addChild(predicate);
      }
      rest.addChild(self);
    }
    for (int step = steps + 1; step < path.getChildCount(); step++) {
      final AST copy = path.getChild(step).copyTree();
      // What was known about the order of nodes held for a path that began at the document.
      copy.delProperty("skipDDO");
      copy.delProperty("checkInput");
      rest.addChild(copy);
    }
    return rest;
  }

  /**
   * The record path at the start of a path: up to the first step with predicates, or the whole of it.
   */
  private static @Nullable Source source(final AST path) {
    if (path.getChildCount() < 2 || path.getChild(0).getType() == XQ.StepExpr) {
      return null;
    }
    final Path<QNm> records = new Path<>();
    boolean below = false;
    for (int index = 1; index < path.getChildCount(); index++) {
      final AST step = path.getChild(index);
      if (isDescendantOrSelf(step)) {
        below = true;
        continue;
      }
      if (step.getType() != XQ.StepExpr || !XmlRowTranslation.nameStep(records, step, below)) {
        return null;
      }
      below = false;
      if (step.getChildCount() > 2) {
        final List<AST> filters = new ArrayList<>();
        for (int child = 2; child < step.getChildCount(); child++) {
          final AST filter = step.getChild(child).getChild(0);
          if (!isCondition(filter) || readsPosition(filter)) {
            return null;
          }
          filters.add(filter);
        }
        return records.isAttribute()
            ? null
            : new Source(path.getChild(0), records, filters, index);
      }
    }
    return below || records.isAttribute()
        ? null
        : new Source(path.getChild(0), records, List.of(), path.getChildCount() - 1);
  }

  /** The step {@code descendant-or-self::node()} that {@code //} stands for. */
  private static boolean isDescendantOrSelf(final AST step) {
    return step.getType() == XQ.StepExpr && step.getChildCount() == 2
        && step.getChild(0).getChild(0).getType() == XQ.DESCENDANT_OR_SELF
        && step.getChild(1).getType() == XQ.KindTestAnyKind;
  }

  /**
   * Whether an expression is a truth value or nodes, and no number that would count as a position.
   */
  private static boolean isCondition(final AST expression) {
    return switch (expression.getType()) {
      case XQ.ComparisonExpr, XQ.AndExpr, XQ.OrExpr, XQ.StepExpr -> true;
      case XQ.PathExpr -> expression.getLastChild().getType() == XQ.StepExpr;
      case XQ.ParenthesizedExpr -> expression.getChildCount() == 1 && isCondition(expression.getChild(0));
      case XQ.FunctionCall -> expression.getValue() instanceof QNm name && XmlRowTranslation.isBuiltIn(name)
          && CONDITIONS.contains(name.getLocalName());
      default -> false;
    };
  }

  private static boolean readsPosition(final AST expression) {
    if (expression.getValue() instanceof QNm name && Set.of("position", "last").contains(name.getLocalName())
        && (expression.getType() == XQ.FunctionCall || expression.getType() == XQ.VariableRef)) {
      return true;
    }
    for (int child = 0; child < expression.getChildCount(); child++) {
      if (readsPosition(expression.getChild(child))) {
        return true;
      }
    }
    return false;
  }

  /** A {@code for} over records with the clauses after it. */
  private @Nullable Loop loop(final AST pipe) {
    if (pipe.getChildCount() != 1 || pipe.getChild(0).getType() != XQ.Start || pipe.getChild(0).getChildCount() != 1) {
      return null;
    }
    AST clause = pipe.getChild(0).getChild(0);
    final Map<Object, AST> outer = clause.getType() == XQ.LetBind
        ? new LinkedHashMap<>()
        : Map.of();
    while (clause.getType() == XQ.LetBind) {
      outer.put(variableOf(clause), clause.getChild(1));
      clause = clause.getLastChild();
    }
    if (clause.getType() != XQ.ForBind || clause.getChildCount() != 3 || clause.getChild(1).getType() != XQ.PathExpr) {
      return null;
    }
    final Source source = source(clause.getChild(1));
    if (source == null || source.steps + 1 != clause.getChild(1).getChildCount()) {
      return null;
    }
    AST document = source.document;
    if (document.getType() == XQ.VariableRef && outer.containsKey(document.getValue())) {
      document = outer.get(document.getValue());
    }
    if (!outer.isEmpty() && (references(document, outer.keySet()) || outer.size() > 1)) {
      return null;
    }
    if (!mayHaveProjections(document)) {
      return null;
    }
    final QNm record = variableOf(clause);
    final List<AST> clauses = new ArrayList<>();
    AST next = clause.getLastChild();
    for (; next.getType() != XQ.End; next = next.getLastChild()) {
      if (next.getType() != XQ.LetBind && next.getType() != XQ.Selection && next.getType() != XQ.OrderBy
          && next.getType() != XQ.GroupBy) {
        return null;
      }
      if (next.getType() == XQ.LetBind && record.equals(variableOf(next))) {
        return null;
      }
      clauses.add(next);
      if (references(next, outer.keySet())) {
        return null;
      }
    }
    final AST result = next.getChild(0);
    return references(result, outer.keySet())
        ? null
        : new Loop(document, source.records, record, source.filters, clauses, result, false);
  }

  private static boolean references(final AST node, final Set<Object> variables) {
    if (variables.isEmpty()) {
      return false;
    }
    if (node.getType() == XQ.VariableRef && variables.contains(node.getValue())) {
      return true;
    }
    // What follows a clause is its last child and looked at on its own.
    final int children = switch (node.getType()) {
      case XQ.LetBind, XQ.Selection, XQ.OrderBy, XQ.GroupBy -> node.getChildCount() - 1;
      default -> node.getChildCount();
    };
    for (int child = 0; child < children; child++) {
      if (references(node.getChild(child), variables)) {
        return true;
      }
    }
    return false;
  }

  private static QNm variableOf(final AST binding) {
    return (QNm) binding.getChild(0).getChild(0).getValue();
  }

  /**
   * The loops that a path to a field stands for. Where the path says by a predicate which step is the
   * record there is one; otherwise an index may have its records at any step.
   */
  private static List<Loop> loops(final AST path, final boolean anyOrder) {
    final List<Loop> loops = new ArrayList<>();
    final Source whole = source(path);
    if (whole == null && path.getLastChild().getType() != XQ.StepExpr) {
      return loops;
    }
    if (whole != null && whole.steps + 1 == path.getChildCount()) {
      loops.add(new Loop(whole.document, whole.records, GROUP, whole.filters, List.of(), new AST(XQ.VariableRef, GROUP),
          false));
    }
    for (int steps = path.getChildCount() - 2; steps >= 1; steps--) {
      final AST prefix = prefix(path, steps);
      final Source source = source(prefix);
      if (source == null || source.steps != steps) {
        continue;
      }
      final AST field = new AST(XQ.PathExpr);
      field.setStaticContext(path.getStaticContext());
      field.addChild(new AST(XQ.VariableRef, GROUP));
      for (int step = steps + 1; step < path.getChildCount(); step++) {
        field.addChild(path.getChild(step).copyTree());
      }
      // A node is in the result of a path once and in document order, but it is a field of each record
      // around it. Without records inside records, both are the same.
      if (childStepsOnly(source.records) || anyOrder && childSteps(field)) {
        loops.add(new Loop(path.getChild(0), source.records, GROUP, source.filters, List.of(), field, false));
      }
    }
    return loops;
  }

  private static AST prefix(final AST path, final int steps) {
    final AST prefix = new AST(XQ.PathExpr);
    for (int child = 0; child <= steps; child++) {
      prefix.addChild(path.getChild(child).copyTree());
    }
    return prefix;
  }

  private static boolean childSteps(final AST path) {
    for (int step = 1; step < path.getChildCount(); step++) {
      final AST each = path.getChild(step);
      if (each.getType() != XQ.StepExpr || each.getChild(0).getChild(0).getType() != XQ.CHILD
          && each.getChild(0).getChild(0).getType() != XQ.ATTRIBUTE) {
        return false;
      }
    }
    return true;
  }

  private static boolean childStepsOnly(final Path<QNm> path) {
    return path.steps().stream().allMatch(step -> step.getAxis() == Path.Axis.CHILD);
  }

  /** How many items {@code subsequence} takes at most, or -1 for any other function. */
  private static long limit(final AST call, final QNm name) {
    if (call.getChildCount() != 3 || !"subsequence".equals(name.getLocalName()) || !XmlRowTranslation.isBuiltIn(name)) {
      return -1L;
    }
    final AST probe = call.copyTree();
    final AST pipe = new AST(XQ.PipeExpr);
    probe.replaceChild(0, pipe);
    new SortedScanDetectionStage().rewrite(null, probe);
    return pipe.getProperty(SortedScanDetectionStage.SORTED_LIMIT) instanceof Long limit
        ? limit
        : -1L;
  }

  // ---------------- what the kernels can do ----------------

  /** Takes the conditions of a query, from the first on, as long as a kernel can decide them. */
  private final class Served {
    private final XmlRowTranslation rows;
    private final List<PredicateNode> parts = new ArrayList<>();
    private boolean closed;

    private Served(final XmlRowTranslation rows) {
      this.rows = rows;
    }

    /** Take the predicates of the record's step, and give back those that stay open. */
    private List<AST> filters(final List<AST> filters) {
      return rows.atRecord(() -> open(filters));
    }

    private List<AST> open(final List<AST> conditions) {
      final List<AST> open = new ArrayList<>();
      for (final AST condition : conditions) {
        for (final AST part : conjuncts(condition)) {
          final PredicateNode predicate = closed
              ? null
              : kernelPredicate(part, rows);
          if (predicate == null) {
            // An error in a later condition shows only where the earlier ones hold.
            closed = true;
            open.add(part);
          } else {
            parts.add(predicate);
          }
        }
      }
      return open;
    }

    private void close() {
      closed = true;
    }

    private @Nullable PredicateNode predicate() {
      return parts.isEmpty()
          ? null
          : PredicateNode.and(parts);
    }
  }

  private static List<AST> conjuncts(final AST condition) {
    if (condition.getType() == XQ.ParenthesizedExpr && condition.getChildCount() == 1) {
      return conjuncts(condition.getChild(0));
    }
    if (condition.getType() != XQ.AndExpr) {
      return List.of(condition);
    }
    final List<AST> parts = new ArrayList<>();
    for (int child = 0; child < condition.getChildCount(); child++) {
      parts.addAll(conjuncts(condition.getChild(child)));
    }
    return parts;
  }

  /**
   * The condition as a predicate of the kernels, or {@code null}. Nothing is noted for one that is
   * not served.
   */
  private @Nullable PredicateNode kernelPredicate(final AST condition, final XmlRowTranslation rows) {
    final Map<String, Integer> uses = new LinkedHashMap<>();
    final PredicateNode predicate = kernelPredicate(condition, rows, uses);
    if (predicate != null) {
      uses.forEach(rows::use);
    }
    return predicate;
  }

  /**
   * The conditions are put together here and not by the detection for JSON: that one asks for a field
   * that every match must have, because it may scan the document, while a projection has every row.
   */
  private @Nullable PredicateNode kernelPredicate(final AST node, final XmlRowTranslation rows,
      final Map<String, Integer> uses) {
    switch (node.getType()) {
      case XQ.ParenthesizedExpr -> {
        return node.getChildCount() == 1
            ? kernelPredicate(node.getChild(0), rows, uses)
            : null;
      }
      case XQ.AndExpr, XQ.OrExpr -> {
        final List<PredicateNode> parts = new ArrayList<>(node.getChildCount());
        for (int child = 0; child < node.getChildCount(); child++) {
          final PredicateNode part = kernelPredicate(node.getChild(child), rows, uses);
          if (part == null) {
            return null;
          }
          parts.add(part);
        }
        return node.getType() == XQ.AndExpr
            ? PredicateNode.and(parts)
            : PredicateNode.or(parts);
      }
      case XQ.FunctionCall -> {
        if (isCall(node, "not", false)) {
          final PredicateNode negated = kernelPredicate(node.getChild(0), rows, uses);
          return negated == null
              ? null
              : new PredicateNode.Not(negated);
        }
        return leaf(rowContains(node, rows, uses), rows);
      }
      case XQ.ComparisonExpr -> {
        return leaf(rowComparison(node, rows, uses), rows);
      }
      default -> {
        return null;
      }
    }
  }

  /** One comparison as the detection for JSON reads it, or {@code null}. */
  private @Nullable PredicateNode leaf(final @Nullable AST comparison, final XmlRowTranslation rows) {
    if (comparison == null) {
      return null;
    }
    final AST selection = new AST(XQ.Selection);
    selection.addChild(comparison);
    final AST pipe = rowPipe(rows.record(), List.of(selection), new AST(XQ.VariableRef, rows.record()));
    detection().scans.rewrite(null, pipe);
    return pipe.getProperty("VECTORIZED_PREDICATE_TREE") instanceof PredicateNode predicate
        ? untyped(predicate)
        : null;
  }

  private static @Nullable AST rowContains(final AST node, final XmlRowTranslation rows,
      final Map<String, Integer> uses) {
    if (!(node.getValue() instanceof QNm name) || !XmlRowTranslation.isBuiltIn(name)
        || !"contains".equals(name.getLocalName()) || node.getChildCount() != 2
        || node.getChild(1).getType() != XQ.Str) {
      return null;
    }
    final String column = rows.fieldOf(node.getChild(0));
    if (column == null) {
      return null;
    }
    uses.merge(column, XmlProjectionPlan.COMPARED_TEXT, (known, more) -> known | more);
    final AST copy = node.copy();
    copy.addChild(rows.deref(column));
    copy.addChild(node.getChild(1).copyTree());
    return copy;
  }

  /** A field against a literal. A cast of the field to a number is what the column holds already. */
  private static @Nullable AST rowComparison(final AST node, final XmlRowTranslation rows,
      final Map<String, Integer> uses) {
    final int operator = node.getChild(0).getType();
    final boolean general = operator >= XQ.GeneralCompEQ && operator <= XQ.GeneralCompGE;
    final boolean value = operator >= XQ.ValueCompEQ && operator <= XQ.ValueCompGE;
    if (!general && !value) {
      return null;
    }
    final AST copy = node.copy();
    copy.addChild(node.getChild(0).copyTree());
    boolean field = false;
    for (int side = 1; side <= 2; side++) {
      final AST operand = node.getChild(side);
      final AST other = node.getChild(3 - side);
      if (XmlRowTranslation.isNumber(operand) || operand.getType() == XQ.Str) {
        copy.addChild(operand.copyTree());
        continue;
      }
      final boolean cast = isCall(operand, "double", true);
      final String column = rows.fieldOf(cast || isCall(operand, "data", false)
          ? operand.getChild(0)
          : operand);
      if (column == null || XmlRowTranslation.isNumber(other)
          ? column == null || value && !cast
          : cast || other.getType() != XQ.Str) {
        return null;
      }
      uses.merge(column, XmlRowTranslation.isNumber(other)
          ? XmlProjectionPlan.COMPARED_NUMBER
          : XmlProjectionPlan.COMPARED_TEXT, (known, more) -> known | more);
      copy.addChild(rows.deref(column));
      field = true;
    }
    return field
        ? copy
        : null;
  }

  /** Whether a node is {@code xs:double(x)}, or a built-in function with one argument. */
  private static boolean isCall(final AST node, final String function, final boolean constructor) {
    return node.getType() == XQ.FunctionCall && node.getChildCount() == 1 && node.getValue() instanceof QNm name
        && function.equals(name.getLocalName()) && (constructor
            ? XmlRowTranslation.isConstructor(name)
            : XmlRowTranslation.isBuiltIn(name));
  }

  /** Untyped text is compared with every number as a double, so the literal is one too. */
  private static PredicateNode untyped(final PredicateNode predicate) {
    return switch (predicate) {
      case PredicateNode.DecCmp decimal ->
        new PredicateNode.FpCmp(decimal.field(), decimal.op(), decimal.value().doubleValue());
      case PredicateNode.NumCmp number when number.value() > LARGEST_EXACT_INTEGER
          || number.value() < -LARGEST_EXACT_INTEGER ->
        new PredicateNode.FpCmp(number.field(), number.op(), number.value());
      case PredicateNode.And all ->
        PredicateNode.and(all.children().stream().map(XmlProjectionStage::untyped).toList());
      case PredicateNode.Or any -> PredicateNode.or(any.children().stream().map(XmlProjectionStage::untyped).toList());
      case PredicateNode.Not not -> new PredicateNode.Not(untyped(not.child()));
      default -> predicate;
    };
  }

  // ---------------- the routes ----------------

  private List<Route> routes(final Loop loop, final @Nullable AST call, final @Nullable QNm function,
      final long limit) {
    final List<Route> routes = new ArrayList<>(3);
    final boolean grouped = loop.clauses.stream().anyMatch(clause -> clause.getType() == XQ.GroupBy);
    final boolean sorted = loop.clauses.stream().anyMatch(clause -> clause.getType() == XQ.OrderBy);
    if (call != null && limit < 0 && !grouped && !sorted) {
      add(routes, aggregate(loop, function.getLocalName()));
    }
    if (grouped) {
      add(routes, attempt(() -> groups(loop, call)));
    }
    // A few sorted records are cheaper to read than a cell of every row. Without a limit, or with no
    // nodes in the result, the rows are.
    final Route records = grouped
        ? null
        : records(loop, call, limit, true);
    final Route unsorted = grouped || !sorted
        ? null
        : records(loop, call, limit, false);
    final Route rows = attempt(() -> rows(loop, call, function));
    if (limit >= 0) {
      add(routes, records);
      add(routes, rows);
    } else {
      add(routes, rows);
      add(routes, records);
    }
    add(routes, unsorted);
    return routes;
  }

  private static void add(final List<Route> routes, final @Nullable Route route) {
    if (route != null) {
      routes.add(route);
    }
  }

  private interface Attempt {
    @Nullable
    Route get();
  }

  private static @Nullable Route attempt(final Attempt attempt) {
    try {
      return attempt.get();
    } catch (final Unsupported nodesNeeded) {
      return null;
    }
  }

  private static List<Field> fields(final XmlRowTranslation rows) {
    return rows.uses().entrySet().stream().map(use -> new Field(use.getKey(), use.getValue())).toList();
  }

  /**
   * {@code count}, {@code sum}, {@code avg}, {@code min} or {@code max} of one field, or the count of
   * rows.
   */
  private @Nullable Route aggregate(final Loop loop, final String function) {
    if (!AGGREGATES.contains(function)) {
      return null;
    }
    final XmlRowTranslation rows = new XmlRowTranslation(loop.record);
    final Served served = new Served(rows);
    if (!served.filters(loop.filters).isEmpty() || !serveClauses(loop.clauses, served).isEmpty()) {
      return null;
    }
    if (rows.isRecord(loop.result)) {
      return "count".equals(function)
          ? new Aggregate(loop.records, fields(rows), served.predicate(), function, null)
          : null;
    }
    // The sum of doubles depends on the order of the additions, and those of numbers and of untyped
    // texts are added in another order. So only the untyped form is taken.
    final String column = rows.fieldOf(isCall(loop.result, "data", false)
        ? loop.result.getChild(0)
        : loop.result);
    if (column == null) {
      return null;
    }
    rows.use(column, "count".equals(function)
        ? 0
        : XmlProjectionPlan.COMPARED_NUMBER);
    return new Aggregate(loop.records, fields(rows), served.predicate(), function, column);
  }

  /**
   * Take the conditions of the clauses before any other work of the loop.
   *
   * @return the clauses that are left, with a condition that is served in part cut to the rest of it
   */
  private static List<AST> serveClauses(final List<AST> clauses, final Served served) {
    final List<AST> left = new ArrayList<>();
    for (final AST clause : clauses) {
      if (clause.getType() == XQ.Selection) {
        final List<AST> open = served.open(List.of(clause.getChild(0)));
        for (final AST condition : open) {
          final AST selection = clause.copy();
          selection.addChild(condition.copyTree());
          left.add(selection);
        }
        continue;
      }
      if (clause.getType() == XQ.LetBind && served.rows.column(clause.getChild(1)) != null) {
        // To read a field raises no error, so the order of it and a condition does not show.
        served.rows.bound(variableOf(clause), clause.getChild(1));
        continue;
      }
      served.close();
      left.add(clause);
    }
    return left;
  }

  /**
   * The records as nodes: those that the conditions select, or the first ones of an order.
   *
   * @param sortedByIndex whether the index gives the order; else it is made from the nodes
   */
  private @Nullable Route records(final Loop loop, final @Nullable AST call, final long limit,
      final boolean sortedByIndex) {
    final XmlRowTranslation rows = new XmlRowTranslation(loop.record);
    final Served served = new Served(rows);
    final List<AST> open = served.filters(loop.filters);
    final List<AST> left = serveClauses(loop.clauses, served);
    String[] sortedBy = null;
    boolean[] descending = null;
    long atMost = -1L;
    if (sortedByIndex && !left.isEmpty() && left.getFirst().getType() == XQ.OrderBy && open.isEmpty()) {
      final AST sort = rowOrder(left.getFirst(), rows);
      if (sort != null) {
        final AST pipe = rowPipe(loop.record, List.of(sort), new AST(XQ.VariableRef, loop.record));
        detection().scans.rewrite(null, pipe);
        detection().sorts.rewrite(null, pipe);
        if (pipe.checkProperty(SortedScanDetectionStage.SORTED_SCAN)) {
          sortedBy = (String[]) pipe.getProperty(SortedScanDetectionStage.SORTED_FIELDS);
          descending = (boolean[]) pipe.getProperty(SortedScanDetectionStage.SORTED_DESC);
          left.removeFirst();
          if (left.isEmpty() && givesOneItem(loop.result, loop.record)) {
            atMost = limit;
          }
        }
      }
    }
    final PredicateNode predicate = served.predicate();
    // Every record in an order, or a selection: otherwise the document is read as a whole anyway.
    if (predicate == null && atMost < 0) {
      return null;
    }
    final List<AST> clauses = new ArrayList<>();
    for (final AST clause : loop.clauses) {
      // The variables of fields that the conditions have used are still bound for the rest.
      if (clause.getType() == XQ.LetBind && !left.contains(clause)) {
        clauses.add(clause);
      }
    }
    clauses.addAll(left);
    final AST source = open.isEmpty()
        ? new AST(XQ.VariableRef, XmlProjectionPlan.ROWS)
        : nodesAfter(emptyPath(), 0, open);
    final AST rest = wrap(call, pipeOver(source, loop.record, copies(clauses), loop.result.copyTree(), loop));
    return new Records(loop.records, fields(rows), predicate, sortedBy, descending, atMost, rest);
  }

  private static AST emptyPath() {
    final AST path = new AST(XQ.PathExpr);
    path.addChild(new AST(XQ.EmptySequenceType));
    return path;
  }

  /**
   * The keys of an {@code order by} as fields of the row; a cast to a number asks for a numeric
   * column.
   */
  private static @Nullable AST rowOrder(final AST orderBy, final XmlRowTranslation rows) {
    final AST copy = orderBy.copy();
    for (int child = 0; child < orderBy.getChildCount() - 1; child++) {
      final AST spec = orderBy.getChild(child);
      if (spec.getType() != XQ.OrderBySpec) {
        return null;
      }
      final AST key = spec.getChild(0);
      final boolean number = isCall(key, "double", true);
      final String column = rows.fieldOf(number || isCall(key, "data", false)
          ? key.getChild(0)
          : key);
      if (column == null) {
        return null;
      }
      rows.use(column, number
          ? XmlProjectionPlan.COMPARED_NUMBER
          : XmlProjectionPlan.COMPARED_TEXT);
      final AST row = spec.copy();
      row.addChild(rows.deref(column));
      for (int modifier = 1; modifier < spec.getChildCount(); modifier++) {
        row.addChild(spec.getChild(modifier).copyTree());
      }
      copy.addChild(row);
    }
    return copy;
  }

  /** Whether a result is one item for each record, so that as many records as items are needed. */
  private static boolean givesOneItem(final AST result, final QNm record) {
    return switch (result.getType()) {
      case XQ.VariableRef -> record.equals(result.getValue());
      case XQ.DirElementConstructor, XQ.ObjectConstructor, XQ.StringConcatExpr -> true;
      default -> isCall(result, "string", false);
    };
  }

  /** The cells of every matching row, and the rest of the query over them. */
  private Route rows(final Loop loop, final @Nullable AST call, final @Nullable QNm function) {
    final XmlRowTranslation rows = new XmlRowTranslation(loop.record);
    final Served served = new Served(rows);
    final List<AST> clauses = new ArrayList<>();
    for (final AST open : served.filters(loop.filters)) {
      final AST selection = new AST(XQ.Selection);
      selection.addChild(rows.predicate(open));
      clauses.add(selection);
    }
    boolean grouped = false;
    boolean sorted = false;
    for (final AST clause : loop.clauses) {
      switch (clause.getType()) {
        case XQ.Selection -> {
          for (final AST open : served.open(List.of(clause.getChild(0)))) {
            final AST selection = clause.copy();
            selection.addChild(rows.condition(open));
            clauses.add(selection);
          }
        }
        case XQ.LetBind -> {
          if (rows.column(clause.getChild(1)) == null) {
            served.close();
          }
          final AST let = clause.copy();
          let.addChild(clause.getChild(0).copyTree());
          let.addChild(rows.bound(variableOf(clause), clause.getChild(1)));
          clauses.add(let);
        }
        case XQ.OrderBy -> {
          served.close();
          sorted = true;
          clauses.add(rows.orderBy(clause));
        }
        default -> {
          served.close();
          if (grouped || sorted || !childStepsOnly(loop.records)) {
            throw Unsupported.INSTANCE;
          }
          grouped = true;
          clauses.add(groupBy(clause, rows));
        }
      }
    }
    final int place = function == null
        ? XmlRowTranslation.NODE
        : XmlRowTranslation.placeOf(function, call.getChildCount());
    final AST result = place == 0 && rows.isRecord(loop.result)
        ? loop.result.copyTree()
        : rows.result(loop.result, place);
    final AST rest =
        wrap(call, pipeOver(new AST(XQ.VariableRef, XmlProjectionPlan.ROWS), loop.record, clauses, result, loop));
    if (rows.uses().isEmpty()) {
      throw Unsupported.INSTANCE; // no field is read, so there is nothing to choose an index by
    }
    return new Rows(loop.records, fields(rows), served.predicate(), rest);
  }

  private static AST groupBy(final AST clause, final XmlRowTranslation rows) {
    for (int child = 0; child < clause.getChildCount() - 1; child++) {
      if (clause.getChild(child).getType() == XQ.GroupBySpec) {
        rows.groupedBy(clause.getChild(child).getChild(0).getValue());
      }
    }
    return withoutNext(clause);
  }

  /** One row for each group, made by the kernels, and the rest of the query over the groups. */
  private @Nullable Route groups(final Loop loop, final @Nullable AST call) {
    if (!childStepsOnly(loop.records)) {
      return null;
    }
    final XmlRowTranslation rows = new XmlRowTranslation(loop.record);
    final Served served = new Served(rows);
    if (!served.filters(loop.filters).isEmpty()) {
      return null;
    }
    int at = 0;
    final List<AST> lets = new ArrayList<>();
    while (loop.clauses.get(at).getType() != XQ.GroupBy) {
      final AST clause = loop.clauses.get(at++);
      if (clause.getType() == XQ.LetBind) {
        if (rows.column(clause.getChild(1)) == null) {
          return null;
        }
        final AST let = clause.copy();
        let.addChild(clause.getChild(0).copyTree());
        let.addChild(rows.bound(variableOf(clause), clause.getChild(1)));
        lets.add(let);
      } else if (clause.getType() != XQ.Selection || !served.open(List.of(clause.getChild(0))).isEmpty()) {
        return null;
      }
    }
    final AST groupBy = loop.clauses.get(at);
    final XmlGroupRows groupRows = new XmlGroupRows(rows, GROUP);
    for (int child = 0; child < groupBy.getChildCount() - 1; child++) {
      if (groupBy.getChild(child).getType() == XQ.GroupBySpec) {
        groupRows.key(groupBy.getChild(child).getChild(0));
      }
    }
    final List<AST> clauses = new ArrayList<>();
    for (final AST clause : loop.clauses.subList(at + 1, loop.clauses.size())) {
      if (clause.getType() == XQ.GroupBy) {
        return null;
      }
      clauses.add(groupRows.clause(clause));
    }
    final AST result = groupRows.translate(loop.result, call == null
        ? XmlRowTranslation.NODE
        : XmlRowTranslation.placeOf((QNm) call.getValue(), call.getChildCount()));
    // The form that the detection for JSON takes: the keys, then the aggregates.
    final List<AST> chain = new ArrayList<>(lets);
    chain.add(withoutNext(groupBy));
    final AST pipe = rowPipe(loop.record, chain, groupRows.canonicalResult());
    detection().scans.rewrite(null, pipe);
    detection().groups.rewrite(null, pipe);
    if (!pipe.checkProperty(GroupAggregateDetectionStage.GROUP_AGG)) {
      return null;
    }
    final AST rest =
        wrap(call, pipeOver(new AST(XQ.VariableRef, XmlProjectionPlan.ROWS), GROUP, clauses, result, loop));
    return new Groups(loop.records, fields(rows), served.predicate(),
        (String[]) pipe.getProperty(GroupAggregateDetectionStage.GROUP_AGG_GROUP_FIELDS),
        (String[]) pipe.getProperty(GroupAggregateDetectionStage.GROUP_AGG_KEY_NAMES),
        (String[]) pipe.getProperty(GroupAggregateDetectionStage.GROUP_AGG_FUNCS),
        (String[]) pipe.getProperty(GroupAggregateDetectionStage.GROUP_AGG_FIELDS),
        (String[]) pipe.getProperty(GroupAggregateDetectionStage.GROUP_AGG_OUT_NAMES), rest);
  }

  // ---------------- trees ----------------

  private static AST withoutNext(final AST clause) {
    final AST copy = clause.copy();
    for (int child = 0; child < clause.getChildCount() - 1; child++) {
      copy.addChild(clause.getChild(child).copyTree());
    }
    return copy;
  }

  private static List<AST> copies(final List<AST> clauses) {
    final List<AST> copies = new ArrayList<>(clauses.size());
    for (final AST clause : clauses) {
      // A condition that was cut to its open rest has no clause after it.
      copies.add(clause.getType() == XQ.Selection && clause.getChildCount() == 1
          ? clause.copyTree()
          : withoutNext(clause));
    }
    return copies;
  }

  private static AST wrap(final @Nullable AST call, final AST pipe) {
    if (call == null) {
      return pipe;
    }
    final AST copy = call.copy();
    copy.setStaticContext(call.getStaticContext());
    copy.addChild(pipe);
    for (int argument = 1; argument < call.getChildCount(); argument++) {
      copy.addChild(call.getChild(argument).copyTree());
    }
    return copy;
  }

  private static AST pipeOver(final AST source, final QNm variable, final List<AST> clauses, final AST result,
      final Loop loop) {
    final AST pipe = rowPipe(source, variable, clauses, result);
    pipe.setStaticContext(loop.document.getStaticContext());
    return pipe;
  }

  private static AST rowPipe(final QNm variable, final List<AST> clauses, final AST result) {
    return rowPipe(new AST(XQ.VariableRef, XmlProjectionPlan.ROWS), variable, clauses, result);
  }

  private static AST rowPipe(final AST source, final QNm variable, final List<AST> clauses, final AST result) {
    AST next = new AST(XQ.End);
    next.addChild(result);
    for (int clause = clauses.size() - 1; clause >= 0; clause--) {
      final AST each = clauses.get(clause);
      each.addChild(next);
      next = each;
    }
    final AST binding = new AST(XQ.TypedVariableBinding);
    binding.addChild(new AST(XQ.Variable, variable));
    final AST loop = new AST(XQ.ForBind);
    loop.addChild(binding);
    loop.addChild(source);
    loop.addChild(next);
    final AST start = new AST(XQ.Start);
    start.addChild(loop);
    final AST pipe = new AST(XQ.PipeExpr);
    pipe.addChild(start);
    pipe.setProperty(SOURCE_PATH, new String[] {XmlProjectionPlan.ROWS.getLocalName()});
    return pipe;
  }
}
