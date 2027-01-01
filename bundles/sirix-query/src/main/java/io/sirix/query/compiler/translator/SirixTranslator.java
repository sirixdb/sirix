package io.sirix.query.compiler.translator;

import java.util.LinkedHashSet;
import java.util.Set;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.axis.AbstractAxis;
import io.sirix.axis.AncestorAxis;
import io.sirix.axis.AttributeAxis;
import io.sirix.axis.ChildAxis;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.FollowingAxis;
import io.sirix.axis.FollowingSiblingAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.NestedAxis;
import io.sirix.axis.ParentAxis;
import io.sirix.axis.PrecedingInDocumentOrderAxis;
import io.sirix.axis.PrecedingSiblingAxis;
import io.sirix.axis.SelfAxis;
import io.sirix.axis.filter.FilterAxis;
import io.sirix.axis.filter.xml.AttributeFilter;
import io.sirix.axis.filter.xml.CommentFilter;
import io.sirix.axis.filter.xml.DocumentRootNodeFilter;
import io.sirix.axis.filter.xml.ElementFilter;
import io.sirix.axis.filter.xml.TextFilter;
import io.sirix.axis.filter.xml.XmlNameFilter;
import io.sirix.exception.SirixException;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.path.summary.PathNode;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.query.compiler.XQExt;
import io.sirix.query.compiler.expression.IndexExpr;
import io.sirix.query.compiler.expression.StoredDateTimeCast;
import io.sirix.query.function.StoredDateTimeConstructor;
import io.sirix.query.function.sdb.trx.Commit;
import io.brackit.query.function.ConstructorFunction;
import io.brackit.query.jdm.Type;
import io.sirix.query.compiler.expression.MaterializeExpr;
import io.sirix.query.compiler.expression.TextComparisonExpr;
import io.sirix.query.compiler.optimizer.LetMaterializationStage;
import io.sirix.query.compiler.expression.SirixReplaceValue;
import io.sirix.query.compiler.expression.GuardedConjunctExpr;
import io.sirix.query.compiler.expression.ConjunctInputs;
import io.sirix.query.compiler.optimizer.CheapFirstConjunctStage;
import io.sirix.query.compiler.optimizer.stats.DocumentNodeCount;
import io.sirix.query.compiler.expression.VectorizedPipelineExpr;
import io.sirix.query.function.jn.index.scan.ScanValidTimeIndex;
import io.sirix.query.function.jn.temporal.OpenBitemporal;
import io.brackit.query.function.FunctionExpr;
import io.sirix.query.node.XmlDBNode;
import io.sirix.query.stream.node.ReversedNodeStream;
import io.sirix.query.stream.node.SirixNodeStream;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.longs.Long2ObjectMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.IntNumeric;
import io.brackit.query.atomic.DateTime;
import io.brackit.query.atomic.Str;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import io.brackit.query.compiler.optimizer.PredicateNode;
import io.brackit.query.compiler.optimizer.SourceRef;
import io.brackit.query.compiler.optimizer.VectorizedScanAnnotation;
import io.brackit.query.compiler.translator.PipelineStrategy;
import io.brackit.query.compiler.translator.SequentialPipelineStrategy;
import io.brackit.query.compiler.translator.TopDownTranslator;
import io.brackit.query.expr.DeclVariable;
import io.brackit.query.expr.BoundVariable;
import io.brackit.query.operator.Operator;
import io.sirix.query.compiler.operator.HashMembershipJoin;
import io.sirix.query.compiler.operator.HashMembershipJoin.Binding;
import io.brackit.query.module.Namespaces;
import io.sirix.query.compiler.optimizer.ComputedAggregateDetectionStage;
import io.sirix.query.compiler.optimizer.HashMembershipStage;
import io.sirix.query.scan.SirixExecutorProvider;
import io.sirix.query.scan.SirixVectorizedExecutor;
import io.brackit.query.expr.Accessor;
import io.brackit.query.jdm.Axis;
import io.brackit.query.jdm.Expr;
import io.brackit.query.jdm.Kind;
import io.brackit.query.jdm.Stream;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.jdm.type.AnyNodeType;
import io.brackit.query.jdm.type.AttributeType;
import io.brackit.query.jdm.type.NodeType;
import io.brackit.query.node.stream.EmptyStream;
import io.brackit.query.util.Cfg;
import io.brackit.query.util.Whitespace;
import java.util.ArrayDeque;
import java.util.BitSet;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

import static io.sirix.query.stream.node.TemporalSirixNodeStream.isSimpleNodeTest;

/**
 * Translates queries (optimizes currently path-expressions if {@code OPTIMIZE} is set to true).
 *
 * @author Johannes Lichtenberger
 */
public class SirixTranslator extends TopDownTranslator {

  /**
   * Optimize accessors or not.
   */
  public static final boolean OPTIMIZE = Cfg.asBool("org.sirix.xquery.optimize.accessor", true);

  /**
   * Number of children (needed as a threshold to lookup in path summary if a path exists at all).
   */
  public static final int CHILD_THRESHOLD = Cfg.asInt("org.sirix.xquery.optimize.child.threshold", 100_000);

  /**
   * Number of descendants (needed as a threshold to lookup in path summary if a path exists at all).
   * Independent of the child threshold; an old child override applies only to children.
   */
  public static final int DESCENDANT_THRESHOLD = Cfg.asInt("org.sirix.xquery.optimize.descendant.threshold", -1);

  /**
   * Constructor using sequential (default) pipeline strategy.
   *
   * @param options options map
   */
  public SirixTranslator(final Map<QNm, Str> options) {
    this(options, new SirixPipelineStrategy());
  }

  /**
   * Constructor with explicit pipeline strategy. Pass a {@link SirixBlockPipelineStrategy} to enable
   * parallel (block-based) FLWOR execution via Brackit's ForkJoinPool model with Sirix's grouping
   * refusal recovery.
   *
   * @param options options map
   * @param pipelineStrategy the strategy for pipelines without membership joins; membership joins use
   *        {@link SirixPipelineStrategy}
   */
  public SirixTranslator(final Map<QNm, Str> options, final PipelineStrategy pipelineStrategy) {
    super(options, (node, compiler) -> SirixPipelineStrategy.hasMembershipJoin(node)
        ? new SirixPipelineStrategy().compilePipeExpr(node, compiler)
        : pipelineStrategy.compilePipeExpr(node, compiler));
  }

  @Override
  @SuppressWarnings("ReferenceEquality") // Specialize only the built-in xs:dateTime singleton.
  protected Expr castExpr(final AST node) {
    final AST type = node.getChild(1);
    final Type target = resolveType((QNm) type.getChild(0).getChild(0).getValue(), true);
    if (target == Type.DATI) {
      final boolean allowEmpty = type.getChildCount() == 2 && type.getChild(1).getType() == XQ.CardinalityZeroOrOne;
      return new StoredDateTimeCast(node.getStaticContext(), expr(node.getChild(0), true), allowEmpty);
    }
    return super.castExpr(node);
  }

  @Override
  protected Expr replaceExpr(final AST node) throws QueryException {
    if (node.getType() == XQ.ReplaceValueExpr) {
      final Expr target = expr(node.getChild(0), true);
      final Expr source = expr(node.getChild(1), true);
      return new SirixReplaceValue(source, target);
    }
    return super.replaceExpr(node);
  }

  @Override
  protected Expr anyExpr(AST node) throws QueryException {
    if (node.getType() == XQExt.HashMembershipJoin) {
      // A marker outside a physical selection (e.g. a subsequently folded expression) remains exact.
      return expr(node.getChild(3), true);
    } else if (node.getType() == XQExt.IndexExpr) {
      return indexExpr(node);
    } else if (node.getType() == XQExt.VectorizedPipelineExpr) {
      return new VectorizedPipelineExpr(node.getProperties());
    } else if (node.getType() == XQ.DerefDescendantExpr) {
      return derefDescendantExpr(node);
    }
    final Expr translated = ScanReadExpr.around(super.anyExpr(node), node);
    return Boolean.TRUE.equals(node.getProperty(LetMaterializationStage.MATERIALIZE))
        ? new MaterializeExpr(translated, (QNm[]) node.getProperty(LetMaterializationStage.GLOBAL_DEFAULTS),
            new ConjunctInputs(new QNm[0], (QNm[]) node.getProperty(LetMaterializationStage.CAPTURED), new QNm[0],
                table, node.checkProperty(LetMaterializationStage.NATIVE_STORE)))
        : translated;
  }

  HashMembershipJoin membershipJoin(final Operator in, final AST node) {
    final AST scopeNode = node.getChild(1);
    final Expr scope = expr(scopeNode, true);
    final Binding binding = new Binding(scope);
    if (!(scope instanceof DeclVariable)) {
      table.resolve((QNm) scopeNode.getValue(), binding);
    }
    return new HashMembershipJoin(in, expr(node.getChild(0), true), binding, expr(node.getChild(2), true),
        expr(node.getChild(3), true), (QNm) node.getProperty(HashMembershipStage.FIELD),
        node.checkProperty(HashMembershipStage.ANTI));
  }

  int bindingCount() {
    return table.bound().length;
  }

  /**
   * One of an index-routed source's instant expressions, compiled in the current (pipeline entry)
   * scope: prolog and outer variables resolve, pipeline-bound ones do not exist yet — the admission
   * stage guarantees the expression references none of the latter.
   */
  Expr routedInstant(final AST node) throws QueryException {
    return anyExpr(node);
  }

  /**
   * Release every binding made since {@code initialBindings} (a prefix operator's loop variables).
   */
  void unbindTo(final int initialBindings) {
    for (int count = table.bound().length - initialBindings; count > 0; count--) {
      table.unbind();
    }
  }

  Expr pipelineReturn(final AST node, final int initialBindings) {
    final Expr result = anyExpr(node);
    for (int count = table.bound().length - initialBindings; count > 0; count--) {
      table.unbind();
    }
    return result;
  }

  @Override
  protected Expr andExpr(final AST node) throws QueryException {
    final Expr ordered = super.andExpr(node);
    final AST original = (AST) node.getProperty(CheapFirstConjunctStage.ORIGINAL);
    return original == null
        ? ordered
        : new GuardedConjunctExpr(ordered, super.andExpr(original),
            new ConjunctInputs((QNm[]) node.getProperty(CheapFirstConjunctStage.INPUTS),
                (QNm[]) node.getProperty(CheapFirstConjunctStage.CAPTURED),
                (QNm[]) node.getProperty(CheapFirstConjunctStage.DEFAULTS), table,
                Boolean.TRUE.equals(node.getProperty(CheapFirstConjunctStage.NATIVE_STORE))));
  }

  /** {@code ne} and {@code !=} raise the type error of the other operators (QRY-208). */
  @Override
  protected Expr comparisonExpr(final AST node) throws QueryException {
    final int operator = node.getChild(0).getType();
    if (operator != XQ.ValueCompNE && operator != XQ.GeneralCompNE) {
      return super.comparisonExpr(node);
    }
    return new TextComparisonExpr(expr(node.getChild(1), true), expr(node.getChild(2), true),
        operator == XQ.GeneralCompNE);
  }

  @Override
  protected Expr derefDescendantExpr(AST node) throws QueryException {
    Expr object = expr(node.getChild(0), true);
    Expr field = expr(node.getChild(1), true);
    return new DerefDescendantExpr(object, field);
  }


  private static final Set<String> COMPUTED_AGG_FUNCS = Set.of("sum", "avg", "min", "max", "count");

  /**
   * Optimizer-marked valid-time scans retain deferred point evaluation so empty arrays do not
   * evaluate the point expression.
   *
   * <p>
   * {@code sum|avg|min|max|count(<computed pipe>)} — an aggregate call whose sole argument is a
   * pipeline {@link ComputedAggregateDetectionStage} annotated as a servable computed-expression
   * fold. Emits the projection-served expression with the GENERIC function call compiled alongside as
   * the runtime fallback. Unmarked calls retain the generic translation.
   */
  @Override
  protected Expr functionCall(AST node) throws QueryException {
    if (Commit.COMMIT.equals(node.getValue()) && node.getChildCount() > 0
        && ctx.getFunctions().resolve(Commit.COMMIT, node.getChildCount()) instanceof Commit commit) {
      for (int i = 0; i < node.getChildCount(); i++) {
        if (node.getChild(i).getType() == XQ.ArgumentPlaceHolder) {
          return super.functionCall(node);
        }
      }
      final Expr[] arguments = new Expr[node.getChildCount()];
      for (int i = 0; i < arguments.length; i++) {
        arguments[i] = expr(node.getChild(i), i != 0);
      }
      return new FunctionExpr(node.getStaticContext(), commit, arguments) {
        @Override
        public boolean isUpdating() {
          return arguments[0].isUpdating();
        }
      };
    }
    final ConstructorFunction constructor = dateTimeConstructor(node);
    if (constructor != null) {
      return new FunctionExpr(node.getStaticContext(), new StoredDateTimeConstructor(constructor),
          new Expr[] {expr(node.getChild(0), true)});
    }
    if (OpenBitemporal.OPEN_BITEMPORAL_SLICE.equals(node.getValue()) && node.getChildCount() == 7
        && node.checkProperty(OpenBitemporal.INTERNAL_SLICE)) {
      final Expr[] arguments = new Expr[7];
      for (int i = 0; i < arguments.length; i++) {
        arguments[i] = expr(node.getChild(i), true);
      }
      return new FunctionExpr(ctx, OpenBitemporal.forSlice(), arguments);
    }
    if (ScanValidTimeIndex.SCAN_VALID_TIME_INDEX.equals(node.getValue())
        && (node.getChildCount() == 6 || node.getChildCount() == 7)
        && node.checkProperty(ScanValidTimeIndex.DEFERRED_RANGE)) {
      return new SirixValidTimeRangeExpr(ctx, expr(node.getChild(0), true), expr(node.getChild(1), true),
          expr(node.getChild(5), true), ((Str) node.getChild(2).getValue()).stringValue(),
          ((Str) node.getChild(3).getValue()).stringValue(), ((IntNumeric) node.getChild(4).getValue()).intValue(),
          node.getChildCount() == 7
              ? expr(node.getChild(6), true)
              : null);
    }
    if (ScanValidTimeIndex.SCAN_VALID_TIME_INDEX.equals(node.getValue()) && node.getChildCount() == 5
        && node.checkProperty(ScanValidTimeIndex.DEFERRED_POINT)) {
      return validTimePoint(node);
    }
    return computedAggregateOrFunction(node);
  }

  private Expr validTimePoint(final AST node) {
    final AST pointNode = node.getChild(1);
    Expr point = expr(pointNode, true);
    if (pointNode.getType() == XQ.FunctionCall) {
      try {
        point = new DateTime(Whitespace.normalizeXML11(pointNode.getChild(0).getStringValue()));
      } catch (final QueryException ignored) {
      }
    }
    final SirixValidTimeScanExpr scan = new SirixValidTimeScanExpr(ctx, expr(node.getChild(0), true), point,
        ((Str) node.getChild(2).getValue()).stringValue(), ((Str) node.getChild(3).getValue()).stringValue(),
        ((IntNumeric) node.getChild(4).getValue()).intValue());
    if (point instanceof BoundVariable variable) {
      table.resolve(variable.getName(), scan);
    }
    return scan;
  }

  /**
   * Whether a count over {@code argument}, grouped keys or distinct values, reaches the executor. The
   * count of distinct values has no argument for a condition, so with one it does not (QRY-944).
   */
  private static boolean isRoutedDistinctCount(final AST argument) {
    final int type = argument.getType();
    return (type == XQ.PipeExpr && Boolean.TRUE.equals(argument.getProperty("VECTORIZED_COUNT_DISTINCT")))
        || (type == XQ.FunctionCall && argument.getChildCount() == 1 && argument.getValue() instanceof QNm function
            && "distinct-values".equals(function.getLocalName()) && argument.getChild(0).getType() == XQ.PipeExpr
            && Boolean.TRUE.equals(argument.getChild(0).getProperty("VECTORIZED_AGGREGATE"))
            && argument.getChild(0).getProperty(VectorizedScanAnnotation.PREDICATE_TREE) == null);
  }

  private Expr computedAggregateOrFunction(final AST node) {
    if (node.getChildCount() == 1 && node.getValue() instanceof QNm function && builtinAggregate(function)
        && "count".equals(function.getLocalName()) && node.getChild(0).getType() == XQ.PipeExpr
        && SirixPipelineStrategy.needsGroupingFallback(node.getChild(0))) {
      return new FunctionExpr(node.getStaticContext(), ctx.getFunctions().resolve(function, 1),
          new Expr[] {expr(node.getChild(0), true)});
    }
    if (node.getChildCount() == 1 && node.getValue() instanceof QNm function && builtinAggregate(function)
        && "count".equals(function.getLocalName())
        && SequentialPipelineStrategy.getVectorizedExecutor() instanceof SirixVectorizedExecutor executor
        && executor.readsLiveWriter() && isRoutedDistinctCount(node.getChild(0))) {
      // A committed revision answers each of these; a live writer refuses what its projection lacks.
      final AST genericCall = node.copyTree();
      final AST argument = genericCall.getChild(0);
      final AST pipe = argument.getType() == XQ.PipeExpr
          ? argument
          : argument.getChild(0);
      pipe.setProperty("VECTORIZED_COUNT_DISTINCT", false);
      pipe.setProperty("VECTORIZED_AGGREGATE", false);
      return new VectorizedFallbackExpr(super.functionCall(node), super.functionCall(genericCall));
    }
    if (node.getChildCount() == 1 && node.getValue() instanceof QNm function && builtinAggregate(function)
        && Set.of("sum", "avg", "min", "max").contains(function.getLocalName())
        && node.getChild(0).getType() == XQ.PipeExpr
        && Boolean.TRUE.equals(node.getChild(0).getProperty("VECTORIZED_AGGREGATE"))
        && node.getChild(0).getProperty("VECTORIZED_AGGREGATE_BINARY") == null
        && SequentialPipelineStrategy.getVectorizedExecutor() != null) {
      return withGenericCall(node, VectorizedScanAnnotation.VECTORIZED_AGGREGATE);
    }
    if (node.getChildCount() == 1 && node.getValue() instanceof QNm fn && node.getChild(0).getType() == XQ.PipeExpr
        && Boolean.TRUE.equals(node.getChild(0).getProperty(ComputedAggregateDetectionStage.COMPUTED_AGG))
        && COMPUTED_AGG_FUNCS.contains(fn.getLocalName())
        && SequentialPipelineStrategy.getVectorizedExecutor() instanceof SirixExecutorProvider executor) {
      // Built-in aggregates only: unprefixed calls resolve to the JSONiq default function
      // namespace, fn:* to the XQuery one — both are the builtins. A user-defined
      // local:sum must never be served with fn:sum semantics.
      if (builtinAggregate(fn)) {
        final AST pipe = node.getChild(0);
        final String[] sourcePath = (String[]) pipe.getProperty("VECTORIZED_SOURCE_PATH_PREFIX");
        final SourceRef sourceRef = (SourceRef) pipe.getProperty("VECTORIZED_SOURCE_REF");
        final String[] fields = (String[]) pipe.getProperty(ComputedAggregateDetectionStage.COMPUTED_AGG_FIELDS);
        final int[] code = (int[]) pipe.getProperty(ComputedAggregateDetectionStage.COMPUTED_AGG_CODE);
        final long[] consts = (long[]) pipe.getProperty(ComputedAggregateDetectionStage.COMPUTED_AGG_CONSTS);
        if (sourcePath != null && fields != null && code != null && consts != null
            && SirixPipelineStrategy.acceptsOrRuntimeCheckable(executor, sourceRef)) {
          // Admit a VARIABLE (external-variable) source at compile time and re-verify its actual
          // binding per evaluation — the same runtime gate the four pipeline serving exprs use.
          final Expr generic = super.functionCall(node);
          return new SirixComputedAggregateExpr(executor, sourcePath,
              (PredicateNode) pipe.getProperty("VECTORIZED_PREDICATE_TREE"), fn.getLocalName(), fields, code, consts,
              sourceRef, generic);
        }
      }
    }
    if (node.getChildCount() == 1 && node.getValue() instanceof QNm function && builtinAggregate(function)
        && "count".equals(function.getLocalName()) && SequentialPipelineStrategy.getVectorizedExecutor() != null) {
      final AST argument = node.getChild(0);
      if (argument.getType() == XQ.PipeExpr) {
        if (Boolean.TRUE.equals(argument.getProperty(VectorizedScanAnnotation.VECTORIZED_COUNT))) {
          return withGenericCall(node, VectorizedScanAnnotation.VECTORIZED_COUNT);
        }
        if (Boolean.TRUE.equals(argument.getProperty(VectorizedScanAnnotation.VECTORIZED_COUNT_DISTINCT))) {
          return withGenericCall(node, VectorizedScanAnnotation.VECTORIZED_COUNT_DISTINCT);
        }
      } else if (argument.getType() == XQ.FunctionCall && argument.getChildCount() == 1
          && argument.getValue() instanceof QNm inner && "distinct-values".equals(inner.getLocalName())
          && argument.getChild(0).getType() == XQ.PipeExpr
          && Boolean.TRUE.equals(argument.getChild(0).getProperty(VectorizedScanAnnotation.VECTORIZED_AGGREGATE))) {
        // The route counts the values of every record: it has no argument for a condition (QRY-944).
        return argument.getChild(0).getProperty(VectorizedScanAnnotation.PREDICATE_TREE) == null
            ? withGenericCall(node, VectorizedScanAnnotation.VECTORIZED_AGGREGATE)
            : genericCall(node, VectorizedScanAnnotation.VECTORIZED_AGGREGATE);
      }
    }
    return super.functionCall(node);
  }

  /** The routed call with the ordinary one behind it, for a route that refuses while it runs. */
  private Expr withGenericCall(final AST node, final String annotation) {
    return new VectorizedFallbackExpr(ScanReadExpr.around(super.functionCall(node), node),
        genericCall(node, annotation));
  }

  private Expr genericCall(final AST node, final String annotation) {
    final AST genericCall = node.copyTree();
    // Disable only this scalar SPI annotation; nested expressions keep their own routing.
    AST pipe = genericCall.getChild(0);
    while (pipe.getType() != XQ.PipeExpr) {
      pipe = pipe.getChild(0); // the argument of distinct-values
    }
    pipe.setProperty(annotation, false);
    return super.functionCall(genericCall);
  }

  private static boolean builtinAggregate(final QNm fn) {
    final String ns = fn.getNamespaceURI();
    return ns == null || ns.isEmpty() || Namespaces.FN_NSURI.equals(ns) || Namespaces.DEFAULT_FN_NSURI.equals(ns);
  }

  private @Nullable ConstructorFunction dateTimeConstructor(final AST node) {
    if (node.getValue() instanceof QNm name && "http://www.w3.org/2001/XMLSchema".equals(name.getNamespaceURI())
        && "dateTime".equals(name.getLocalName()) && node.getChildCount() == 1
        && node.getChild(0).getType() != XQ.ArgumentPlaceHolder
        && ctx.getFunctions().resolve(name, 1) instanceof ConstructorFunction constructor) {
      return constructor;
    }
    return null;
  }

  private Expr indexExpr(AST node) {
    return new IndexExpr(node.getProperties(), expr(node.getChild(0), true), node.getChildCount() < 2
        ? null
        : expr(node.getChild(1), true));
  }

  @Override
  protected Accessor axis(final AST node) {
    if (!OPTIMIZE) {
      return super.axis(node);
    }
    return switch (node.getType()) {
      case XQ.DESCENDANT -> new DescOrSelf(Axis.DESCENDANT);
      case XQ.DESCENDANT_OR_SELF -> new DescOrSelf(Axis.DESCENDANT_OR_SELF);
      case XQ.CHILD -> new Child(Axis.CHILD);
      case XQ.ATTRIBUTE -> new Attribute(Axis.ATTRIBUTE);
      case XQ.PARENT -> new Parent(Axis.PARENT);
      case XQ.ANCESTOR -> new AncestorOrSelf(Axis.ANCESTOR);
      case XQ.ANCESTOR_OR_SELF -> new AncestorOrSelf(Axis.ANCESTOR_OR_SELF);
      case XQ.FOLLOWING -> new Following(Axis.FOLLOWING);
      case XQ.FOLLOWING_SIBLING -> new FollowingSibling(Axis.FOLLOWING_SIBLING);
      case XQ.PRECEDING -> new Preceding(Axis.PRECEDING);
      case XQ.PRECEDING_SIBLING -> new PrecedingSibling(Axis.PRECEDING_SIBLING);
      default -> super.axis(node);
    };
  }

  /**
   * {@code preceding::} optimization.
   *
   * @author Johannes Lichtenberger
   */
  private static final class Preceding extends Accessor {
    /**
     * Constructor.
     *
     * @param axis the axis to evaluate
     */
    private Preceding(final Axis axis) {
      super(axis);
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node, final NodeType test) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.PRECEDING.performStep(node, test);
      }
      if (!isSimpleNodeTest(test)) {
        return super.performStep(node, test);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new SirixNodeStream(SirixTranslator.getAxis(test, rtx, new PrecedingInDocumentOrderAxis(rtx)),
          dbNode.getCollection());
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.PRECEDING.performStep(node);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new SirixNodeStream(new PrecedingInDocumentOrderAxis(rtx), dbNode.getCollection());
    }
  }

  /**
   * {@code preceding-sibling::} optimization.
   *
   * @author Johannes Lichtenberger
   */
  private static final class PrecedingSibling extends Accessor {
    /**
     * Constructor.
     *
     * @param axis the axis to evaluate
     */
    private PrecedingSibling(final Axis axis) {
      super(axis);
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node, final NodeType test) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.PRECEDING_SIBLING.performStep(node, test);
      }
      if (!isSimpleNodeTest(test)) {
        return super.performStep(node, test);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new SirixNodeStream(SirixTranslator.getAxis(test, rtx, new PrecedingSiblingAxis(rtx)),
          dbNode.getCollection());
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.PRECEDING_SIBLING.performStep(node);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new SirixNodeStream(new PrecedingSiblingAxis(rtx), dbNode.getCollection());
    }
  }

  /**
   * {@code following-sibling::} optimization.
   *
   * @author Johannes Lichtenberger
   */
  private static final class FollowingSibling extends Accessor {
    /**
     * Constructor.
     *
     * @param axis the axis to evaluate
     */
    private FollowingSibling(final Axis axis) {
      super(axis);
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node, final NodeType test) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.FOLLOWING_SIBLING.performStep(node, test);
      }
      if (!isSimpleNodeTest(test)) {
        return super.performStep(node, test);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new SirixNodeStream(SirixTranslator.getAxis(test, rtx, new FollowingSiblingAxis(rtx)),
          dbNode.getCollection());
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.FOLLOWING_SIBLING.performStep(node);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new SirixNodeStream(new FollowingSiblingAxis(rtx), dbNode.getCollection());
    }
  }

  /**
   * {@code following::} optimization.
   *
   * @author Johannes Lichtenberger
   */
  private static final class Following extends Accessor {
    /**
     * Constructor.
     *
     * @param axis the axis to evaluate
     */
    private Following(final Axis axis) {
      super(axis);
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node, final NodeType test) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.FOLLOWING.performStep(node, test);
      }
      if (!isSimpleNodeTest(test)) {
        return super.performStep(node, test);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new SirixNodeStream(SirixTranslator.getAxis(test, rtx, new FollowingAxis(rtx)), dbNode.getCollection());
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.FOLLOWING.performStep(node);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new SirixNodeStream(new FollowingAxis(rtx), dbNode.getCollection());
    }
  }

  /**
   * {@code ancestor::} and {@code ancestor-or-self::} optimization.
   *
   * @author Johannes Lichtenberger
   */
  private static final class AncestorOrSelf extends Accessor {
    /**
     * Determine if self is included or not.
     */
    private final IncludeSelf includeSelf;

    /**
     * Constructor.
     *
     * @param axis the axis to evaluate
     */
    private AncestorOrSelf(final Axis axis) {
      super(axis);
      includeSelf = axis == Axis.ANCESTOR
          ? IncludeSelf.NO
          : IncludeSelf.YES;
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node, final NodeType test) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return (includeSelf == IncludeSelf.YES
            ? Accessor.ANCESTOR_OR_SELF
            : Accessor.ANCESTOR).performStep(node, test);
      }
      if (!isSimpleNodeTest(test)) {
        return super.performStep(node, test);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new ReversedNodeStream(SirixTranslator.getAxis(test, rtx, new AncestorAxis(rtx, includeSelf)),
          dbNode.getCollection());
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return (includeSelf == IncludeSelf.YES
            ? Accessor.ANCESTOR_OR_SELF
            : Accessor.ANCESTOR).performStep(node);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new ReversedNodeStream(new AncestorAxis(rtx, includeSelf), dbNode.getCollection());
    }
  }

  /**
   * {@code attribute::} optimization.
   *
   * @author Johannes Lichtenberger
   */
  private static final class Parent extends Accessor {
    /**
     * Constructor.
     *
     * @param axis the axis to evaluate
     */
    private Parent(final Axis axis) {
      super(axis);
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node, final NodeType test) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.PARENT.performStep(node, test);
      }
      if (!isSimpleNodeTest(test)) {
        return super.performStep(node, test);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new SirixNodeStream(SirixTranslator.getAxis(test, rtx, new ParentAxis(rtx)), dbNode.getCollection());
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.PARENT.performStep(node);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new SirixNodeStream(new ParentAxis(rtx), dbNode.getCollection());
    }
  }

  /**
   * {@code attribute::} optimization.
   *
   * @author Johannes Lichtenberger
   */
  private static final class Attribute extends Accessor {
    /**
     * Constructor.
     *
     * @param axis the axis to evaluate
     */
    private Attribute(final Axis axis) {
      super(axis);
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node, final NodeType test) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.ATTRIBUTE.performStep(node, test);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      final AttributeAxis axis = new AttributeAxis(rtx);
      if (test instanceof AnyNodeType || rtx.getAttributeCount() == 0) {
        return new SirixNodeStream(axis, dbNode.getCollection());
      }
      if (test instanceof AttributeType && test.getType() == null) {
        final QNm name = test.getQName();
        if (name == null) {
          return new SirixNodeStream(axis, dbNode.getCollection());
        }
        // Keep name resolution lazy: XmlNameFilter rejects local-name misses before loading the
        // namespace dictionary. EmptyAttributeAxisWorkBudgetTest guards this cold-query budget.
        return new SirixNodeStream(new FilterAxis<>(axis, new XmlNameFilter(rtx, name)), dbNode.getCollection());
      }
      return new KindFilter(test, new SirixNodeStream(axis, dbNode.getCollection()));
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.ATTRIBUTE.performStep(node);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new SirixNodeStream(new AttributeAxis(rtx), dbNode.getCollection());
    }
  }

  /**
   * Worker-local path-summary matches. Compiled accessors are shared by parallel FLWOR execution, so
   * document identity, cache lookup and publication must stay in the same worker.
   */
  private static final class PathSummaryMatches {
    private final Long2ObjectMap<BitSet> matchesByPath = new Long2ObjectOpenHashMap<>();
    private final IncludeSelf self;
    private long databaseId;
    private long resourceId;
    private int revision;
    private @Nullable QNm name;

    private PathSummaryMatches(final IncludeSelf self) {
      this.self = self;
    }

    private BitSet match(final XmlNodeReadOnlyTrx rtx, final PathSummaryReader reader, final QNm qName) {
      final long pcr = rtx.isDocumentRoot()
          ? Fixed.DOCUMENT_NODE_KEY.getStandardProperty()
          : rtx.getPathNodeKey();
      final ResourceConfiguration configuration = rtx.getResourceSession().getResourceConfig();
      final int currentRevision = rtx.getRevisionNumber();
      if (databaseId != configuration.getDatabaseId() || resourceId != configuration.getID()
          || revision != currentRevision || !qName.equals(name)) {
        matchesByPath.clear();
        databaseId = configuration.getDatabaseId();
        resourceId = configuration.getID();
        revision = currentRevision;
        name = qName;
      }
      BitSet matches = matchesByPath.get(pcr);
      if (matches == null) {
        reader.moveTo(pcr);
        final int contextLevel = reader.getLevel();
        final int minLevel = self == IncludeSelf.YES
            ? contextLevel
            : contextLevel + 1;
        matches = reader.match(qName, minLevel, NodeKind.ELEMENT);
        for (int candidate = matches.nextSetBit(0); candidate >= 0; candidate = matches.nextSetBit(candidate + 1)) {
          long ancestorKey = candidate;
          PathNode ancestor = reader.getPathNodeForPathNodeKey(ancestorKey);
          while (ancestor != null && ancestor.getLevel() > contextLevel) {
            ancestorKey = ancestor.getParentKey();
            ancestor = reader.getPathNodeForPathNodeKey(ancestorKey);
          }
          if (ancestorKey != pcr) {
            matches.clear(candidate);
          }
        }
        matchesByPath.put(pcr, matches);
      }
      return matches;
    }
  }

  /**
   * {@code child::} optimization.
   *
   * @author Johannes Lichtenberger
   */
  private static final class Child extends Accessor {
    /**
     * Worker-local cache; see {@link PathSummaryMatches} for the ownership invariant.
     */
    private final ThreadLocal<PathSummaryMatches> filterMap;

    /**
     * Constructor.
     *
     * @param axis the axis to evaluate
     */
    private Child(final Axis axis) {
      super(axis);
      filterMap = ThreadLocal.withInitial(() -> new PathSummaryMatches(IncludeSelf.NO));
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node, final NodeType test) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.CHILD.performStep(node, test);
      }
      if (!isSimpleNodeTest(test)) {
        return super.performStep(node, test);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      if (rtx.getResourceSession().getResourceConfig().withPathSummary && test.getNodeKind() == Kind.ELEMENT
          && test.getQName() != null && (rtx.isElement() || rtx.isDocumentRoot())
          && rtx.getChildCount() > CHILD_THRESHOLD) {
        // QRY-804: the path summary belongs to this step, which closes it on every way out.
        try (PathSummaryReader reader = rtx.getResourceSession().openPathSummary(rtx.getRevisionNumber())) {
          final BitSet matches = filterMap.get().match(rtx, reader, test.getQName());
          // No matches.
          if (matches.cardinality() == 0) {
            return new EmptyStream<>();
          }
        } catch (final SirixException e) {
          throw new QueryException(new QNm(e.getMessage()), e);
        }
      }

      return new SirixNodeStream(SirixTranslator.getAxis(test, rtx, new ChildAxis(rtx)), dbNode.getCollection());
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return Accessor.CHILD.performStep(node);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new SirixNodeStream(new ChildAxis(rtx), dbNode.getCollection());
    }
  }

  /**
   * {@code descendant::} and {@code descendant-or-self::} path-optimizations.
   *
   * @author Johannes Lichtenberger
   */
  private static final class DescOrSelf extends Accessor {
    /**
     * Determines if current node is included (-or-self part).
     */
    private final IncludeSelf self;

    /**
     * Worker-local cache; see {@link PathSummaryMatches} for the ownership invariant.
     */
    private final ThreadLocal<PathSummaryMatches> filterMap;

    /**
     * Constructor.
     *
     * @param axis the axis to evaluate
     */
    private DescOrSelf(final Axis axis) {
      super(axis);
      self = axis == Axis.DESCENDANT_OR_SELF
          ? IncludeSelf.YES
          : IncludeSelf.NO;
      filterMap = ThreadLocal.withInitial(() -> new PathSummaryMatches(self));
    }

    // S3776: preserve the per-context-node descendant dispatch in this count-source-only change.
    @SuppressWarnings({"ConstantConditions", "java:S3776"})
    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node, final NodeType test) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return (self == IncludeSelf.YES
            ? Accessor.DESCENDANT_OR_SELF
            : Accessor.DESCENDANT).performStep(node, test);
      }
      if (!isSimpleNodeTest(test)) {
        return super.performStep(node, test);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      if (rtx.getResourceSession().getResourceConfig().withPathSummary && test.getNodeKind() == Kind.ELEMENT
          && test.getQName() != null && (rtx.isElement() || rtx.isDocumentRoot())
          && DocumentNodeCount.estimate(rtx) > DESCENDANT_THRESHOLD) {
        // QRY-804: the path summary belongs to this step, which closes it on every way out.
        try (PathSummaryReader reader = rtx.getResourceSession().openPathSummary(rtx.getRevisionNumber())) {
          final BitSet matches = filterMap.get().match(rtx, reader, test.getQName());
          final boolean matchingSelf = self == IncludeSelf.YES && rtx.isElement()
              && matches.get((int) rtx.getPathNodeKey()) && test.getQName().equals(rtx.getName());
          // No matches.
          if (matches.cardinality() == 0) {
            return new EmptyStream<>();
          }
          // One match.
          if (matches.cardinality() == 1) {
            final int level = getLevel(dbNode);
            final long pcr2 = matches.nextSetBit(0);
            reader.moveTo(pcr2);
            assert reader.getPathNode() != null;
            final int matchLevel = reader.getPathNode().getLevel();
            // Match at the same level.
            if (self == IncludeSelf.YES && matchLevel == level) {
              return matchingSelf
                  ? new SirixNodeStream(new SelfAxis(rtx), dbNode.getCollection())
                  : new EmptyStream<>();
            }
            // Match at the next level (single child-path).
            if (matchLevel == level + 1) {
              return new SirixNodeStream(
                  new FilterAxis<>(new ChildAxis(rtx), new ElementFilter(rtx), new XmlNameFilter(rtx, test.getQName())),
                  dbNode.getCollection());
            }
            // Match at a level below the child level.
            final Deque<QNm> names = getNames(matchLevel, level, reader);
            return new SirixNodeStream(buildQuery(rtx, names), dbNode.getCollection());
          }
          // More than one match.
          boolean onSameLevel = true;
          int i = matches.nextSetBit(0);
          reader.moveTo(i);
          int level = reader.getLevel();
          final int tmpLevel = level;
          for (i = matches.nextSetBit(i + 1); i >= 0; i = matches.nextSetBit(i + 1)) {
            reader.moveTo(i);
            level = reader.getLevel();
            if (level != tmpLevel) {
              onSameLevel = false;
              break;
            }
          }
          // Matches on same level.
          final Deque<AbstractAxis> axisQueue = new ArrayDeque<>(matches.cardinality());
          if (onSameLevel) {
            for (int j = level, nodeLevel = getLevel(dbNode); j > nodeLevel; j--) {
              // Build a set and turn it into a list for sorting.
              final Set<QNm> pathNodeQNmSet = new LinkedHashSet<>();
              for (i = matches.nextSetBit(0); i >= 0; i = matches.nextSetBit(i + 1)) {
                reader.moveTo(i);
                for (int k = level; k > j; k--) {
                  reader.moveToParent();
                }
                pathNodeQNmSet.add(Objects.requireNonNull(reader.getName()));
              }
              final List<QNm> pathNodeQNmsList = List.copyOf(pathNodeQNmSet);
              final QNm name = pathNodeQNmsList.get(0);
              boolean sameName = true;
              for (int k = 1; k < pathNodeQNmsList.size(); k++) {
                if (pathNodeQNmsList.get(k).atomicCmp(name) != 0) {
                  sameName = false;
                  break;
                }
              }

              axisQueue.push(sameName
                  ? new FilterAxis<>(new ChildAxis(rtx), new ElementFilter(rtx), new XmlNameFilter(rtx, name))
                  : new FilterAxis<>(new ChildAxis(rtx), new ElementFilter(rtx)));
            }

            AbstractAxis axis = axisQueue.pop();
            for (int k = 0, size = axisQueue.size(); k < size; k++) {
              axis = new NestedAxis(axis, axisQueue.pop());
            }
            return new SirixNodeStream(axis, dbNode.getCollection());
          } else {
            // Matches on different levels.
            level = getLevel(dbNode);
            for (i = matches.nextSetBit(0); i >= 0; i = matches.nextSetBit(i + 1)) {
              reader.moveTo(i);
              assert reader.getPathNode() != null;
              final int matchLevel = reader.getPathNode().getLevel();

              // Match at the same level.
              if (self == IncludeSelf.YES && matchLevel == level) {
                if (matchingSelf) {
                  axisQueue.addLast(new SelfAxis(rtx));
                }
              }
              // Match at the next level (single child-path).
              else if (matchLevel == level + 1) {
                axisQueue.addLast(new FilterAxis<>(new ChildAxis(rtx), new ElementFilter(rtx),
                    new XmlNameFilter(rtx, test.getQName())));
              }
              // Match at a level below the child level.
              else {
                final Deque<QNm> names = getNames(matchLevel, level, reader);
                axisQueue.addLast(buildQuery(rtx, names));
              }
            }
            while (axisQueue.size() > 1) {
              axisQueue.addLast(new OrderedUnionAxis(rtx, axisQueue.removeFirst(), axisQueue.removeFirst()));
            }
            return new SirixNodeStream(axisQueue.removeFirst(), dbNode.getCollection());
          }
        } catch (final SirixException e) {
          throw new QueryException(new QNm(e.getMessage()), e);
        }
      }
      return super.performStep(node, test);
    }

    // Get all names on the path up to level.
    private static Deque<QNm> getNames(final int matchLevel, final int level, final PathSummaryReader reader) {
      // Match at a level below this level which is not a direct child.
      final Deque<QNm> names = new ArrayDeque<>(matchLevel - level);
      for (int i = matchLevel; i > level; i--) {
        names.push(reader.getName());
        reader.moveToParent();
      }
      return names;
    }

    // Build the query.
    private static AbstractAxis buildQuery(final XmlNodeReadOnlyTrx rtx, final Deque<QNm> names) {
      AbstractAxis axis =
          new FilterAxis<>(new ChildAxis(rtx), new ElementFilter(rtx), new XmlNameFilter(rtx, names.pop()));
      for (int i = 0, size = names.size(); i < size; i++) {
        axis = new NestedAxis(axis,
            new FilterAxis<>(new ChildAxis(rtx), new ElementFilter(rtx), new XmlNameFilter(rtx, names.pop())));
      }
      return axis;
    }

    @Override
    public Stream<? extends Node<?>> performStep(final Node<?> node) {
      if (!(node instanceof final XmlDBNode dbNode)) {
        return (self == IncludeSelf.YES
            ? Accessor.DESCENDANT_OR_SELF
            : Accessor.DESCENDANT).performStep(node);
      }
      final XmlNodeReadOnlyTrx rtx = dbNode.getTrx();
      return new SirixNodeStream(new DescendantAxis(rtx, self), dbNode.getCollection());
    }
  }

  private static int getLevel(final XmlDBNode dbNode) {
    final XmlNodeReadOnlyTrx rtx = dbNode.getRtx();
    final SirixDeweyID deweyID = rtx.getDeweyID();
    if (deweyID != null) {
      return deweyID.getLevel();
    }
    final long nodeKey = rtx.getNodeKey();
    int level = 0;
    try {
      while (rtx.moveToParent()) {
        level++;
      }
      return level;
    } finally {
      rtx.moveTo(nodeKey);
    }
  }

  private static AbstractAxis getAxis(final NodeType test, final XmlNodeReadOnlyTrx trx, final AbstractAxis innerAxis) {
    final FilterAxis<XmlNodeReadOnlyTrx> axis;

    switch (test.getNodeKind()) {
      case COMMENT -> axis = new FilterAxis<>(innerAxis, new CommentFilter(trx));
      case ELEMENT -> {
        if (test.getQName() == null) {
          axis = new FilterAxis<>(innerAxis, new ElementFilter(trx));
        } else {
          axis = new FilterAxis<>(innerAxis, new ElementFilter(trx), new XmlNameFilter(trx, test.getQName()));
        }
      }
      case TEXT -> axis = new FilterAxis<>(innerAxis, new TextFilter(trx));
      case ATTRIBUTE -> {
        if (test.getQName() == null) {
          axis = new FilterAxis<>(innerAxis, new AttributeFilter(trx));
        } else {
          axis = new FilterAxis<>(innerAxis, new AttributeFilter(trx), new XmlNameFilter(trx, test.getQName()));
        }
      }
      case DOCUMENT -> axis = new FilterAxis<>(innerAxis, new DocumentRootNodeFilter(trx));
      default -> throw new AssertionError(); // Must not happen.
    }

    return axis;
  }
}
