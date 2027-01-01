package io.sirix.query.compiler.translator;

import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.Tuple;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.optimizer.SourceRef;
import io.brackit.query.expr.VectorizedGroupByExpr;
import io.brackit.query.jdm.Expr;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.util.ExprUtil;
import io.sirix.query.RevisionOrigin;

/**
 * Brackit's analytical scan, which answers in the place of a document the query would open. It does
 * not pass its source on to the executor, so this expression says that the query named no revision
 * ({@code
 * spec: QRY-814}).
 */
final class ScanReadExpr implements Expr {

  private final Expr scan;
  private final SourceRef source;

  private ScanReadExpr(final Expr scan, final SourceRef source) {
    this.scan = scan;
    this.source = source;
  }

  /**
   * @param expression a translated expression
   * @param node the node it was translated from
   * @return {@code expression}, if it is no such scan or its source is unknown
   */
  static Expr around(final Expr expression, final AST node) {
    if (!(expression instanceof VectorizedGroupByExpr)) {
      return expression;
    }
    // An aggregate function is annotated on its argument, count(distinct-values(...)) on that of the
    // inner function: the scan stands for everything down to the annotated node.
    AST annotated = node;
    Object source = annotated.getProperty("VECTORIZED_SOURCE_REF");
    while (source == null && annotated.getChildCount() != 0) {
      annotated = annotated.getChild(0);
      source = annotated.getProperty("VECTORIZED_SOURCE_REF");
    }
    return source instanceof SourceRef reference
        ? new ScanReadExpr(expression, reference)
        : expression;
  }

  @Override
  public Sequence evaluate(final QueryContext context, final Tuple tuple) throws QueryException {
    return RevisionOrigin.isRequested(source, context)
        ? scan.evaluate(context, tuple)
        : RevisionOrigin.scanImplicitly(() -> scan.evaluate(context, tuple));
  }

  @Override
  public Item evaluateToItem(final QueryContext context, final Tuple tuple) throws QueryException {
    return ExprUtil.asItem(evaluate(context, tuple));
  }

  /** A scan changes nothing, and it answers something. */
  @Override
  public boolean isUpdating() {
    return false;
  }

  @Override
  public boolean isVacuous() {
    return false;
  }
}
