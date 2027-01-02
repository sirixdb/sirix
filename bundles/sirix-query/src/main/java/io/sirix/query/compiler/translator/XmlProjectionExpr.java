package io.sirix.query.compiler.translator;

import io.brackit.query.QueryContext;
import io.brackit.query.Tuple;
import io.brackit.query.jdm.Expr;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.util.ExprUtil;
import io.sirix.query.compiler.optimizer.XmlProjectionPlan;
import io.sirix.query.scan.XmlProjectionReader;
import org.jspecify.annotations.Nullable;

/**
 * An expression over XML records: answered from a projection index where one holds what the
 * document would give, and from the document otherwise (QRY-912).
 */
final class XmlProjectionExpr implements Expr {

  private final XmlProjectionReader reader;
  private final XmlProjectionPlan plan;
  private final Expr document;
  private final @Nullable Expr[] rests;
  private final Expr generic;

  /**
   * @param document gives the document, once for each evaluation
   * @param rests the rest of each route, in the place after the tuple where its rows are
   * @param generic the whole expression, in the same place reading the document
   */
  XmlProjectionExpr(final XmlProjectionReader reader, final XmlProjectionPlan plan, final Expr document,
      final @Nullable Expr[] rests, final Expr generic) {
    this.reader = reader;
    this.plan = plan;
    this.document = document;
    this.rests = rests;
    this.generic = generic;
  }

  @Override
  public @Nullable Sequence evaluate(final QueryContext context, final Tuple tuple) {
    final Sequence read = document.evaluate(context, tuple);
    final XmlProjectionReader.Answer answer = reader.answer(context, read, plan);
    if (answer == null) {
      return generic.evaluate(context, tuple.concat(read));
    }
    final Expr rest = rests[answer.route()];
    return rest == null
        ? answer.rows()
        : rest.evaluate(context, tuple.concat(answer.rows()));
  }

  @Override
  public @Nullable Item evaluateToItem(final QueryContext context, final Tuple tuple) {
    return ExprUtil.asItem(evaluate(context, tuple));
  }

  @Override
  public boolean isUpdating() {
    return generic.isUpdating();
  }

  @Override
  public boolean isVacuous() {
    return generic.isVacuous();
  }
}
