/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.compiler.expression;

import io.brackit.query.ErrorCode;
import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.Tuple;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Bool;
import io.brackit.query.expr.VCmpExpr;
import io.brackit.query.jdm.Expr;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.Cmp;
import org.jspecify.annotations.Nullable;

/**
 * {@code ne} and {@code !=} (QRY-208): a text and a number, or a text and a truth value, do not
 * compare, so they are an error like under every other operator. The library answers that they
 * differ.
 */
public final class TextComparisonExpr extends VCmpExpr {

  private final boolean general;

  /**
   * @param general whether the operator is {@code !=}, which compares sequences
   */
  public TextComparisonExpr(final Expr left, final Expr right, final boolean general) {
    super(Cmp.ne, left, right);
    this.general = general;
  }

  @Override
  public @Nullable Item evaluateToItem(final QueryContext ctx, final Tuple tuple) {
    if (!general) {
      final Item left = leftExpr.evaluateToItem(ctx, tuple);
      final Item right = rightExpr.evaluateToItem(ctx, tuple);
      return left == null || right == null
          ? null
          : differ(ctx, left, right, false);
    }
    final Sequence left = leftExpr.evaluate(ctx, tuple);
    final Sequence right = rightExpr.evaluate(ctx, tuple);
    if (left instanceof Item leftItem && right instanceof Item rightItem) {
      return differ(ctx, leftItem, rightItem, true);
    }
    return left != null && right != null && anyDiffer(ctx, left, right)
        ? Bool.TRUE
        : Bool.FALSE;
  }

  private static boolean anyDiffer(final QueryContext ctx, final Sequence left, final Sequence right) {
    final Iter leftItems = left.iterate();
    try {
      for (Item leftItem = leftItems.next(); leftItem != null; leftItem = leftItems.next()) {
        final Iter rightItems = right.iterate();
        try {
          for (Item rightItem = rightItems.next(); rightItem != null; rightItem = rightItems.next()) {
            if (differ(ctx, leftItem, rightItem, true) == Bool.TRUE) {
              return true;
            }
          }
        } finally {
          rightItems.close();
        }
      }
      return false;
    } finally {
      leftItems.close();
    }
  }

  private static Bool differ(final QueryContext ctx, final Item leftItem, final Item rightItem, final boolean general) {
    final Atomic left = leftItem.atomize();
    final Atomic right = rightItem.atomize();
    final Type leftType = left.type();
    final Type rightType = right.type();
    if (leftType.instanceOf(Type.STR)
        ? isNumberOrTruthValue(rightType)
        : rightType.instanceOf(Type.STR) && isNumberOrTruthValue(leftType)) {
      throw new QueryException(ErrorCode.ERR_TYPE_INAPPROPRIATE_TYPE, "Cannot compare '%s' with '%s'", leftType,
          rightType);
    }
    return (general
        ? Cmp.ne.gCmp(ctx, left, right)
        : Cmp.ne.vCmp(ctx, left, right))
            ? Bool.TRUE
            : Bool.FALSE;
  }

  private static boolean isNumberOrTruthValue(final Type type) {
    return type.isNumeric() || type.instanceOf(Type.BOOL);
  }
}
