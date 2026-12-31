package io.sirix.query.function;

import io.brackit.query.BrackitQueryContext;
import io.brackit.query.Query;
import io.brackit.query.QueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.function.bit.BitFun;
import io.brackit.query.function.bit.Eval;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.module.StaticContext;

/**
 * {@code bit:eval} over both stores of the query that calls it. Brackit's own function compiles
 * with a module resolver that opens every location, and evaluates over a JSON store that opens
 * every name it is asked for as a file or URL; neither asks the request's policy (REST-226).
 */
final class EvalQuery extends Eval {

  @Override
  public Sequence execute(final StaticContext context, final QueryContext query, final Sequence[] arguments) {
    try {
      final String text = arguments[0] == null
          ? ""
          : ((Atomic) arguments[0]).stringValue();
      return new Query(new CompileChain(new ServerFileModuleResolver()), text).execute(
          new BrackitQueryContext(query.getNodeStore(), query.getJsonItemStore()));
    } catch (final Exception failure) {
      throw new QueryException(failure, BitFun.BIT_EVAL_INT_ERROR, failure.getMessage());
    }
  }
}
