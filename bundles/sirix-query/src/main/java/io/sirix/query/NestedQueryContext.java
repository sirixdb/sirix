package io.sirix.query;

import io.brackit.query.BrackitQueryContext;
import io.brackit.query.QueryContext;
import io.brackit.query.QueryExecution;
import io.brackit.query.update.op.UpdateOp;
import org.jspecify.annotations.Nullable;

/**
 * The context of a query that another query evaluates: it has the stores of the calling query, its
 * updates are updates of that query, and what it reads that query has read.
 */
public final class NestedQueryContext extends BrackitQueryContext {

  private final QueryContext caller;

  /**
   * @param caller the context of the query that evaluates another one
   */
  public NestedQueryContext(final QueryContext caller) {
    super(caller.getNodeStore(), caller.getJsonItemStore());
    this.caller = caller;
    final SirixQueryContext root = rootOf(caller);
    if (root == caller) {
      root.evaluationRecord().enter(QueryExecution.current());
    }
  }

  /** The Sirix context a query runs in, through every nested evaluation, if it runs in one. */
  static @Nullable SirixQueryContext rootOf(final QueryContext context) {
    QueryContext root = context;
    while (root instanceof NestedQueryContext nested) {
      root = nested.caller;
    }
    return root instanceof SirixQueryContext sirix
        ? sirix
        : null;
  }

  @Override
  public void addPendingUpdate(final UpdateOp operation) {
    caller.addPendingUpdate(operation);
  }

  @Override
  public void applyUpdates() {
    if (!(caller instanceof SirixQueryContext sirix) || !sirix.areEvaluationUpdatesDeferred()) {
      caller.applyUpdates();
    }
  }
}
