package io.sirix.query.compiler.optimizer.walker.json;

import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import io.sirix.index.IndexDef;
import io.sirix.index.Indexes;
import io.sirix.query.json.JsonDBStore;

import java.util.Optional;

/** Answers a path expression from a PATH index. */
public final class JsonPathStep extends AbstractJsonPathWalker {

  public JsonPathStep(final JsonDBStore jsonDBStore) {
    super(jsonDBStore);
  }

  JsonPathStep(final JsonDBStore jsonDBStore, final int minimumNodes) {
    super(jsonDBStore, minimumNodes);
  }

  @Override
  protected AST visit(final AST node) {
    return node.getType() == XQ.DerefExpr || node.getType() == XQ.ArrayAccess
        ? rewritePath(node)
        : node;
  }

  @Override
  Optional<IndexDef> findIndex(final Indexes indexes, final JsonSteps steps) {
    return indexes.findPathIndex(steps.path());
  }
}
