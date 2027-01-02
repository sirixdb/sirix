package io.sirix.query.compiler.optimizer.walker.json;

import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import io.sirix.index.IndexDef;
import io.sirix.index.Indexes;
import io.sirix.query.json.JsonDBStore;

import java.util.Optional;

/** Answers a path expression that ends in a member name from a NAME index. */
public final class JsonObjectKeyNameStep extends AbstractJsonPathWalker {

  public JsonObjectKeyNameStep(final JsonDBStore jsonDBStore) {
    super(jsonDBStore);
  }

  @Override
  protected AST visit(final AST node) {
    return node.getType() == XQ.DerefExpr
        ? rewritePath(node)
        : node;
  }

  @Override
  Optional<IndexDef> findIndex(final Indexes indexes, final JsonSteps steps) {
    return indexes.findNameIndex(steps.name(steps.size() - 1));
  }
}
