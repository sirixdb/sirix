package io.sirix.query.compiler.optimizer.walker.json;

import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import io.sirix.api.ResourceSession;
import io.sirix.query.ImplicitRevisionResolver;
import org.jspecify.annotations.Nullable;

public record RevisionData(String databaseName, String resourceName, int revision, @Nullable AST operand,
    boolean byInstant) {
  static int revisionOf(final @Nullable AST operand) {
    return operand != null && operand.getValue() instanceof Int32 integer ? integer.intValue() : -1;
  }

  boolean hasUnresolvedRevision() {
    return byInstant || operand != null && !(operand.getValue() instanceof Int32);
  }

  /**
   * QRY-801: the revision whose metadata the optimizer inspects to plan this source.
   *
   * <p>
   * A selection that names no revision reads the store's implicit revision, so the plan is built
   * against that one. An explicit revision or instant that only resolves at runtime is planned
   * against the resource's physical head: the resolver answers for implicit selections alone and
   * must neither be consulted nor record a pin here, and a route whose index is absent in the
   * revision finally selected falls back to the generic pipeline at execution.
   * </p>
   */
  int probeRevision(final ImplicitRevisionResolver resolver, final ResourceSession<?, ?> session) {
    if (hasUnresolvedRevision()) {
      return session.getMostRecentRevisionNumber();
    }
    return revision == -1
        ? resolver.revision(databaseName, resourceName, session)
        : revision;
  }

  /** Only repeatable operands may be evaluated again when a historical index is unavailable. */
  static boolean isStableOperand(final AST node) {
    if (node.getType() == XQ.VariableRef || node.getType() == XQ.ContextItemExpr) {
      return true;
    }
    if (node.getChildCount() == 0 && node.getValue() instanceof Atomic && node.getType() != XQ.FunctionCall) {
      return true;
    }
    if (node.getType() == XQ.FunctionCall) {
      if (!(node.getValue() instanceof QNm name)
          || !"http://www.w3.org/2001/XMLSchema".equals(name.getNamespaceURI())) {
        return false;
      }
    } else if (node.getType() != XQ.DerefExpr && node.getType() != XQ.SequenceExpr) {
      return false;
    }
    for (int i = 0; i < node.getChildCount(); i++) {
      if (!isStableOperand(node.getChild(i))) {
        return false;
      }
    }
    return true;
  }

  void bind(final AST index, final AST fallback) {
    index.setProperty("revisionByInstant", byInstant);
    index.addChild(operand == null
        ? new AST(XQ.Int, new Int32(revision))
        : operand.copyTree());
    index.addChild(fallback.copyTree());
  }
}
