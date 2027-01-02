package io.sirix.query.compiler.optimizer.walker.json;

import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import io.brackit.query.compiler.optimizer.walker.Walker;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.util.Cfg;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexType;
import io.sirix.index.Indexes;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.node.NodeKind;
import io.sirix.query.compiler.XQExt;
import io.sirix.query.compiler.optimizer.stats.CostProperties;
import io.sirix.query.compiler.optimizer.stats.DocumentNodeCount;
import io.sirix.query.function.jn.io.DocByPointInTime;
import io.sirix.query.json.JsonDBStore;
import org.jspecify.annotations.Nullable;

import java.util.Optional;

/**
 * Replaces a path expression over a stored document, or a filter over one, by an index lookup
 * (QRY-940). What cannot be read exactly as steps from the document keeps its ordinary evaluation.
 */
abstract class AbstractJsonPathWalker extends Walker {

  /** A document with fewer nodes below its document node keeps its scan (QRY-940). */
  static final int MIN_NODE_NUMBER = Cfg.asInt("org.sirix.xquery.optimize.min.node.number", 0);

  private static final QNm DOC = new QNm(JSONFun.JSON_NSURI, JSONFun.JSON_PREFIX, "doc");

  private final JsonDBStore jsonDBStore;

  /** A document with fewer nodes keeps its scan. */
  private final int minimumNodes;

  AbstractJsonPathWalker(final JsonDBStore jsonDBStore) {
    this(jsonDBStore, MIN_NODE_NUMBER);
  }

  AbstractJsonPathWalker(final JsonDBStore jsonDBStore, final int minimumNodes) {
    this.jsonDBStore = jsonDBStore;
    this.minimumNodes = minimumNodes;
  }

  /** The steps of an expression and the document or the context item they start from. */
  record Source(AST origin, JsonSteps steps) {
    boolean isDocument() {
      return origin.getType() == XQ.FunctionCall;
    }
  }

  /** @return the index that holds the nodes of {@code steps} */
  abstract Optional<IndexDef> findIndex(Indexes indexes, JsonSteps steps);

  /** @return whether an index lookup already contains {@code node}, for instance as its fallback */
  static boolean isBelowIndex(final AST node) {
    for (AST parent = node.getParent(); parent != null; parent = parent.getParent()) {
      if (parent.getType() == XQExt.IndexExpr) {
        return true;
      }
    }
    return false;
  }

  /**
   * Whether an update changes what {@code node} selects (QRY-941). Its last step is then no value but
   * a place: the compiler takes the record or array and the member or position out of the expression.
   */
  private static boolean isUpdatedPlace(final AST node) {
    final AST parent = node.getParent();
    return parent != null && node.getChildIndex() == 0 && switch (parent.getType()) {
      case XQ.DeleteJsonExpr, XQ.RenameJsonExpr, XQ.ReplaceJsonExpr -> true;
      default -> false;
    };
  }

  /** Replaces the path expression {@code node} by a lookup of its steps, or returns it unchanged. */
  final AST rewritePath(final AST node) {
    if (isUpdatedPlace(node) || CostProperties.isIndexGateClosed(node) || isBelowIndex(node)) {
      return node;
    }
    final Source source = sourceOf(node);
    return source == null || !source.isDocument()
        ? node
        : rewrite(node, source, source.steps(), true);
  }

  /**
   * Replaces {@code node} by a lookup in the index of {@code indexedSteps}.
   *
   * @param node the expression that the lookup answers
   * @param source the document and the steps to the items of the answer
   * @param indexedSteps the steps to the indexed nodes
   * @param isPath whether {@code node} is empty if no node has the last name of the steps
   * @return the replacement, or {@code node} if it keeps its evaluation
   */
  final AST rewrite(final AST node, final Source source, final JsonSteps indexedSteps, final boolean isPath) {
    if (!isWorthAnIndex(indexedSteps)) {
      return node;
    }
    final AST document = source.origin();
    final AST operand = document.getChildCount() == 3
        ? document.getChild(2)
        : null;
    final RevisionData revisionData =
        new RevisionData(document.getChild(0).getStringValue(), document.getChild(1).getStringValue(),
            RevisionData.revisionOf(operand), operand, DocByPointInTime.OPEN.equals(document.getValue()));

    // BORROW the collection and session, never close them: lookup() returns the store's CACHED
    // collection (whose close() closes the WHOLE database) and beginResourceSession() may return
    // the cached open session shared with concurrent evaluations. Only the transactions opened
    // below are owned by this compile step; the store/database close their own objects.
    final var jsonCollection = jsonDBStore.lookup(revisionData.databaseName());
    if (jsonCollection == null) {
      return node;
    }
    final JsonResourceSession session = jsonCollection.getDatabase().beginResourceSession(revisionData.resourceName());
    final int revision = revisionData.probeRevision(jsonDBStore.implicitRevisions(), session);
    if (isSmallerThan(minimumNodes, session, revision)) {
      return node;
    }
    final Optional<IndexDef> definition = findIndex(session.getRtxIndexController(revision).getIndexes(), indexedSteps);
    if (definition.isPresent()) {
      final AST index = new AST(XQExt.IndexExpr, XQExt.toName(XQExt.IndexExpr));
      index.setProperty("indexType", definition.get().getType());
      index.setProperty("indexDef", definition.get());
      index.setProperty("databaseName", revisionData.databaseName());
      index.setProperty("resourceName", revisionData.resourceName());
      index.setProperty("revision", revisionData.revision());
      index.setProperty("steps", indexedSteps);
      revisionData.bind(index, node);
      node.getParent().replaceChild(node.getChildIndex(), index);
      return index;
    }
    // A name that no path of the document has selects nothing. A revision that is known only when the
    // query runs may have other names, and a position outside of its array is an error.
    if (isPath && operand == null && !indexedSteps.hasNegativePosition()
        && isLastStepUnknown(session, revision, indexedSteps)) {
      final AST empty = new AST(XQ.EmptySequenceType);
      node.getParent().replaceChild(node.getChildIndex(), empty);
      return empty;
    }
    return node;
  }

  /** Whether the document has fewer nodes than {@code minimum}; none has fewer than 0. */
  static boolean isSmallerThan(final int minimum, final JsonResourceSession session, final int revision) {
    if (minimum <= 0) {
      return false;
    }
    try (final var rtx = session.beginNodeReadOnlyTrx(revision)) {
      return DocumentNodeCount.estimate(rtx) < minimum;
    }
  }

  /** One name, or the elements of the root array, are as near from the document as from an index. */
  private static boolean isWorthAnIndex(final JsonSteps steps) {
    int names = 0;
    for (int step = 0; step < steps.size(); step++) {
      if (steps.isName(step)) {
        names++;
      }
    }
    return names > 1 || (names == 1 && !steps.isName(0));
  }

  private static boolean isLastStepUnknown(final JsonResourceSession session, final int revision,
      final JsonSteps steps) {
    if (!session.getResourceConfig().withPathSummary) {
      return false;
    }
    final int last = steps.size() - 1;
    try (final PathSummaryReader summary = session.openPathSummary(revision)) {
      return steps.isName(last)
          ? summary.match(steps.name(last), 0).isEmpty()
          : summary.match(new QNm("__array__"), 0, NodeKind.ARRAY).isEmpty();
    }
  }

  /** @return the source of {@code node}, or null if it is more than a chain of steps */
  static @Nullable Source sourceOf(final AST node) {
    final var steps = new JsonSteps.Builder();
    final AST origin = collectSteps(node, steps);
    return origin == null
        ? null
        : new Source(origin, steps.build());
  }

  private static @Nullable AST collectSteps(final AST node, final JsonSteps.Builder steps) {
    switch (node.getType()) {
      case XQ.DerefExpr -> {
        final AST origin = node.getChildCount() == 2
            ? collectSteps(node.getChild(0), steps)
            : null;
        if (origin == null) {
          return null;
        }
        final AST name = node.getChild(1);
        if (name.getType() != XQ.QNm && name.getType() != XQ.Str) {
          return null;
        }
        steps.addName(new QNm(name.getStringValue()));
        return origin;
      }
      case XQ.ArrayAccess -> {
        final AST origin = node.getChildCount() == 2
            ? collectSteps(node.getChild(0), steps)
            : null;
        if (origin == null) {
          return null;
        }
        final AST position = node.getChild(1);
        if (position.getType() == XQ.SequenceExpr && position.getChildCount() == 0) {
          steps.addPosition(JsonSteps.ALL);
        } else if (position.getValue() instanceof Int32 literal && literal.intValue() != JsonSteps.ALL) {
          steps.addPosition(literal.intValue());
        } else {
          return null;
        }
        return origin;
      }
      case XQ.VariableRef -> {
        final AST value = valueOfLet(node);
        return value == null
            ? null
            : collectSteps(value, steps);
      }
      case XQ.FunctionCall -> {
        return isDocument(node)
            ? node
            : null;
      }
      case XQ.ContextItemExpr -> {
        return node;
      }
      default -> {
        return null;
      }
    }
  }

  private static boolean isDocument(final AST node) {
    return (DOC.equals(node.getValue()) || DocByPointInTime.OPEN.equals(node.getValue())) && node.getChildCount() >= 2
        && node.getChildCount() <= 3 && node.getChild(0).getValue() instanceof Str
        && node.getChild(1).getValue() instanceof Str
        && (node.getChildCount() == 2 || RevisionData.isStableOperand(node.getChild(2)));
  }

  /**
   * The compiler gives every variable its own name, so the nearest binding of the name is the one.
   */
  private static @Nullable AST valueOfLet(final AST reference) {
    for (AST node = reference.getParent(); node != null; node = node.getParent()) {
      if (node.getType() == XQ.GroupBy) {
        // Behind a grouping, the variable holds its values for all tuples of the group.
        return null;
      }
      if (node.getType() == XQ.LetBind && node.getChild(0).getChildCount() == 1
          && reference.getValue().equals(node.getChild(0).getChild(0).getValue())) {
        return node.getChild(1);
      }
    }
    return null;
  }
}
