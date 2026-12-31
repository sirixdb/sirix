package io.sirix.query.compiler.optimizer.walker.json;

import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.Bits;
import io.brackit.query.compiler.XQ;
import io.brackit.query.jdm.Type;
import io.sirix.index.IndexDef;
import io.sirix.index.Indexes;
import io.sirix.index.SearchMode;
import io.sirix.query.compiler.optimizer.stats.CostProperties;
import io.sirix.query.json.JsonDBStore;
import org.jspecify.annotations.Nullable;

import java.util.Optional;

import static java.util.Objects.requireNonNull;

/** Answers a filter that compares a field of each item with literals from a CAS index. */
public final class JsonCASStep extends AbstractJsonPathWalker {

  private static final QNm ARRAY_VALUES = new QNm(Bits.BIT_NSURI, Bits.BIT_PREFIX, "array-values");

  /** The type of the literals of the filter that is being rewritten. */
  private @Nullable Type literalType;

  public JsonCASStep(final JsonDBStore jsonDBStore) {
    super(jsonDBStore);
  }

  /**
   * One comparison of a field with a literal.
   *
   * @param steps the steps from the context item to the field
   * @param mode the operator
   * @param isValue whether it is a value comparison, which refuses more than one value for an item
   * @param literal the other side
   */
  private record Comparison(JsonSteps steps, SearchMode mode, boolean isValue, Atomic literal) {
    boolean isLowerBound() {
      return mode == SearchMode.GREATER || mode == SearchMode.GREATER_OR_EQUAL;
    }

    boolean isUpperBound() {
      return mode == SearchMode.LOWER || mode == SearchMode.LOWER_OR_EQUAL;
    }
  }

  @Override
  protected AST visit(final AST node) {
    if (node.getType() != XQ.FilterExpr || node.getChildCount() != 2 || node.getChild(1).getType() != XQ.Predicate
        || node.getChild(1).getChildCount() != 1 || CostProperties.isIndexGateClosed(node) || isBelowIndex(node)) {
      return node;
    }
    final Source items = itemsOf(node.getChild(0));
    if (items == null || !items.isDocument()) {
      return node;
    }
    final AST test = node.getChild(1).getChild(0);
    if (test.getType() != XQ.AndExpr) {
      final Comparison comparison = comparisonOf(test);
      return comparison == null
          ? node
          : lookup(node, items, comparison, null);
    }
    final Comparison lower = comparisonOf(test.getChild(0));
    final Comparison upper = comparisonOf(test.getChild(1));
    if (lower == null || upper == null || !lower.isLowerBound() || !upper.isUpperBound()
        || !lower.steps().isSameAs(upper.steps()) || !areComparable(lower.literal().type(), upper.literal().type())
        || (lower.steps().selectsAllElements(0) && !(lower.isValue() && upper.isValue()))) {
      return node;
    }
    return lookup(node, items, lower, upper);
  }

  private static boolean areComparable(final Type lower, final Type upper) {
    return lower.equals(upper) || (lower.isNumeric() && upper.isNumeric());
  }

  private AST lookup(final AST node, final Source items, final Comparison comparison,
      final @Nullable Comparison upper) {
    literalType = (upper == null
        ? comparison
        : upper).literal().type();
    final AST index = rewrite(node, items, items.steps().then(comparison.steps()), false);
    if (index != node) {
      index.setProperty("itemSteps", items.steps().size());
      index.setProperty("atomic", comparison.literal());
      index.setProperty("comparator", comparison.mode());
      index.setProperty("onlyOneValue", comparison.isValue());
      if (upper != null) {
        index.setProperty("upperBoundAtomic", upper.literal());
        index.setProperty("upperBoundComparator", upper.mode());
      }
    }
    return index;
  }

  @Override
  Optional<IndexDef> findIndex(final Indexes indexes, final JsonSteps steps) {
    return indexes.findCASIndex(steps.path(), requireNonNull(literalType));
  }

  /**
   * The filtered items: a path expression with a name, or the values of one array by
   * {@code bit:array-values}. The elements of a root array belong to {@link JsonCASSourceStep}, which
   * keeps their order.
   */
  private static @Nullable Source itemsOf(final AST node) {
    if (node.getType() == XQ.FunctionCall && ARRAY_VALUES.equals(node.getValue()) && node.getChildCount() == 1) {
      final Source array = sourceOf(node.getChild(0));
      if (array == null || !array.steps().hasName() || array.steps().selectsAllElements(0)) {
        return null;
      }
      final var steps = new JsonSteps.Builder();
      steps.add(array.steps());
      steps.addPosition(JsonSteps.ALL);
      return new Source(array.origin(), steps.build());
    }
    final Source source = sourceOf(node);
    return source == null || !source.steps().hasName()
        ? null
        : source;
  }

  private static @Nullable Comparison comparisonOf(final AST node) {
    if (node.getType() != XQ.ComparisonExpr || node.getChildCount() != 3
        || !(node.getChild(2).getValue() instanceof Atomic literal)) {
      return null;
    }
    final SearchMode mode = modeOf(node.getChild(0).getType());
    // The scan does not order truth values as the index does.
    if (mode == null || (literal instanceof Bool && mode != SearchMode.EQUAL)
        || node.getChild(1).getType() != XQ.DerefExpr) {
      return null;
    }
    final Source field = sourceOf(node.getChild(1));
    return field == null || field.isDocument()
        ? null
        : new Comparison(field.steps(), mode, isValueComparison(node.getChild(0).getType()), literal);
  }

  private static @Nullable SearchMode modeOf(final int operator) {
    return switch (operator) {
      case XQ.ValueCompEQ, XQ.GeneralCompEQ -> SearchMode.EQUAL;
      case XQ.ValueCompLT, XQ.GeneralCompLT -> SearchMode.LOWER;
      case XQ.ValueCompLE, XQ.GeneralCompLE -> SearchMode.LOWER_OR_EQUAL;
      case XQ.ValueCompGT, XQ.GeneralCompGT -> SearchMode.GREATER;
      case XQ.ValueCompGE, XQ.GeneralCompGE -> SearchMode.GREATER_OR_EQUAL;
      default -> null;
    };
  }

  private static boolean isValueComparison(final int operator) {
    return switch (operator) {
      case XQ.ValueCompEQ, XQ.ValueCompLT, XQ.ValueCompLE, XQ.ValueCompGT, XQ.ValueCompGE -> true;
      default -> false;
    };
  }
}
