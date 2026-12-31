/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.compiler.optimizer.PredicateNode;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;

/**
 * The order in which the interpreter evaluates the conditions of a {@code where} clause, and what
 * it evaluates on a record that lacks one field (QRY-208). A condition can raise an error, so a
 * route that visits only the records holding one field has to know which conditions the interpreter
 * still evaluates on the others.
 */
final class WhereOrder {

  /** Costs of {@code CheapFirstConjunctStage} for the shapes a predicate tree can hold. */
  private static final int COMPARISON = 0;
  private static final int CALL = 20;
  private static final int PIPELINE = 30;

  /** What a condition answers on a record that lacks one field. */
  private enum Answer {
    FALSE, TRUE, OPEN
  }

  private WhereOrder() {}

  /**
   * The same predicate with its conjunctions flat and, if {@code cheapFirst}, in the order the
   * optimizer gives them.
   */
  static PredicateNode ofInterpreter(final PredicateNode predicate, final boolean cheapFirst) {
    return switch (predicate) {
      case PredicateNode.And and -> conjunction(and, cheapFirst);
      case PredicateNode.Or or -> {
        final List<PredicateNode> branches = new ArrayList<>(or.children().size());
        for (final PredicateNode branch : or.children()) {
          branches.add(ofInterpreter(branch, cheapFirst));
        }
        yield new PredicateNode.Or(branches);
      }
      case PredicateNode.Not not -> new PredicateNode.Not(ofInterpreter(not.child(), cheapFirst));
      default -> predicate;
    };
  }

  private static PredicateNode conjunction(final PredicateNode.And and, final boolean cheapFirst) {
    final List<PredicateNode> terms = new ArrayList<>(and.children().size());
    flatten(and, terms);
    terms.replaceAll(term -> ofInterpreter(term, cheapFirst));
    if (cheapFirst) {
      terms.sort((left, right) -> Integer.compare(cost(left), cost(right))); // stable
    }
    return new PredicateNode.And(terms);
  }

  private static void flatten(final PredicateNode node, final List<PredicateNode> terms) {
    if (node instanceof PredicateNode.And and) {
      for (final PredicateNode child : and.children()) {
        flatten(child, terms);
      }
    } else {
      terms.add(node);
    }
  }

  private static int cost(final PredicateNode node) {
    return switch (node) {
      case PredicateNode.ArrayContains ignored -> PIPELINE;
      case PredicateNode.StrContains ignored -> CALL;
      case PredicateNode.Not not -> Math.max(CALL, cost(not.child()));
      case PredicateNode.And and -> maxCost(and.children());
      case PredicateNode.Or or -> maxCost(or.children());
      default -> COMPARISON;
    };
  }

  private static int maxCost(final List<PredicateNode> nodes) {
    int max = COMPARISON;
    for (final PredicateNode node : nodes) {
      max = Math.max(max, cost(node));
    }
    return max;
  }

  /**
   * The conditions the interpreter evaluates on some record that lacks {@code field}, other than the
   * ones over {@code field}, which are false there.
   *
   * @param field the missing field, or {@code null} for a record that lacks none in particular
   */
  static List<PredicateNode> evaluatedWithout(final PredicateNode predicate, final @Nullable String field) {
    final List<PredicateNode> evaluated = new ArrayList<>(4);
    answer(predicate, field, evaluated);
    return evaluated;
  }

  /** Whether {@code predicate} is false on every record that lacks {@code field}. */
  static boolean requires(final PredicateNode predicate, final String field) {
    return answer(predicate, field, new ArrayList<>(4)) == Answer.FALSE;
  }

  /**
   * The field to scan: one that every match holds, {@code preferred} unless another one leaves fewer
   * conditions to prove on the records that are not visited.
   */
  static String scannedField(final PredicateNode predicate, final String preferred, final Iterable<String> fields) {
    String best = preferred;
    int fewest = evaluatedWithout(predicate, preferred).size();
    for (final String field : fields) {
      if (fewest == 0) {
        break;
      }
      if (requires(predicate, field)) {
        final int open = evaluatedWithout(predicate, field).size();
        if (open < fewest) {
          best = field;
          fewest = open;
        }
      }
    }
    return best;
  }

  private static Answer answer(final PredicateNode node, final @Nullable String missing,
      final List<PredicateNode> evaluated) {
    return switch (node) {
      case PredicateNode.AlwaysTrue ignored -> Answer.TRUE;
      case PredicateNode.AlwaysFalse ignored -> Answer.FALSE;
      case PredicateNode.Not not -> switch (answer(not.child(), missing, evaluated)) {
        case TRUE -> Answer.FALSE;
        case FALSE -> Answer.TRUE;
        case OPEN -> Answer.OPEN;
      };
      case PredicateNode.And and -> junction(and.children(), Answer.FALSE, Answer.TRUE, missing, evaluated);
      case PredicateNode.Or or -> junction(or.children(), Answer.TRUE, Answer.FALSE, missing, evaluated);
      default -> {
        if (fieldOf(node).equals(missing)) {
          yield Answer.FALSE;
        }
        evaluated.add(node);
        yield Answer.OPEN;
      }
    };
  }

  /**
   * {@code ending} decides the junction and ends its evaluation; without it and an open one it is
   * {@code neutral}.
   */
  private static Answer junction(final List<PredicateNode> children, final Answer ending, final Answer neutral,
      final @Nullable String missing, final List<PredicateNode> evaluated) {
    Answer result = neutral;
    for (final PredicateNode child : children) {
      final Answer answer = answer(child, missing, evaluated);
      if (answer == ending) {
        return ending;
      }
      if (answer == Answer.OPEN) {
        result = Answer.OPEN;
      }
    }
    return result;
  }

  /** The field one condition reads. */
  static String fieldOf(final PredicateNode condition) {
    return switch (condition) {
      case PredicateNode.NumCmp node -> node.field();
      case PredicateNode.FpCmp node -> node.field();
      case PredicateNode.DecCmp node -> node.field();
      case PredicateNode.StrEq node -> node.field();
      case PredicateNode.StrNe node -> node.field();
      case PredicateNode.StrCmp node -> node.field();
      case PredicateNode.StrContains node -> node.field();
      case PredicateNode.ArrayContains node -> node.field();
      case PredicateNode.BoolRef node -> node.field();
      default -> throw new IllegalArgumentException("not a condition over one field: " + condition);
    };
  }
}
