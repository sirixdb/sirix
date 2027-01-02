package io.sirix.query.compiler.optimizer;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The part of a query after its grouping, over one row for each group: {@code k0, k1, ...} are the
 * texts of the keys, {@code a0, a1, ...} the aggregates. Whatever else reads the records of a group
 * ends the translation.
 */
final class XmlGroupRows extends XmlRowTranslation {

  private static final Set<String> AGGREGATES = Set.of("count", "sum", "avg", "min", "max");

  private record Aggregate(QNm function, @Nullable String column) {
  }

  private final XmlRowTranslation before;
  private final QNm group;
  private final List<AST> keys = new ArrayList<>();
  private final List<Aggregate> aggregates = new ArrayList<>();

  XmlGroupRows(final XmlRowTranslation before, final QNm group) {
    super(before);
    this.before = before;
    this.group = group;
  }

  @Override
  Map<String, Integer> uses() {
    return before.uses();
  }

  void key(final AST variable) {
    final String column = fieldOf(variable);
    if (column == null) {
      throw Unsupported.INSTANCE;
    }
    before.use(column, XmlProjectionPlan.TEXT);
    keys.add(variable);
  }

  /** A clause after the grouping, without the one after it. */
  AST clause(final AST clause) {
    if (clause.getType() == XQ.OrderBy) {
      return orderBy(clause);
    }
    final AST copy = clause.copy();
    if (clause.getType() == XQ.Selection) {
      copy.addChild(condition(clause.getChild(0)));
      return copy;
    }
    final Object variable = clause.getChild(0).getChild(0).getValue();
    if (keys.stream().anyMatch(key -> key.getValue().equals(variable)) || fieldOf(clause.getChild(1)) != null) {
      throw Unsupported.INSTANCE;
    }
    copy.addChild(clause.getChild(0).copyTree());
    copy.addChild(bound((QNm) variable, clause.getChild(1)));
    return copy;
  }

  @Override
  @Nullable
  AST replacement(final AST node, final int place) {
    if (node.getType() == XQ.VariableRef) {
      for (int key = 0; key < keys.size(); key++) {
        if (keys.get(key).getValue().equals(node.getValue())) {
          return inPlace(cell("k" + key), place);
        }
      }
    }
    if (node.getType() == XQ.FunctionCall && node.getChildCount() == 1 && node.getValue() instanceof QNm function
        && isBuiltIn(function) && AGGREGATES.contains(function.getLocalName())) {
      final AST argument = node.getChild(0);
      if (isRecord(argument) && "count".equals(function.getLocalName())) {
        return aggregate(function, null);
      }
      final String column = fieldOf(argument);
      if ("count".equals(function.getLocalName())) {
        throw Unsupported.INSTANCE; // the kernels count the rows of a group, not the values of a field
      }
      if (column != null && keys.stream().noneMatch(key -> key.getValue().equals(argument.getValue()))) {
        before.use(column, XmlProjectionPlan.WHOLE_NUMBER);
        return aggregate(function, column);
      }
    }
    if (fieldOf(node) != null) {
      throw Unsupported.INSTANCE; // the fields of all records of the group
    }
    return null;
  }

  private AST aggregate(final QNm function, final @Nullable String column) {
    final Aggregate aggregate = new Aggregate(function, column);
    int at = aggregates.indexOf(aggregate);
    if (at < 0) {
      at = aggregates.size();
      aggregates.add(aggregate);
    }
    return cell("a" + at);
  }

  private AST cell(final String name) {
    final AST cell = new AST(XQ.DerefExpr);
    cell.addChild(new AST(XQ.VariableRef, group));
    cell.addChild(new AST(XQ.QNm, new QNm(name)));
    return cell;
  }

  /** The {@code return} of the grouping that makes the rows. */
  AST canonicalResult() {
    if (aggregates.isEmpty()) {
      aggregates.add(new Aggregate(new QNm("count"), null));
    }
    final AST result = new AST(XQ.ObjectConstructor);
    for (int key = 0; key < keys.size(); key++) {
      result.addChild(entry("k" + key, keys.get(key).copyTree()));
    }
    for (int at = 0; at < aggregates.size(); at++) {
      final Aggregate aggregate = aggregates.get(at);
      final AST call = new AST(XQ.FunctionCall, aggregate.function);
      call.addChild(aggregate.column == null
          ? new AST(XQ.VariableRef, record())
          : deref(aggregate.column));
      result.addChild(entry("a" + at, call));
    }
    return result;
  }

  private static AST entry(final String name, final AST value) {
    final AST entry = new AST(XQ.KeyValueField);
    entry.addChild(new AST(XQ.Str, new Str(name)));
    entry.addChild(value);
    return entry;
  }
}
