package io.sirix.query.compiler.optimizer;

import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import io.brackit.query.module.Namespaces;
import io.brackit.query.util.path.Path;
import io.sirix.index.projection.XmlProjectionFields;
import org.jspecify.annotations.Nullable;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Turns expressions over the nodes of XML records into the same expressions over the rows of a
 * projection: {@code $r/@id} becomes {@code $r.@id}, the form that the detection for JSON reads.
 *
 * <p>
 * A node and the text in its cell are only the same where an expression takes the text, so each
 * place a field stands in says what it takes (QRY-912, item 4). Where an expression needs the node,
 * or is not known here, {@link Unsupported} ends the translation.
 */
class XmlRowTranslation {

  /**
   * The expression needs more than the rows have. Without a stack trace: it only ends the attempt.
   */
  static final class Unsupported extends RuntimeException {
    private static final long serialVersionUID = 1L;
    static final Unsupported INSTANCE = new Unsupported();

    private Unsupported() {
      super("the expression needs the nodes", null, false, false);
    }
  }

  /** The place takes the node itself. */
  static final int NODE = -1;
  /** The place asks whether there is anything. */
  static final int CONDITION = -2;

  private static final Set<String> NUMBER_FUNCTIONS =
      Set.of("sum", "avg", "min", "max", "number", "round", "abs", "floor", "ceiling");
  private static final Set<String> TEXT_FUNCTIONS = Set.of("data", "string", "concat", "contains", "starts-with",
      "ends-with", "substring", "substring-before", "substring-after", "string-length", "upper-case", "lower-case",
      "normalize-space", "matches", "replace", "tokenize", "distinct-values", "string-join", "translate", "compare");
  private static final Set<String> PRESENCE_FUNCTIONS = Set.of("count", "exists", "empty");

  private final QNm record;
  /** Variables bound to a field of the record: their nodes are not there, only their text. */
  private final Map<Object, String> fieldVariables = new HashMap<>();
  private final Map<String, Integer> uses = new LinkedHashMap<>();
  /** Whether a step without a start begins at the record, as in a predicate of the record's step. */
  private boolean atRecord;

  XmlRowTranslation(final QNm record) {
    this.record = record;
  }

  /** What is known so far, for the part of a query after its grouping. */
  XmlRowTranslation(final XmlRowTranslation before) {
    this(before.record);
    fieldVariables.putAll(before.fieldVariables);
  }

  final QNm record() {
    return record;
  }

  /** What the translated expressions ask of each column, in the order of their first use. */
  Map<String, Integer> uses() {
    return uses;
  }

  /** Note that a column is read, and what for. */
  void use(final String column, final int use) {
    uses.merge(column, use, (known, more) -> known | more);
  }

  /** A predicate of the record's own step. */
  AST predicate(final AST expression) {
    atRecord = true;
    try {
      return translate(expression, CONDITION);
    } finally {
      atRecord = false;
    }
  }

  AST condition(final AST expression) {
    return translate(expression, CONDITION);
  }

  /** An expression whose value goes to the place {@code place}. */
  AST result(final AST expression, final int place) {
    return translate(expression, place);
  }

  /** An {@code order by} without the clause after it. */
  AST orderBy(final AST clause) {
    final AST copy = clause.copy();
    for (int child = 0; child < clause.getChildCount() - 1; child++) {
      final AST spec = clause.getChild(child);
      if (spec.getType() != XQ.OrderBySpec) {
        throw Unsupported.INSTANCE;
      }
      final AST row = spec.copy();
      row.addChild(translate(spec.getChild(0), XmlProjectionPlan.TEXT));
      for (int modifier = 1; modifier < spec.getChildCount(); modifier++) {
        row.addChild(spec.getChild(modifier).copyTree());
      }
      copy.addChild(row);
    }
    return copy;
  }

  /**
   * The value of a {@code let}: a field becomes its text, and its variable is watched from here on.
   */
  AST bound(final QNm variable, final AST expression) {
    final String column = column(expression);
    if (column == null) {
      final AST value = translate(expression, NODE);
      fieldVariables.remove(variable); // from here on the name means this value
      return value;
    }
    fieldVariables.put(variable, column);
    return deref(column);
  }

  /**
   * Groups are made by the text. The variable stays bound to a node, so its uses are still watched.
   */
  void groupedBy(final Object variable) {
    final String column = fieldVariables.get(variable);
    if (column != null) {
      use(column, XmlProjectionPlan.TEXT);
    } else if (record.equals(variable)) {
      throw Unsupported.INSTANCE;
    }
  }

  /** The column of a path from the record or of a variable bound to one, or {@code null}. */
  @Nullable
  String fieldOf(final AST expression) {
    return expression.getType() == XQ.VariableRef
        ? fieldVariables.get(expression.getValue())
        : column(expression);
  }

  /** Whether an expression is the record itself. */
  final boolean isRecord(final AST expression) {
    return expression.getType() == XQ.VariableRef && record.equals(expression.getValue())
        || atRecord && expression.getType() == XQ.ContextItemExpr;
  }

  /** Do something where a step without a start begins at the record. */
  <T> T atRecord(final Supplier<T> work) {
    atRecord = true;
    try {
      return work.get();
    } finally {
      atRecord = false;
    }
  }

  /** The column that a path from the record names, or {@code null} for any other expression. */
  @Nullable
  String column(final AST expression) {
    final Path<QNm> path = new Path<>();
    final int from;
    if (expression.getType() == XQ.StepExpr && atRecord) {
      return step(path, expression)
          ? XmlProjectionFields.column(path)
          : null;
    }
    if (expression.getType() != XQ.PathExpr) {
      return null;
    }
    final AST start = expression.getChild(0);
    if (start.getType() == XQ.VariableRef && record.equals(start.getValue())
        || start.getType() == XQ.ContextItemExpr && atRecord) {
      from = 1;
    } else if (start.getType() == XQ.StepExpr && atRecord) {
      from = 0;
    } else {
      return null;
    }
    for (int step = from; step < expression.getChildCount(); step++) {
      if (!step(path, expression.getChild(step))) {
        return null;
      }
    }
    return path.getLength() == 0
        ? null
        : XmlProjectionFields.column(path);
  }

  /**
   * Add a step without predicates to a path; {@code false} when a projection path has no such step.
   */
  static boolean step(final Path<QNm> path, final AST step) {
    return step.getType() == XQ.StepExpr && step.getChildCount() == 2 && nameStep(path, step, false);
  }

  /** Add the axis and the name of a step, whatever its predicates. */
  static boolean nameStep(final Path<QNm> path, final AST step, final boolean below) {
    final AST test = step.getChild(1);
    if (test.getType() != XQ.NameTest || !(test.getChild(0).getValue() instanceof QNm name)
        || test.getChild(0).getType() != XQ.QNm) {
      return false;
    }
    switch (step.getChild(0).getChild(0).getType()) {
      case XQ.CHILD -> {
        if (below) {
          path.descendant(name);
        } else {
          path.child(name);
        }
      }
      case XQ.DESCENDANT -> path.descendant(name);
      case XQ.ATTRIBUTE -> {
        if (below) {
          return false;
        }
        path.attribute(name);
      }
      default -> {
        return false;
      }
    }
    return true;
  }

  AST deref(final String column) {
    final AST deref = new AST(XQ.DerefExpr);
    deref.addChild(new AST(XQ.VariableRef, record));
    deref.addChild(new AST(XQ.QNm, new QNm(column)));
    return deref;
  }

  /**
   * An expression that stands for something else here; {@code null} when it is translated as usual.
   */
  @Nullable
  AST replacement(final AST node, final int place) {
    return null;
  }

  final AST translate(final AST node, final int place) {
    final AST replacement = replacement(node, place);
    if (replacement != null) {
      return replacement;
    }
    final String column = column(node);
    if (column != null) {
      return field(deref(column), column, place);
    }
    if (!readsRecord(node)) {
      return node.copyTree();
    }
    return switch (node.getType()) {
      case XQ.VariableRef -> {
        final String bound = fieldVariables.get(node.getValue());
        if (bound == null) {
          throw Unsupported.INSTANCE; // the record itself
        }
        yield field(node.copyTree(), bound, place);
      }
      case XQ.ComparisonExpr -> comparison(node);
      case XQ.ArithmeticExpr -> children(node, 1, XmlProjectionPlan.NUMBER);
      case XQ.StringConcatExpr -> children(node, 0, XmlProjectionPlan.TEXT);
      case XQ.AndExpr, XQ.OrExpr -> children(node, 0, CONDITION);
      case XQ.IfExpr -> {
        final AST copy = node.copy();
        copy.addChild(translate(node.getChild(0), CONDITION));
        copy.addChild(translate(node.getChild(1), place));
        copy.addChild(translate(node.getChild(2), place));
        yield copy;
      }
      case XQ.ParenthesizedExpr, XQ.SequenceExpr -> children(node, 0, place);
      case XQ.FunctionCall -> call(node);
      case XQ.DirElementConstructor, XQ.CompElementConstructor, XQ.ContentSequence, XQ.EnclosedExpr,
          XQ.ObjectConstructor, XQ.KeyValueField, XQ.ArrayConstructor, XQ.SequenceField ->
        children(node, 0, place);
      case XQ.DirAttributeConstructor, XQ.CompAttributeConstructor, XQ.CompTextConstructor ->
        children(node, 0, XmlProjectionPlan.TEXT);
      default -> throw Unsupported.INSTANCE;
    };
  }

  private AST field(final AST value, final String column, final int place) {
    use(column, Math.max(place, 0));
    return inPlace(value, place);
  }

  /** The text of a node where the node stood. */
  static AST inPlace(final AST value, final int place) {
    if (place == NODE) {
      throw Unsupported.INSTANCE;
    }
    if (place == CONDITION) {
      // The node is true when it is there; its text would be false when it is empty.
      final AST exists = new AST(XQ.FunctionCall, new QNm(Namespaces.FN_NSURI, Namespaces.FN_PREFIX, "exists"));
      exists.addChild(value);
      return exists;
    }
    return value;
  }

  private AST children(final AST node, final int from, final int place) {
    final AST copy = node.copy();
    for (int child = 0; child < node.getChildCount(); child++) {
      copy.addChild(child < from
          ? node.getChild(child).copyTree()
          : translate(node.getChild(child), place));
    }
    return copy;
  }

  private AST comparison(final AST node) {
    final int operator = node.getChild(0).getType();
    final boolean general = operator >= XQ.GeneralCompEQ && operator <= XQ.GeneralCompGE;
    final boolean value = operator >= XQ.ValueCompEQ && operator <= XQ.ValueCompGE;
    if (!general && !value) {
      throw Unsupported.INSTANCE; // node comparison
    }
    final boolean number = general && (isNumber(node.getChild(1)) || isNumber(node.getChild(2)));
    return children(node, 1, number
        ? XmlProjectionPlan.NUMBER
        : XmlProjectionPlan.TEXT);
  }

  /** A numeric literal, also with the sign that the parser makes a multiplication by -1. */
  static boolean isNumber(final AST node) {
    final int type = node.getType();
    return type == XQ.Int || type == XQ.Dec || type == XQ.Dbl
        || type == XQ.ArithmeticExpr && node.getChildCount() == 3 && node.getChild(0).getType() == XQ.MultiplyOp
            && node.getChild(1).getType() == XQ.Int && node.getChild(2).getType() != XQ.ArithmeticExpr
            && isNumber(node.getChild(2));
  }

  /** What a built-in function takes from its first argument; {@link #NODE} when that is not known. */
  static int placeOf(final QNm name, final int arguments) {
    final String function = name.getLocalName();
    if (!isBuiltIn(name) || arguments == 0) {
      return NODE;
    }
    if (arguments == 1 && ("not".equals(function) || "boolean".equals(function))) {
      return CONDITION;
    }
    if (arguments == 1 && NUMBER_FUNCTIONS.contains(function)) {
      return XmlProjectionPlan.NUMBER;
    }
    if (TEXT_FUNCTIONS.contains(function)) {
      return XmlProjectionPlan.TEXT;
    }
    return arguments == 1 && PRESENCE_FUNCTIONS.contains(function)
        ? 0
        : NODE;
  }

  private AST call(final AST node) {
    if (!(node.getValue() instanceof QNm name)) {
      throw Unsupported.INSTANCE;
    }
    if (isConstructor(name)) {
      return children(node, 0, "double".equals(name.getLocalName())
          ? XmlProjectionPlan.NUMBER
          : XmlProjectionPlan.TEXT);
    }
    final int place = placeOf(name, node.getChildCount());
    if (place == NODE) {
      throw Unsupported.INSTANCE;
    }
    if (place == 0 && isRecord(node.getChild(0))) {
      return node.copyTree();
    }
    return children(node, 0, place);
  }

  static boolean isConstructor(final QNm name) {
    return Namespaces.XS_NSURI.equals(name.getNamespaceURI());
  }

  static boolean isBuiltIn(final QNm name) {
    final String uri = name.getNamespaceURI();
    return uri == null || uri.isEmpty() || Namespaces.FN_NSURI.equals(uri) || Namespaces.DEFAULT_FN_NSURI.equals(uri);
  }

  /**
   * Whether an expression reads the record, a field variable, or a step that begins at the record.
   */
  boolean readsRecord(final AST node) {
    final int type = node.getType();
    if (type == XQ.VariableRef) {
      return record.equals(node.getValue()) || fieldVariables.containsKey(node.getValue());
    }
    if (atRecord && (type == XQ.StepExpr || type == XQ.ContextItemExpr)) {
      return true;
    }
    if (type == XQ.FunctionCall && node.getChildCount() == 0 && atRecord) {
      return true; // position(), last(), string(): they read the context
    }
    for (int child = 0; child < node.getChildCount(); child++) {
      if (readsRecord(node.getChild(child))) {
        return true;
      }
    }
    return false;
  }
}
