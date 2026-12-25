package io.sirix.query.compiler.optimizer;

import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import io.brackit.query.compiler.optimizer.Stage;
import io.brackit.query.function.UDF;
import io.brackit.query.jdm.Function;
import io.brackit.query.module.StaticContext;
import io.sirix.query.ValidTimeSplitRunner;
import io.sirix.query.function.jn.temporal.SplitValidTimePortion;

import java.util.HashSet;
import java.util.Set;

/**
 * Makes a call of a valid-time split run exactly once (VTP-601). A sequence is evaluated when it is
 * read, so that a split in one would run as often as somebody reads it: never, or twice. Every
 * expression with a split in it is marked, and the translator lets a marked one keep its result.
 *
 * <p>
 * The stage also refuses, before the query runs, what cannot be combined with a split: an updating
 * expression, whose changes would be committed separately, and a global variable, which is
 * evaluated only if it is used. It sees the query and its functions, but not the modules it
 * imports.
 */
public final class ValidTimeSplitCallStage implements Stage {

  /** The property of an expression whose result is computed once, at the place where it stands. */
  public static final String EVALUATE_ONCE = "SIRIX_EVALUATE_ONCE";

  @Override
  public AST rewrite(final StaticContext context, final AST ast) {
    if (mayContainSplit(context, ast)) {
      final AST module = module(ast);
      final Set<QNm> splitting = splittingFunctions(module);
      if (containsSplit(module, splitting)) {
        refuseMixture(context, module, splitting);
        mark(ast, splitting);
      }
    }
    return ast;
  }

  /** Most queries have neither a split nor a function of their own, and end here. */
  private static boolean mayContainSplit(final StaticContext context, final AST node) {
    if (node.getType() == XQ.FunctionCall && (isSplit(node)
        || context.getFunctions().resolve((QNm) node.getValue(), node.getChildCount()) instanceof UDF)) {
      return true;
    }
    for (int index = 0; index < node.getChildCount(); index++) {
      if (mayContainSplit(context, node.getChild(index))) {
        return true;
      }
    }
    return false;
  }

  private static AST module(final AST ast) {
    AST module = ast;
    while (module.getParent() != null && module.getType() != XQ.MainModule && module.getType() != XQ.LibraryModule) {
      module = module.getParent();
    }
    return module;
  }

  /** The declared functions that split, also through another one. */
  private static Set<QNm> splittingFunctions(final AST module) {
    final Set<QNm> splitting = new HashSet<>();
    boolean more = true;
    while (more) {
      more = addSplittingFunctions(module, splitting);
    }
    return splitting;
  }

  private static boolean addSplittingFunctions(final AST node, final Set<QNm> splitting) {
    if (node.getType() == XQ.FunctionDecl) {
      final QNm name = declaredName(node);
      return !splitting.contains(name) && containsSplit(node, splitting) && splitting.add(name);
    }
    boolean added = false;
    for (int index = 0; index < node.getChildCount(); index++) {
      added |= addSplittingFunctions(node.getChild(index), splitting);
    }
    return added;
  }

  /** The name follows the annotations. */
  private static QNm declaredName(final AST declaration) {
    int index = 0;
    while (declaration.getChild(index).getType() == XQ.Annotation) {
      index++;
    }
    return (QNm) declaration.getChild(index).getValue();
  }

  private static boolean containsSplit(final AST node, final Set<QNm> splitting) {
    if (node.getType() == XQ.FunctionCall && (isSplit(node) || splitting.contains((QNm) node.getValue()))) {
      return true;
    }
    for (int index = 0; index < node.getChildCount(); index++) {
      if (containsSplit(node.getChild(index), splitting)) {
        return true;
      }
    }
    return false;
  }

  private static boolean isSplit(final AST call) {
    return SplitValidTimePortion.UPDATE.equals(call.getValue()) || SplitValidTimePortion.DELETE.equals(call.getValue());
  }

  private static void refuseMixture(final StaticContext context, final AST node, final Set<QNm> splitting) {
    if (node.getType() == XQ.TypedVariableDeclaration && containsSplit(node, splitting)) {
      throw ValidTimeSplitRunner.refused(
          "a valid-time split cannot initialize a global variable, which is evaluated only if it is used;"
              + " use a let in the body of the query");
    }
    if (isUpdating(context, node)) {
      throw ValidTimeSplitRunner.refused(
          "a query cannot contain both a valid-time split and an updating expression; run two queries");
    }
    for (int index = 0; index < node.getChildCount(); index++) {
      refuseMixture(context, node.getChild(index), splitting);
    }
  }

  private static boolean isUpdating(final StaticContext context, final AST node) {
    return switch (node.getType()) {
      case XQ.InsertExpr, XQ.DeleteExpr, XQ.ReplaceValueExpr, XQ.ReplaceNodeExpr, XQ.RenameExpr, XQ.TransformExpr,
          XQ.InsertJsonExpr, XQ.DeleteJsonExpr, XQ.RenameJsonExpr, XQ.ReplaceJsonExpr, XQ.AppendJsonExpr ->
        true;
      case XQ.FunctionCall -> {
        final Function function = context.getFunctions().resolve((QNm) node.getValue(), node.getChildCount());
        yield function != null && function.isUpdating();
      }
      default -> false;
    };
  }

  private static boolean mark(final AST node, final Set<QNm> splitting) {
    boolean splits = node.getType() == XQ.FunctionCall && (isSplit(node) || splitting.contains((QNm) node.getValue()));
    for (int index = 0; index < node.getChildCount(); index++) {
      splits |= mark(node.getChild(index), splitting);
    }
    if (splits) {
      node.setProperty(EVALUATE_ONCE, Boolean.TRUE);
    }
    return splits;
  }
}
