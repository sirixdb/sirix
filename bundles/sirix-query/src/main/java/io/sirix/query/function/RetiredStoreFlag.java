package io.sirix.query.function;

import io.brackit.query.QueryException;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Type;
import io.brackit.query.function.json.JSONFun;
import io.brackit.query.module.Namespaces;
import io.brackit.query.module.Functions;
import io.sirix.query.function.xml.XMLFun;

import java.util.Objects;
import java.util.Set;

/**
 * The retired {@code $create-new} argument of {@code jn:store}, {@code xn:store}, {@code jn:load}
 * and {@code xn:load} (docs/STORE_LOAD_FUNCTIONS_SPEC.md).
 *
 * <p>
 * 1.0 removed the flag: these functions only ever add a resource, and replacing one is
 * {@code jn:replace-resource}/{@code xn:replace-resource}. A call that still passes the flag must
 * be refused rather than reinterpreted — its fourth argument now means the commit options
 * ({@code jn}) or the commit message ({@code xn}), so reading it as one would silently change what
 * the call does.
 * </p>
 *
 * <p>
 * Where the refusal happens follows from how a call binds. Brackit resolves a call by name and
 * arity only, so:
 * </p>
 * <ul>
 * <li>an arity the flag alone made valid — {@code jn:store}/{@code jn:load} with five arguments and
 * {@code xn:store}/{@code xn:load} with six — is refused while the query is compiled, by
 * {@link #refuseRetiredCalls(AST)}, before any part of it is evaluated;</li>
 * <li>a fourth argument that is <em>statically</em> a boolean ({@code true()}, {@code false()} or a
 * boolean literal) is refused there too, which covers every documented legacy call;</li>
 * <li>a fourth argument that is a boolean only at run time — a variable, say — is refused by
 * {@link #refuseBooleanOption(Sequence, String)} before the function touches a database, a resource
 * or any input.</li>
 * </ul>
 *
 * @author Johannes Lichtenberger
 */
public final class RetiredStoreFlag {

  /** The function names the flag was removed from. */
  private static final Set<String> NAMES = Set.of("store", "load");

  /** The highest arity a 1.0 call can have, per prefix family. */
  private static final int MAX_JSON_ARITY = 4;

  private static final int MAX_XML_ARITY = 5;

  private RetiredStoreFlag() {
    throw new AssertionError("No instances");
  }

  /**
   * The message every refusal carries: what was removed and what replaces it.
   *
   * @param function the function the caller used, for example {@code jn:store}
   * @return the migration message
   */
  public static String message(final String function) {
    final boolean json = Objects.requireNonNull(function).startsWith("jn");
    final String replace = json
        ? "jn:replace-resource"
        : "xn:replace-resource";
    final String replaceFrom = json
        ? "jn:replace-resource-from"
        : "xn:replace-resource-from";
    final String drop = json
        ? "jn:drop-resource"
        : "xn:drop-resource";
    return "The $create-new argument of " + function + " was removed in 1.0: it only ever adds a resource. "
        + "To replace one atomically use " + replace + " (or " + replaceFrom + " for a file or URI source); "
        + "to remove one use " + drop + ". The fourth argument is now the " + (json
            ? "options object"
            : "commit message")
        + ".";
  }

  /**
   * Refuse every retired call in a parsed query, before it is analyzed, resolved or evaluated.
   *
   * @param ast the parsed query
   * @throws QueryException naming the replacement functions if the query carries a retired call
   */
  public static void refuseRetiredCalls(final AST ast) {
    if (ast == null) {
      return;
    }
    final Namespaces namespaces = new Namespaces();
    collectNamespaces(ast, namespaces);
    refuseRetiredCalls(ast, namespaces);
  }

  private static void collectNamespaces(final AST ast, final Namespaces namespaces) {
    if (ast.getType() == XQ.NamespaceDeclaration && ast.getChildCount() == 2) {
      namespaces.declare(ast.getChild(0).getStringValue(), ast.getChild(1).getStringValue());
    } else if (ast.getType() == XQ.DefaultFunctionNamespace) {
      namespaces.setDefaultFunctionNamespace(ast.getChild(0).getStringValue());
    } else if (ast.getType() == XQ.XQuery || ast.getType() == XQ.MainModule || ast.getType() == XQ.LibraryModule
        || ast.getType() == XQ.Prolog || ast.getType() == XQ.ModuleImport) {
      for (int i = 0; i < ast.getChildCount(); i++) {
        collectNamespaces(ast.getChild(i), namespaces);
      }
    }
  }

  private static void refuseRetiredCalls(final AST ast, final Namespaces namespaces) {
    if (ast.getType() == XQ.FunctionCall && ast.getValue() instanceof QNm name && NAMES.contains(name.getLocalName())) {
      final String namespace = namespaceOf(name, namespaces, ast.getChildCount());
      if (JSONFun.JSON_NSURI.equals(namespace) || XMLFun.XML_NSURI.equals(namespace)) {
        refuseRetiredCall(ast, name, namespace, namespaces);
      }
    }
    for (int i = 0; i < ast.getChildCount(); i++) {
      refuseRetiredCalls(ast.getChild(i), namespaces);
    }
  }

  /**
   * Refuse a fourth argument that turned out to be a boolean at run time.
   *
   * @param fourthArgument the value bound to the fourth argument, may be {@code null}
   * @param function the function the caller used, for example {@code jn:store}
   * @throws QueryException naming the replacement functions if the argument is a boolean
   */
  public static void refuseBooleanOption(final Sequence fourthArgument, final String function) {
    if (fourthArgument instanceof Bool
        || (fourthArgument instanceof Atomic atomic && atomic.type().instanceOf(Type.BOOL))) {
      throw new QueryException(new QNm(message(function)));
    }
  }

  private static void refuseRetiredCall(final AST call, final QNm name, final String namespace,
      final Namespaces namespaces) {
    final boolean json = JSONFun.JSON_NSURI.equals(namespace);
    final String function = (json
        ? "jn:"
        : "xn:") + name.getLocalName();
    final int arity = call.getChildCount();
    if (arity > (json
        ? MAX_JSON_ARITY
        : MAX_XML_ARITY) || arity >= 4 && isStaticallyBoolean(call.getChild(3), namespaces)) {
      throw new QueryException(new QNm(message(function)));
    }
  }

  private static boolean isStaticallyBoolean(final AST argument, final Namespaces namespaces) {
    if (argument == null) {
      return false;
    }
    final int type = argument.getType();
    if (type == XQ.ParenthesizedExpr && argument.getChildCount() == 1) {
      return isStaticallyBoolean(argument.getChild(0), namespaces);
    }
    if (type == XQ.CastExpr && argument.getChild(1).getChild(0).getChild(0).getValue() instanceof QNm target) {
      return isXsBoolean(target, namespaces);
    }
    if (type == XQ.Bool || type == XQ.ComparisonExpr || type == XQ.AndExpr || type == XQ.OrExpr
        || type == XQ.QuantifiedExpr || type == XQ.InstanceofExpr || type == XQ.CastableExpr) {
      return true;
    }
    if (type == XQ.FunctionCall && argument.getValue() instanceof QNm called) {
      if (argument.getChildCount() == 1 && isXsBoolean(called, namespaces)) {
        return true;
      }
      final String namespace = namespaceOf(called, namespaces, argument.getChildCount());
      if (!Namespaces.FN_NSURI.equals(namespace)) {
        return false;
      }
      final int arity = argument.getChildCount();
      return switch (called.getLocalName()) {
        case "true", "false" -> arity == 0;
        case "not", "boolean", "exists", "empty" -> arity == 1;
        default -> false;
      };
    }
    return false;
  }

  private static boolean isXsBoolean(final QNm name, final Namespaces namespaces) {
    return "boolean".equals(name.getLocalName()) && Namespaces.XS_NSURI.equals(namespaceOf(name, namespaces, 1));
  }

  private static String namespaceOf(final QNm name, final Namespaces namespaces, final int arity) {
    final String declared = name.getNamespaceURI();
    final String prefix = name.getPrefix();
    final String namespace = declared != null && !declared.isEmpty()
        ? declared
        : prefix == null || prefix.isEmpty()
            ? namespaces.getDefaultFunctionNamespace()
            : namespaces.resolve(prefix);
    if (Namespaces.DEFAULT_FN_NSURI.equals(namespace)) {
      if (NAMES.contains(name.getLocalName())) {
        return JSONFun.JSON_NSURI;
      }
      final var resolved = new Functions().resolve(new QNm(namespace, name.getLocalName()), arity);
      return resolved == null
          ? namespace
          : resolved.getName().getNamespaceURI();
    }
    return namespace;
  }
}
