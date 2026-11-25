package io.sirix.query.function;

import io.brackit.query.QueryException;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.AST;
import io.brackit.query.compiler.XQ;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.jdm.Type;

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

  /** The function prefixes the flag was removed from, as they appear before name resolution. */
  private static final Set<String> PREFIXES = Set.of("jn", "xn", "json", "xml", "");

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
        + "to remove one use " + drop + ". The fourth argument is now the "
        + (json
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
    if (ast.getType() == XQ.FunctionCall && ast.getValue() instanceof QNm name && NAMES.contains(name.getLocalName())
        && PREFIXES.contains(prefixOf(name))) {
      refuseRetiredCall(ast, name);
    }
    for (int i = 0, children = ast.getChildCount(); i < children; i++) {
      refuseRetiredCalls(ast.getChild(i));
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

  private static void refuseRetiredCall(final AST call, final QNm name) {
    final String function = qualifiedName(name);
    final int arity = call.getChildCount();
    final boolean json = !"xn".equals(prefixOf(name)) && !"xml".equals(prefixOf(name));
    if (arity > (json
        ? MAX_JSON_ARITY
        : MAX_XML_ARITY)) {
      throw new QueryException(new QNm(message(function)));
    }
    if (arity >= 4 && isStaticallyBoolean(call.getChild(3))) {
      throw new QueryException(new QNm(message(function)));
    }
  }

  /** Whether an argument expression is a boolean without evaluating anything: the legacy shape. */
  private static boolean isStaticallyBoolean(final AST argument) {
    if (argument == null) {
      return false;
    }
    if (argument.getType() == XQ.Bool) {
      return true;
    }
    if (argument.getType() == XQ.FunctionCall && argument.getChildCount() == 0
        && argument.getValue() instanceof QNm called) {
      final String local = called.getLocalName();
      return "true".equals(local) || "false".equals(local);
    }
    return false;
  }

  private static String prefixOf(final QNm name) {
    final String prefix = name.getPrefix();
    return prefix == null
        ? ""
        : prefix;
  }

  private static String qualifiedName(final QNm name) {
    final String prefix = prefixOf(name);
    return prefix.isEmpty()
        ? "jn:" + name.getLocalName()
        : prefix + ":" + name.getLocalName();
  }
}
