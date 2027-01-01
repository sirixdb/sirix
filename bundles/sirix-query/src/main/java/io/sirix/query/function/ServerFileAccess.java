package io.sirix.query.function;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.Bits;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.bit.Eval;
import io.brackit.query.function.io.IOFun;
import io.brackit.query.function.json.Load;
import io.brackit.query.jdm.Function;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.module.StaticContext;
import io.sirix.access.ResourceAccessScope;
import java.util.Map;

/**
 * Puts the request's policy in front of Brackit's functions that open files and URLs (REST-226).
 *
 * <p>
 * The engine decides every change of a database where it takes the change, but a file these
 * functions open never reaches the engine, and the data files of a database are files too. The
 * whole namespace {@code io} exists to open files; {@code bit:load} and Brackit's own
 * {@code jn:load} open the files or URLs they are given; {@code bit:parse} gets a document whose
 * type declaration can name some; {@code bit:eval} runs a query of its own ({@link EvalQuery}). Each of
 * them asks {@link ResourceAccessScope#checkServerFile()} before it opens anything. A caller that
 * binds no policy, an embedded one or the command line, is not asked and sees no difference.
 * </p>
 *
 * <p>
 * This is a list. {@code QueryLibraryFileAccessTest} executes the registered function surface
 * against local fixtures and a listener, with and without a policy, and checks observable effects.
 * </p>
 */
public final class ServerFileAccess {

  private static final QNm LOAD = new QNm(Bits.BIT_NSURI, Bits.BIT_PREFIX, "load");

  private static final QNm PARSE = new QNm(Bits.BIT_NSURI, Bits.BIT_PREFIX, "parse");

  /**
   * Only this declaration can name an external entity or subset; XML knows no other spelling of it.
   */
  private static final String DOCUMENT_TYPE_DECLARATION = "<!DOCTYPE";

  private ServerFileAccess() {
    throw new AssertionError("No instances");
  }

  /**
   * Replaces the predefined functions in place, for Sirix's own compile chain and for the one
   * {@code bit:eval} creates alike. Called once, from the class initialization that predefines
   * Sirix's functions.
   */
  public static void guard(final Map<QNm, Function[]> functions) {
    for (final Map.Entry<QNm, Function[]> predefined : functions.entrySet()) {
      final QNm name = predefined.getKey();
      final Function[] overloads = predefined.getValue();
      for (int i = 0; i < overloads.length; i++) {
        overloads[i] = guarded(name, overloads[i]);
      }
    }
  }

  private static Function guarded(final QNm name, final Function function) {
    if (IOFun.IO_NSURI.equals(name.getNamespaceURI()) || LOAD.equals(name) || function instanceof Load) {
      return new Guarded(function);
    }
    if (PARSE.equals(name)) {
      return new GuardedParse(function);
    }
    return Eval.DEFAULT_NAME.equals(name)
        ? new EvalQuery()
        : function;
  }

  private static class Guarded extends AbstractFunction {
    private final Function function;

    private Guarded(final Function function) {
      super(function.getName(), function.getSignature(), function.isBuiltIn(), function.isUpdating());
      this.function = function;
    }

    /** Whether the call opens a file or URL for these arguments. */
    boolean opens(final Sequence[] arguments) {
      return true;
    }

    @Override
    public final Sequence execute(final StaticContext context, final QueryContext query, final Sequence[] arguments) {
      if (opens(arguments)) {
        ResourceAccessScope.checkServerFile();
      }
      return function.execute(context, query, arguments);
    }
  }

  /**
   * A document type declaration can name files and URLs. The parser opens none of them (JAPI-320); that
   * is a second guard, so a document that carries one is still taken for one that opens a file. Text that only quotes a
   * declaration, in a comment for example, is treated alike.
   */
  private static final class GuardedParse extends Guarded {
    private GuardedParse(final Function function) {
      super(function);
    }

    @Override
    boolean opens(final Sequence[] arguments) {
      return arguments[0] instanceof Atomic document && document.stringValue().contains(DOCUMENT_TYPE_DECLARATION);
    }
  }
}
