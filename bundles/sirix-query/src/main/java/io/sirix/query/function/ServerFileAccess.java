package io.sirix.query.function;

import io.brackit.query.QueryContext;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.Bits;
import io.brackit.query.function.AbstractFunction;
import io.brackit.query.function.io.IOFun;
import io.brackit.query.jdm.Function;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.module.Functions;
import io.brackit.query.module.StaticContext;
import io.sirix.access.ResourceAccessScope;
import java.util.Map;

/**
 * Puts the request's policy in front of Brackit's functions that open files and URLs (REST-226).
 *
 * <p>
 * The engine decides every change of a database where it takes the change, but a file these
 * functions open never reaches the engine, and the data files of a database are files too. The
 * whole namespace {@code io} exists to open files; {@code bit:load} opens the files or URLs it is
 * given. Each of them asks {@link ResourceAccessScope#checkServerFile()} before it runs. A caller
 * that binds no policy, an embedded one or the command line, is not asked and sees no difference.
 * </p>
 */
public final class ServerFileAccess {

  private static final QNm LOAD = new QNm(Bits.BIT_NSURI, Bits.BIT_PREFIX, "load");

  private ServerFileAccess() {
    throw new AssertionError("No instances");
  }

  /**
   * Replaces the predefined functions in place, for Sirix's own compile chain and for the one
   * {@code bit:eval} creates alike. Called once, from the class initialization that predefines
   * Sirix's functions.
   */
  public static void guard() {
    for (final Map.Entry<QNm, Function[]> predefined : new Functions().getPredefinedFunctions().entrySet()) {
      final QNm name = predefined.getKey();
      if (IOFun.IO_NSURI.equals(name.getNamespaceURI()) || LOAD.equals(name)) {
        final Function[] overloads = predefined.getValue();
        for (int i = 0; i < overloads.length; i++) {
          overloads[i] = new Guarded(overloads[i]);
        }
      }
    }
  }

  private static final class Guarded extends AbstractFunction {
    private final Function function;

    private Guarded(final Function function) {
      super(function.getName(), function.getSignature(), function.isBuiltIn(), function.isUpdating());
      this.function = function;
    }

    @Override
    public Sequence execute(final StaticContext context, final QueryContext query, final Sequence[] arguments) {
      ResourceAccessScope.checkServerFile();
      return function.execute(context, query, arguments);
    }
  }
}
