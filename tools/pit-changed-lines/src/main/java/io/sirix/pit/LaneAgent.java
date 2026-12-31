package io.sirix.pit;

import java.io.IOException;
import java.lang.instrument.Instrumentation;
import java.nio.file.Path;
import org.jspecify.annotations.Nullable;

/**
 * The lane's Java agent. PIT hands it to every process it starts: the controlling JVM, the coverage
 * minions and the mutation minions. Its argument is the file for {@link UninstrumentedClasses}.
 *
 * <p>
 * It names no type of PIT itself: verifying a class that does would load PIT's class writer before
 * the adapters can change it.
 */
public final class LaneAgent {
  private LaneAgent() {}

  /** Installs the adapters; a process in which one of them does not take effect does not start. */
  public static void premain(final @Nullable String arguments, final Instrumentation instrumentation)
      throws ClassNotFoundException, IOException {
    FrameOperationLimit.raise(instrumentation);
    if (arguments != null && !arguments.isEmpty()) {
      UninstrumentedClasses.recordIn(instrumentation, Path.of(arguments));
    }
    StreamingCompletionAgent.install(instrumentation);
  }
}
