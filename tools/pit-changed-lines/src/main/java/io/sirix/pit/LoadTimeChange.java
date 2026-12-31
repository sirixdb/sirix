package io.sirix.pit;

import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.Instrumentation;
import java.security.ProtectionDomain;
import java.util.function.UnaryOperator;
import org.jspecify.annotations.Nullable;

/** One change to a class of PIT, made while the class is loaded and verified before PIT starts. */
final class LoadTimeChange implements ClassFileTransformer {
  private final String className;
  private final UnaryOperator<byte @Nullable []> change;
  private boolean applied;

  private LoadTimeChange(final String className, final UnaryOperator<byte @Nullable []> change) {
    this.className = className;
    this.change = change;
  }

  /**
   * Loads the class with the change.
   *
   * @param change transformation returning the changed class, or null if its form is unexpected
   * @throws IllegalStateException if the change was not made: PIT has another form in this release,
   *         or the class was loaded before the agent
   */
  static void apply(final Instrumentation instrumentation, final String className,
      final UnaryOperator<byte @Nullable []> change) throws ClassNotFoundException {
    final LoadTimeChange transformer = new LoadTimeChange(className.replace('.', '/'), change);
    instrumentation.addTransformer(transformer);
    try {
      Class.forName(className, false, LoadTimeChange.class.getClassLoader());
    } finally {
      instrumentation.removeTransformer(transformer);
    }
    if (!transformer.applied) {
      throw new IllegalStateException("The mutation lane cannot adapt " + className + " of this PIT release");
    }
  }

  @Override
  public byte @Nullable [] transform(final @Nullable ClassLoader loader, final @Nullable String name,
      final @Nullable Class<?> redefined, final @Nullable ProtectionDomain domain, final byte[] bytes) {
    if (!className.equals(name)) {
      return null;
    }
    final byte[] changed = change.apply(bytes);
    applied = changed != null;
    return changed;
  }
}
