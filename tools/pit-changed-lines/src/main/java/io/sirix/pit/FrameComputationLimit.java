package io.sirix.pit;

import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.Instrumentation;
import java.nio.ByteBuffer;
import java.security.ProtectionDomain;
import org.jspecify.annotations.Nullable;

/**
 * Raises the work limit of the ASM copy inside PIT, and is the agent's entry point.
 *
 * <p>
 * That copy stops computing the stack map frames of a method after 100 million steps, and PIT
 * offers no option for it. PIT computes the frames of a whole class for its coverage and for every
 * mutant, so one long method, changed or not, ends the analysis of its class. The limit guards
 * against hostile class files; the lane reads only the repository's own. The new limit is still
 * finite.
 *
 * <p>
 * It is one constant of one class. This class patches it before the writer is loaded, and therefore
 * names no ASM type itself. PIT hands its agents on to the JVMs that instrument and mutate, so the
 * patch applies there as well.
 */
public final class FrameComputationLimit implements ClassFileTransformer {
  static final String WRITER = "org/pitest/reloc/asm/ClassWriter";
  static final long PINNED_LIMIT = 100_000_000L;
  static final long LIMIT = 100 * PINNED_LIMIT;
  /** Tag of a long in the constant pool of a class file. */
  private static final byte CONSTANT_LONG = 5;

  private boolean patched;

  /** Patches the writer, verifies that, and then installs the completion adapter. */
  public static void premain(final @Nullable String arguments, final Instrumentation instrumentation)
      throws ClassNotFoundException {
    final FrameComputationLimit limit = new FrameComputationLimit();
    instrumentation.addTransformer(limit);
    Class.forName(WRITER.replace('/', '.'), false, FrameComputationLimit.class.getClassLoader());
    instrumentation.removeTransformer(limit);
    if (!limit.patched) {
      throw new IllegalStateException("Cannot raise the frame computation limit of the pinned PIT release");
    }
    StreamingCompletionAgent.premain(arguments, instrumentation);
  }

  @Override
  public byte @Nullable [] transform(final @Nullable ClassLoader loader, final @Nullable String className,
      final @Nullable Class<?> redefined, final @Nullable ProtectionDomain domain, final byte[] bytes) {
    if (!WRITER.equals(className)) {
      return null;
    }
    final int at = pinnedLimit(bytes);
    if (at < 0) {
      return null;
    }
    final byte[] raised = bytes.clone();
    ByteBuffer.wrap(raised).putLong(at, LIMIT);
    patched = true;
    return raised;
  }

  /**
   * Offset of the one long constant with the pinned limit, or {@code -1} when there is not exactly
   * one.
   */
  static int pinnedLimit(final byte[] bytes) {
    final ByteBuffer file = ByteBuffer.wrap(bytes);
    int found = -1;
    for (int i = 0; i + Long.BYTES < bytes.length; i++) {
      if (bytes[i] == CONSTANT_LONG && file.getLong(i + 1) == PINNED_LIMIT) {
        if (found >= 0) {
          return -1;
        }
        found = i + 1;
      }
    }
    return found;
  }
}
