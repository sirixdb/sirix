package io.sirix.pit;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassTransform;
import java.lang.classfile.CodeModel;
import java.lang.classfile.Label;
import java.lang.constant.ConstantDescs;
import java.lang.constant.MethodTypeDesc;
import java.lang.instrument.Instrumentation;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import org.jspecify.annotations.Nullable;

/**
 * Records every class PIT's coverage agent gives up on (CONV-205). PIT runs such a class without
 * probes and reports its lines as not covered. It says so on {@code System.err} of the minion only,
 * which a test may have replaced, and only for some failures.
 *
 * <p>
 * One line per failure: the binary name, a tab, the exception.
 */
public final class UninstrumentedClasses {
  private static final String TRANSFORMER = "org.pitest.coverage.CoverageTransformer";
  private static final int CLASS_NAME_SLOT = 2;

  private static volatile @Nullable Path file;

  private UninstrumentedClasses() {}

  /** Creates the file, so that a process that could not write it does not start. */
  static void record(final Instrumentation instrumentation, final Path target)
      throws ClassNotFoundException, IOException {
    final Path parent = target.toAbsolutePath().getParent();
    if (parent != null) {
      Files.createDirectories(parent);
    }
    Files.writeString(target, "", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    file = target;
    LoadTimeChange.apply(instrumentation, TRANSFORMER, UninstrumentedClasses::withRecordedFailures);
  }

  /** Called from PIT's changed coverage agent, which then fails as it would have without the call. */
  public static void failed(final String className, final Throwable failure) {
    final Path target = file;
    if (target == null) {
      return;
    }
    final String line = className.replace('/', '.') + '\t' + failure.toString().replaceAll("\\s+", " ") + '\n';
    try {
      Files.writeString(target, line, StandardOpenOption.APPEND);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The class whose {@code transform} reports what it throws, or null without that method. */
  static byte @Nullable [] withRecordedFailures(final byte[] bytes) {
    final boolean[] found = {false};
    final ClassFile format = ClassFile.of();
    final byte[] changed = format.transformClass(format.parse(bytes), ClassTransform.transformingMethods(
        method -> method.methodName().equalsString("transform") && method.methodType().stringValue().endsWith("[B)[B"),
        (method, element) -> {
          if (!(element instanceof CodeModel body)) {
            method.with(element);
            return;
          }
          found[0] = true;
          method.withCode(code -> {
            final Label start = code.newBoundLabel();
            body.forEach(code);
            final Label handler = code.newBoundLabel();
            code.dup()
                .aload(CLASS_NAME_SLOT)
                .swap()
                .invokestatic(UninstrumentedClasses.class.describeConstable().orElseThrow(), "failed",
                    MethodTypeDesc.of(ConstantDescs.CD_void, ConstantDescs.CD_String, ConstantDescs.CD_Throwable))
                .athrow()
                .exceptionCatchAll(start, handler, handler);
          });
        }));
    return found[0]
        ? changed
        : null;
  }
}
