package io.sirix.pit;

import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassTransform;
import java.lang.classfile.CodeBuilder;
import java.lang.classfile.CodeElement;
import java.lang.classfile.CodeTransform;
import java.lang.classfile.MethodModel;
import java.lang.constant.ConstantDescs;
import java.lang.constant.MethodTypeDesc;
import java.lang.instrument.Instrumentation;
import org.jspecify.annotations.Nullable;

/**
 * Raises the number of operations PIT's class writer may spend on the stack map frames of one
 * method (CONV-205). At its own limit PIT refuses {@code SirixVectorizedExecutor} and then reports
 * every line of the class as not covered. PIT's limit on the memory of the frames stays as it is.
 */
final class FrameOperationLimit {
  /**
   * The largest method of Sirix needs 2.8 billion operations with PIT's coverage probes (December
   * 2026), about one second. A method at this limit would take more than half a minute.
   */
  static final long OPERATIONS = 100_000_000_000L;

  /** Every limit passes through this constructor, PIT's defaults and those its writers set. */
  private static final String LIMITS = "org.pitest.reloc.asm.ComputeLimits";
  private static final String CONSTRUCTOR = "(IJ)V";
  private static final int OPERATIONS_SLOT = 2;

  private FrameOperationLimit() {}

  static void raise(final Instrumentation instrumentation) throws ClassNotFoundException {
    LoadTimeChange.apply(instrumentation, LIMITS, FrameOperationLimit::withRaisedLimit);
  }

  /**
   * The class whose constructor takes at least {@link #OPERATIONS}, or null without that constructor.
   */
  static byte @Nullable [] withRaisedLimit(final byte[] bytes) {
    final AtLeastOurLimit change = new AtLeastOurLimit();
    final ClassFile format = ClassFile.of();
    final byte[] changed = format.transformClass(format.parse(bytes),
        ClassTransform.transformingMethodBodies(FrameOperationLimit::takesTheLimits, change));
    return change.made
        ? changed
        : null;
  }

  private static boolean takesTheLimits(final MethodModel method) {
    return method.methodName().equalsString(ConstantDescs.INIT_NAME) && method.methodType().equalsString(CONSTRUCTOR);
  }

  /** Starts the constructor with {@code operations = Math.max(operations, OPERATIONS)}. */
  private static final class AtLeastOurLimit implements CodeTransform {
    private boolean made;

    @Override
    public void atStart(final CodeBuilder code) {
      made = true;
      code.lload(OPERATIONS_SLOT)
          .loadConstant(OPERATIONS)
          .invokestatic(Math.class.describeConstable().orElseThrow(), "max",
              MethodTypeDesc.of(ConstantDescs.CD_long, ConstantDescs.CD_long, ConstantDescs.CD_long))
          .lstore(OPERATIONS_SLOT);
    }

    @Override
    public void accept(final CodeBuilder code, final CodeElement element) {
      code.with(element);
    }
  }
}
