package io.sirix.pit;

import java.util.List;
import org.jspecify.annotations.Nullable;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.tree.AbstractInsnNode;
import org.objectweb.asm.tree.FieldInsnNode;
import org.objectweb.asm.tree.JumpInsnNode;
import org.objectweb.asm.tree.LabelNode;
import org.objectweb.asm.tree.LookupSwitchInsnNode;
import org.objectweb.asm.tree.MethodInsnNode;
import org.objectweb.asm.tree.TableSwitchInsnNode;
import org.objectweb.asm.tree.VarInsnNode;

/**
 * The instruction shapes the Kotlin compiler emits as null-safety and coroutine machinery, whose
 * mutants CONV-205 excludes from the lane's mutation domain. The list is closed: a shape that is
 * not here stays in the domain until the requirement's table is amended.
 *
 * <p>
 * Each shape names the one PIT mutator whose mutant it removes, so a different mutation of the same
 * instruction (if a mutator set ever produces one) stays in the domain.
 */
enum KotlinGeneratedShape {

  /** A call to a null-check intrinsic of {@code kotlin.jvm.internal.Intrinsics}, removed. */
  K1_NULL_CHECK_INTRINSIC(Mutators.VOID_CALL) {
    @Override
    boolean matches(final List<AbstractInsnNode> instructions, final AbstractInsnNode instruction) {
      return instruction instanceof MethodInsnNode call && call.getOpcode() == Opcodes.INVOKESTATIC
          && INTRINSICS.equals(call.owner) && NULL_CHECKS.contains(call.name);
    }
  },

  /**
   * The {@code ResultKt.throwOnFailure} call that begins case 0 of a state machine's label switch,
   * removed.
   */
  K2_STATE_MACHINE_ENTRY(Mutators.VOID_CALL) {
    @Override
    boolean matches(final List<AbstractInsnNode> instructions, final AbstractInsnNode instruction) {
      if (!(instruction instanceof MethodInsnNode call) || call.getOpcode() != Opcodes.INVOKESTATIC
          || !RESULT.equals(call.owner) || !"throwOnFailure".equals(call.name)) {
        return false;
      }
      final AbstractInsnNode load = previousReal(instruction);
      return load != null && load.getOpcode() == Opcodes.ALOAD
          && startsCaseZeroOfLabelSwitch(instructions, previousReal(load), load);
    }
  },

  /**
   * A reference comparison of a suspending call's result with the {@code COROUTINE_SUSPENDED} marker,
   * negated.
   */
  K3_SUSPENSION_CHECK(Mutators.NEGATE_CONDITIONAL) {
    @Override
    boolean matches(final List<AbstractInsnNode> instructions, final AbstractInsnNode instruction) {
      if (!(instruction instanceof JumpInsnNode jump)
          || jump.getOpcode() != Opcodes.IF_ACMPEQ && jump.getOpcode() != Opcodes.IF_ACMPNE) {
        return false;
      }
      return previousReal(instruction) instanceof VarInsnNode load && load.getOpcode() == Opcodes.ALOAD
          && holdsOnlyTheSuspensionMarker(instructions, load.var);
    }
  },

  /**
   * An {@code ARETURN} of {@code kotlin.Unit.INSTANCE}, loaded by the instruction before it,
   * replaced.
   */
  K4_UNIT_BRIDGE_RETURN(Mutators.NULL_RETURN) {
    @Override
    boolean matches(final List<AbstractInsnNode> instructions, final AbstractInsnNode instruction) {
      return instruction.getOpcode() == Opcodes.ARETURN && previousReal(instruction) instanceof FieldInsnNode field
          && field.getOpcode() == Opcodes.GETSTATIC && UNIT.equals(field.owner) && "INSTANCE".equals(field.name);
    }
  };

  private static final String INTRINSICS = "kotlin/jvm/internal/Intrinsics";

  private static final List<String> NULL_CHECKS =
      List.of("checkNotNull", "checkNotNullParameter", "checkNotNullExpressionValue");

  private static final String RESULT = "kotlin/ResultKt";

  private static final String UNIT = "kotlin/Unit";

  private static final String MARKER_OWNER = "kotlin/coroutines/intrinsics/IntrinsicsKt";

  private final String mutator;

  KotlinGeneratedShape(final String mutator) {
    this.mutator = mutator;
  }

  /** The PIT mutator whose mutant this shape removes. */
  String mutator() {
    return mutator;
  }

  /** Whether {@code instruction}, one of the method's {@code instructions}, has this shape. */
  abstract boolean matches(List<AbstractInsnNode> instructions, AbstractInsnNode instruction);

  private static @Nullable AbstractInsnNode previousReal(final @Nullable AbstractInsnNode instruction) {
    AbstractInsnNode current = instruction == null
        ? null
        : instruction.getPrevious();
    while (current != null && current.getOpcode() < 0) {
      current = current.getPrevious();
    }
    return current;
  }

  /**
   * The load must be the first real instruction at the case-0 target of a switch on a continuation's
   * {@code label} field: the compiler's entry into a suspend function's or lambda's state machine.
   */
  private static boolean startsCaseZeroOfLabelSwitch(final List<AbstractInsnNode> instructions,
      final @Nullable AbstractInsnNode beforeLoad, final AbstractInsnNode load) {
    for (final AbstractInsnNode candidate : instructions) {
      final LabelNode caseZero = caseZero(candidate);
      if (caseZero != null && previousReal(candidate) instanceof FieldInsnNode field
          && field.getOpcode() == Opcodes.GETFIELD && "label".equals(field.name) && "I".equals(field.desc)
          && firstRealAfter(caseZero) == load && beforeLoad == candidate) {
        return true;
      }
    }
    return false;
  }

  private static @Nullable LabelNode caseZero(final AbstractInsnNode instruction) {
    if (instruction instanceof TableSwitchInsnNode table && table.min == 0 && !table.labels.isEmpty()) {
      return table.labels.get(0);
    }
    if (instruction instanceof LookupSwitchInsnNode lookup) {
      final int position = lookup.keys.indexOf(0);
      return position < 0
          ? null
          : lookup.labels.get(position);
    }
    return null;
  }

  private static @Nullable AbstractInsnNode firstRealAfter(final AbstractInsnNode label) {
    AbstractInsnNode current = label.getNext();
    while (current != null && current.getOpcode() < 0) {
      current = current.getNext();
    }
    return current;
  }

  /**
   * Every store to {@code slot} in the method is the marker
   * {@code IntrinsicsKt.getCOROUTINE_SUSPENDED()} returned.
   */
  private static boolean holdsOnlyTheSuspensionMarker(final List<AbstractInsnNode> instructions, final int slot) {
    boolean stored = false;
    for (final AbstractInsnNode instruction : instructions) {
      if (instruction instanceof VarInsnNode store && store.getOpcode() == Opcodes.ASTORE && store.var == slot) {
        if (!(previousReal(store) instanceof MethodInsnNode call) || call.getOpcode() != Opcodes.INVOKESTATIC
            || !MARKER_OWNER.equals(call.owner) || !"getCOROUTINE_SUSPENDED".equals(call.name)) {
          return false;
        }
        stored = true;
      }
    }
    return stored;
  }

  /**
   * PIT 1.30.2 mutator ids, as {@code mutations.xml} reports them. A holder: enum constants cannot
   * name later statics.
   */
  static final class Mutators {
    static final String VOID_CALL = "org.pitest.mutationtest.engine.gregor.mutators.VoidMethodCallMutator";
    static final String NEGATE_CONDITIONAL = "org.pitest.mutationtest.engine.gregor.mutators.NegateConditionalsMutator";
    static final String NULL_RETURN = "org.pitest.mutationtest.engine.gregor.mutators.returns.NullReturnValsMutator";

    private Mutators() {}
  }
}
