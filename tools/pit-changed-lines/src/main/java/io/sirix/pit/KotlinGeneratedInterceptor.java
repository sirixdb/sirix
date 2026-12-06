package io.sirix.pit;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import org.jspecify.annotations.Nullable;
import org.objectweb.asm.tree.AbstractInsnNode;
import org.pitest.bytecode.analysis.ClassTree;
import org.pitest.bytecode.analysis.MethodTree;
import org.pitest.mutationtest.build.InterceptorType;
import org.pitest.mutationtest.build.MutationInterceptor;
import org.pitest.mutationtest.engine.Mutater;
import org.pitest.mutationtest.engine.MutationDetails;

/**
 * Removes the mutants of the Kotlin compiler's null-safety and coroutine machinery from the lane's
 * mutation domain (CONV-205), and only those: the closed list is {@link KotlinGeneratedShape}.
 *
 * <p>
 * A mutant is removed when its class was compiled from a {@code .kt} source, its mutator is the one
 * its shape names, and every instruction index of its identity lies on that shape. Every other
 * mutant is kept, including one in an inlined library body whose effect the source states, such as
 * the close call of {@code use} or the unlock of {@code withLock}. Each removed mutant is recorded,
 * with its shape, in a census of its own, so nothing leaves the lane's results unseen.
 *
 * <p>
 * It runs as a {@link InterceptorType#FILTER}, after the changed-line restriction (a
 * {@link InterceptorType#PRE_SCAN_FILTER}), so it only ever judges mutants on a pull request's
 * lines.
 */
public final class KotlinGeneratedInterceptor implements MutationInterceptor {

  private final RestrictionCensus census;

  private @Nullable ClassTree current;

  /** @param census where the identities and shapes of removed mutants are recorded */
  public KotlinGeneratedInterceptor(final RestrictionCensus census) {
    this.census = census;
  }

  @Override
  public InterceptorType type() {
    return InterceptorType.FILTER;
  }

  @Override
  public void begin(final @Nullable ClassTree clazz) {
    current = clazz;
  }

  @Override
  public Collection<MutationDetails> intercept(final Collection<MutationDetails> mutations,
      final @Nullable Mutater mutater) {
    final ClassTree clazz = current;
    if (clazz == null || !compiledFromKotlin(clazz)) {
      return mutations;
    }
    final List<MutationDetails> kept = new ArrayList<>(mutations.size());
    for (final MutationDetails mutation : mutations) {
      final KotlinGeneratedShape shape = shapeOf(clazz, mutation);
      if (shape == null) {
        kept.add(mutation);
      } else {
        census.record(mutation, shape.name());
      }
    }
    return kept;
  }

  @Override
  public void end() {
    current = null;
    // A class boundary: make the census durable, so a run killed by its deadline keeps it.
    census.flush();
  }

  /** The shape every instruction of the mutant lies on, or {@code null} when the mutant stays. */
  static @Nullable KotlinGeneratedShape shapeOf(final ClassTree clazz, final MutationDetails mutation) {
    final Optional<MethodTree> method = clazz.method(mutation.getId().getLocation());
    if (method.isEmpty()) {
      return null;
    }
    final List<Integer> indexes = mutation.getId().getIndexes();
    for (final KotlinGeneratedShape shape : KotlinGeneratedShape.values()) {
      if (shape.mutator().equals(mutation.getMutator()) && allMatch(shape, method.get(), indexes)) {
        return shape;
      }
    }
    return null;
  }

  private static boolean allMatch(final KotlinGeneratedShape shape, final MethodTree method,
      final List<Integer> indexes) {
    if (indexes.isEmpty()) {
      return false;
    }
    final List<AbstractInsnNode> instructions = method.instructions();
    for (final Integer index : indexes) {
      final AbstractInsnNode instruction = mutated(instructions, index);
      if (instruction == null || !shape.matches(instructions, instruction)) {
        return false;
      }
    }
    return true;
  }

  /**
   * The instruction a PIT 1.25.5 mutant with this index changes, or {@code null} when the index names
   * none. PIT's mutation pass counts every node it visits, labels and line numbers included, and
   * counts before it visits, so index {@code i} is list position {@code i - 1}; PIT's own
   * {@code MethodTree.realInstructionBefore} reads the same position. A position that holds no real
   * instruction means the convention no longer holds, and the mutant stays.
   */
  static @Nullable AbstractInsnNode mutated(final List<AbstractInsnNode> instructions, final int index) {
    if (index < 1 || index > instructions.size()) {
      return null;
    }
    final AbstractInsnNode instruction = instructions.get(index - 1);
    return instruction.getOpcode() < 0
        ? null
        : instruction;
  }

  private static boolean compiledFromKotlin(final ClassTree clazz) {
    final String source = clazz.rawNode().sourceFile;
    return source != null && source.endsWith(".kt");
  }
}
