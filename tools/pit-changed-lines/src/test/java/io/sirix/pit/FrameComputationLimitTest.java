package io.sirix.pit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.pitest.reloc.asm.ClassWriter;
import org.pitest.reloc.asm.Label;
import org.pitest.reloc.asm.MethodVisitor;
import org.pitest.reloc.asm.Opcodes;

/**
 * CONV-205: a long method in a changed class must not end the analysis of that class. PIT writes
 * classes in several JVMs, so each check runs one of its own, with the lane's agent and without it.
 */
final class FrameComputationLimitTest {

  /** Writes a class with one method whose frames cost more steps than ASM allows by default. */
  static final class LongMethod {
    private static final int LOCALS = 60_000;
    private static final int BRANCHES = 3_000;

    private LongMethod() {}

    public static void main(final String[] arguments) {
      final ClassWriter writer = new ClassWriter(ClassWriter.COMPUTE_FRAMES);
      writer.visit(Opcodes.V17, Opcodes.ACC_PUBLIC, "generated/Long", null, "java/lang/Object", null);
      final MethodVisitor method =
          writer.visitMethod(Opcodes.ACC_PUBLIC | Opcodes.ACC_STATIC, "run", "(I)V", null, null);
      method.visitCode();
      method.visitInsn(Opcodes.ICONST_0);
      method.visitVarInsn(Opcodes.ISTORE, LOCALS);
      final Label end = new Label();
      final Label[] branches = new Label[BRANCHES];
      Arrays.fill(branches, end);
      method.visitVarInsn(Opcodes.ILOAD, 0);
      method.visitTableSwitchInsn(0, BRANCHES - 1, end, branches);
      method.visitLabel(end);
      method.visitInsn(Opcodes.RETURN);
      method.visitMaxs(0, 0);
      method.visitEnd();
      writer.visitEnd();
      System.out.println("wrote " + (writer.toByteArray().length > 0));
    }
  }

  @Test
  void theAgentLetsPitWriteAClassWithALongMethod() throws Exception {
    final String output = write(true);
    assertTrue(output.contains("wrote true"), output);
  }

  /** Without this, the test above would also pass with a method that no limit concerns. */
  @Test
  void thePinnedReleaseRefusesThatMethodWithoutTheAgent() throws Exception {
    final String output = write(false);
    assertTrue(output.contains("LimitExceededException"), output);
  }

  @Test
  void aWriterWithoutExactlyOneSuchConstantIsRefused() {
    final byte[] none = new byte[64];
    assertEquals(-1, FrameComputationLimit.pinnedLimit(none));
    final byte[] one = none.clone();
    put(one, 20);
    assertEquals(21, FrameComputationLimit.pinnedLimit(one));
    final byte[] two = one.clone();
    put(two, 55);
    assertEquals(-1, FrameComputationLimit.pinnedLimit(two));
  }

  private static void put(final byte[] file, final int at) {
    file[at] = 5;
    ByteBuffer.wrap(file).putLong(at + 1, FrameComputationLimit.PINNED_LIMIT);
  }

  private static String write(final boolean withAgent) throws Exception {
    final List<String> command =
        new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx128m"));
    if (withAgent) {
      command.add("-javaagent:" + System.getProperty("pit.regression.agent"));
    }
    command.addAll(List.of("-cp", System.getProperty("pit.regression.classpath"), LongMethod.class.getName()));
    final Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
    try {
      final String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
      assertTrue(process.waitFor(30, TimeUnit.SECONDS), "the writer must finish");
      return output;
    } finally {
      process.destroyForcibly();
    }
  }
}
