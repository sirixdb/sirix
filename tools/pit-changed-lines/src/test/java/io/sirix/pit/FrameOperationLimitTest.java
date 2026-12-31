package io.sirix.pit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.tools.ToolProvider;
import javax.xml.parsers.DocumentBuilderFactory;
import org.hamcrest.Matcher;
import org.junit.Assert;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

/**
 * CONV-205: the lane measures a class whose frames need more operations than PIT's class writer
 * allows. Real PIT measures a generated class, once with the lane's agent and once without it, in
 * the release the lane runs and in the release this module compiles against. A release in which the
 * agent has no effect, or in which it is no longer needed, fails here.
 */
final class FrameOperationLimitTest {
  @TempDir
  private Path directory;

  @ParameterizedTest
  @CsvSource({"pit.lane.classpath, true, KILLED", "pit.lane.classpath, false, NO_COVERAGE",
      "pit.regression.classpath, true, KILLED", "pit.regression.classpath, false, NO_COVERAGE"})
  void theAgentDecidesWhetherALargeClassIsMeasured(final String release, final boolean agent, final String status)
      throws Exception {
    run(release, agent, "Large", largeClass(), "");
    assertEquals(status, status());
    assertEquals("", recorded(), "nothing was recorded as uninstrumented");
  }

  /**
   * Its method outgrows the 64 KB a method may have once PIT adds its probes, whatever the limits.
   * The test takes PIT's message away, as a test that replaces the error stream does.
   */
  @ParameterizedTest
  @ValueSource(strings = {"pit.lane.classpath", "pit.regression.classpath"})
  void aClassPitCannotInstrumentIsRecordedWithoutPitsMessage(final String release) throws Exception {
    final StringBuilder source =
        new StringBuilder("package limit; public class Long { public static int next(int x) { int n = 0;\n");
    source.repeat("n = -n; ", 21_835); // three bytes each, without a jump
    run(release, true, "Long", source.append("return x + 1; } }\n").toString(),
        "System.setErr(new java.io.PrintStream(java.io.OutputStream.nullOutputStream()));");
    assertEquals("NO_COVERAGE", status());
    assertFalse(Files.readString(directory.resolve("pit.log")).contains("while transforming"));
    assertTrue(recorded().startsWith("limit.Long\torg.pitest.reloc.asm.MethodTooLargeException: "), recorded());
    assertEquals(1, recorded().lines().count(), "one class");
  }

  private void run(final String release, final boolean agent, final String name, final String source,
      final String beforeUse) throws Exception {
    final Path log = directory.resolve("pit.log");
    final Process process =
        new ProcessBuilder(command(System.getProperty(release), agent, name, source, beforeUse))
                                                                                                .redirectErrorStream(
                                                                                                    true)
                                                                                                .redirectOutput(
                                                                                                    log.toFile())
                                                                                                .start();
    try {
      assertTrue(process.waitFor(120, TimeUnit.SECONDS), "PIT must finish");
    } finally {
      process.descendants().forEach(ProcessHandle::destroyForcibly);
      process.destroyForcibly();
    }
    assertEquals(0, process.exitValue(), Files.readString(log));
  }

  private String status() throws Exception {
    final NodeList mutants = DocumentBuilderFactory.newInstance()
                                                   .newDocumentBuilder()
                                                   .parse(directory.resolve("report/mutations.xml").toFile())
                                                   .getElementsByTagName("mutation");
    assertEquals(1, mutants.getLength(), "one addition under MATH");
    return ((Element) mutants.item(0)).getAttribute("status");
  }

  private String recorded() throws Exception {
    final Path file = directory.resolve("report/uninstrumented.tsv");
    return Files.exists(file)
        ? Files.readString(file)
        : "";
  }

  @Test
  void anotherFormOfPitsClassesIsRefused() throws Exception {
    assertNotNull(FrameOperationLimit.withRaisedLimit(bytes("/org/pitest/reloc/asm/ComputeLimits.class")));
    assertNotNull(UninstrumentedClasses.withRecordedFailures(bytes("/org/pitest/coverage/CoverageTransformer.class")));
    final byte[] other = bytes("/org/pitest/reloc/asm/Label.class");
    assertNull(FrameOperationLimit.withRaisedLimit(other));
    assertNull(UninstrumentedClasses.withRecordedFailures(other));
  }

  private static byte[] bytes(final String resource) throws Exception {
    try (InputStream stream = FrameOperationLimitTest.class.getResourceAsStream(resource)) {
      assertNotNull(stream, resource);
      return stream.readAllBytes();
    }
  }

  /**
   * A loop that hands a second type from one local variable to the next, one variable per pass. The
   * frames of all blocks behind it are merged again for every variable: more operations than either
   * release allows (100 million and 1 billion) for a class of 22 KB.
   */
  private static String largeClass() {
    final int variables = 800;
    final StringBuilder source = new StringBuilder(64 * 1024);
    source.append("package limit; public class Large { public static int next(int x) {\n");
    for (int i = 0; i < variables; i++) {
      source.append("Object v").append(i).append(" = \"s\";\n");
    }
    source.append("Object last = 1; int n = 0; for (int i = 0; i < x; i++) {\n");
    for (int i = 1; i < variables; i++) {
      source.append('v').append(i - 1).append(" = v").append(i).append(";\n");
    }
    source.append('v').append(variables - 1).append(" = last;\n");
    for (int i = 0; i < 150; i++) {
      source.append("if (x == ").append(1000 + i).append(") n++;\n");
    }
    return source.append("} return v0 == last ? n : x + 1; } }\n").toString();
  }

  private List<String> command(final String classpath, final boolean agent, final String name, final String source,
      final String beforeUse) throws Exception {
    final Path classes = Files.createDirectories(directory.resolve("classes"));
    final Path sources = Files.createDirectories(directory.resolve("source/limit"));
    final Path fixture = Files.writeString(sources.resolve(name + ".java"), source);
    final Path test = Files.writeString(sources.resolve(name + "Test.java"), """
        package limit;
        public class %sTest {
          @org.junit.Test public void next() { %s org.junit.Assert.assertEquals(8, %s.next(7)); }
        }
        """.formatted(name, beforeUse, name));
    final String junit = location(Assert.class);
    assertEquals(0,
        ToolProvider.getSystemJavaCompiler()
                    .run(null, null, null, "-cp", junit, "-d", classes.toString(), fixture.toString(),
                        test.toString()));
    final List<String> command =
        new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m"));
    if (agent) {
      command.add("-javaagent:" + System.getProperty("pit.regression.agent") + "="
          + directory.resolve("report/uninstrumented.tsv"));
    }
    command.addAll(List.of("-cp", classpath, "org.pitest.mutationtest.commandline.MutationCoverageReport",
        "--reportDir", directory.resolve("report").toString(), "--sourceDirs", directory.resolve("source").toString(),
        "--targetClasses", "limit." + name, "--targetTests", "limit." + name + "Test", "--classPath",
        String.join(",", classes.toString(), junit, location(Matcher.class)), "--mutators", "MATH", "--outputFormats",
        "XML", "--timestampedReports", "false", "--includeLaunchClasspath", "false"));
    return command;
  }

  private static String location(final Class<?> type) throws Exception {
    return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
  }
}
