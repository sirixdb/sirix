package io.sirix.pit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import javax.tools.ToolProvider;
import javax.xml.parsers.DocumentBuilderFactory;
import org.hamcrest.Matcher;
import org.jspecify.annotations.Nullable;
import org.junit.Assert;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.w3c.dom.Element;

/**
 * CONV-208 against the pinned PIT release. The fixture's test of {@code first} leaves a mark in its
 * JVM when its mutant runs. The mark fails the test of {@code ineffective} and hides the fault of
 * {@code covered}, so the first result of both is wrong; alone, in a JVM without the mark, it is
 * right.
 */
final class LoneConfirmationTest {
  private static final String MATH = "org.pitest.mutationtest.engine.gregor.mutators.MathMutator";
  private static final String DESCRIPTION = "Replaced integer addition with subtraction";

  @TempDir
  private Path directory;

  @Test
  void onlyTheDecidingResultsRunAgainAndEachInAJvmOfItsOwn() throws Exception {
    final Path entries = directory.resolve("entries.tsv");
    final Map<String, String> probe = run(null);
    assertEquals(Map.of("marks", "KILLED", "ineffective", "KILLED", "covered", "SURVIVED", "untested", "SURVIVED",
        "known", "SURVIVED"), probe, "the results PIT gives when every mutant runs in one JVM");
    assertFalse(Files.exists(directory.resolve(LoneConfirmation.FILE)), "a run that is not asked confirms nothing");

    Files.writeString(entries,
        entry("equivalent", "ineffective") + entry("equivalent", "known") + entry("killed-out-of-lane", "marks"));
    assertEquals(probe, run(entries), "the report keeps the first results");
    assertEquals(Map.of("ineffective", "SURVIVED", "covered", "KILLED", "untested", "SURVIVED"),
        statuses(directory.resolve(LoneConfirmation.FILE)));
    final List<String> witnesses = Files.readAllLines(directory.resolve("covered"));
    assertEquals(3, witnesses.size(), "once in the run without entries, then the first and the second result");
    assertNotEquals(witnesses.get(1), witnesses.get(2), "the second result comes from another JVM");
  }

  @Test
  void aRunWithoutADecidingResultStartsNothingMore() throws Exception {
    run(null);
    final Path entries = directory.resolve("entries.tsv");
    Files.writeString(entries, entry("equivalent", "known") + entry("equivalent", "covered")
        + entry("equivalent", "untested") + entry("killed-out-of-lane", "ineffective"));
    run(entries);
    assertFalse(Files.exists(directory.resolve(LoneConfirmation.FILE)));
  }

  @Test
  void anUnreadableListOfEntriesFailsTheRun() throws Exception {
    assertNotEquals(0, pit(directory.resolve("absent.tsv")));
    final Path entries = Files.writeString(directory.resolve("entries.tsv"), "equivalent\n");
    assertNotEquals(0, pit(entries));
  }

  private String entry(final String kind, final String method) throws Exception {
    for (final Element mutant : mutants(directory.resolve("report").resolve(StreamingResultListener.FILE))) {
      if (text(mutant, "mutatedMethod").equals(method)) {
        return String.join("\t", kind, "lone.Subject", method, "(I)I", MATH, text(mutant, "index"), DESCRIPTION) + '\n';
      }
    }
    throw new IllegalStateException("no first result of a mutant of " + method);
  }

  private Map<String, String> run(final @Nullable Path entries) throws Exception {
    assertEquals(0, pit(entries), () -> log());
    return statuses(directory.resolve("report").resolve(StreamingResultListener.FILE));
  }

  private static Map<String, String> statuses(final Path file) throws Exception {
    final Map<String, String> statuses = new TreeMap<>();
    for (final Element mutant : mutants(file)) {
      assertEquals(null, statuses.put(text(mutant, "mutatedMethod"), mutant.getAttribute("status")));
    }
    return statuses;
  }

  private static List<Element> mutants(final Path file) throws Exception {
    final List<Element> mutants = new ArrayList<>();
    if (Files.exists(file)) {
      for (final String line : Files.readAllLines(file)) {
        mutants.add(DocumentBuilderFactory.newInstance()
                                          .newDocumentBuilder()
                                          .parse(new ByteArrayInputStream(line.getBytes(StandardCharsets.UTF_8)))
                                          .getDocumentElement());
      }
    }
    return mutants;
  }

  private static String text(final Element mutant, final String tag) {
    return mutant.getElementsByTagName(tag).item(0).getTextContent();
  }

  private int pit(final @Nullable Path entries) throws Exception {
    final Path classes = Files.createDirectories(directory.resolve("classes"));
    final Path sources = directory.resolve("source");
    final Path source = Files.createDirectories(sources.resolve("lone"));
    Files.writeString(source.resolve("Subject.java"), """
        package lone;
        public class Subject {
          public int marks(int x) { return x + 1; }
          public int ineffective(int x) { int unused = x + 1; return x; }
          public int covered(int x) { return x + 1; }
          public int untested(int x) { return x + 1; }
          public int known(int x) { int unused = x + 1; return x; }
        }
        """);
    Files.writeString(source.resolve("SubjectTest.java"), """
        package lone;
        import org.junit.Test;
        import java.nio.file.Files;
        import java.nio.file.Path;
        import java.nio.file.StandardOpenOption;
        import static org.junit.Assert.assertEquals;
        import static org.junit.Assert.assertFalse;
        public class SubjectTest {
          static boolean mark;
          @Test public void marks() {
            int actual = new Subject().marks(7);
            mark |= actual != 8;
            assertEquals(8, actual);
          }
          @Test public void ineffective() {
            assertEquals(7, new Subject().ineffective(7));
            assertFalse(mark);
          }
          @Test public void covered() throws Exception {
            int actual = new Subject().covered(7);
            if (actual != 8) {
              Files.writeString(Path.of("%s/covered"), ProcessHandle.current().pid() + "\\n",
                  StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
            if (!mark) assertEquals(8, actual);
          }
          @Test public void untested() { new Subject().untested(7); }
          @Test public void known() { assertEquals(7, new Subject().known(7)); }
        }
        """.formatted(directory));
    final String classpath = System.getProperty("pit.regression.classpath");
    assertEquals(0,
        ToolProvider.getSystemJavaCompiler()
                    .run(null, null, null, "-cp", classpath, "-d", classes.toString(),
                        source.resolve("Subject.java").toString(), source.resolve("SubjectTest.java").toString()));
    final List<String> command =
        new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m",
            "-javaagent:" + System.getProperty("pit.regression.agent")));
    if (entries != null) {
      command.add("-D" + LoneConfirmation.ENTRIES_PROPERTY + "=" + entries);
    }
    command.addAll(List.of("-cp", classpath, "org.pitest.mutationtest.commandline.MutationCoverageReport",
        "--reportDir", directory.resolve("report").toString(), "--sourceDirs", sources.toString(), "--targetClasses",
        "lone.Subject", "--targetTests", "lone.SubjectTest", "--classPath",
        classes + "," + Path.of(Assert.class.getProtectionDomain().getCodeSource().getLocation().toURI()) + ","
            + Path.of(Matcher.class.getProtectionDomain().getCodeSource().getLocation().toURI()),
        "--mutators", "MATH", "--threads", "2", "--outputFormats", "XML,STREAM", "--timestampedReports", "false",
        "--includeLaunchClasspath", "false"));
    final Process process = new ProcessBuilder(command).redirectErrorStream(true)
                                                       .redirectOutput(directory.resolve("pit.log").toFile())
                                                       .start();
    assertTrue(process.waitFor(60, TimeUnit.SECONDS), () -> log());
    return process.exitValue();
  }

  private String log() {
    try {
      return Files.readString(directory.resolve("pit.log"));
    } catch (final IOException error) {
      return error.toString();
    }
  }
}
