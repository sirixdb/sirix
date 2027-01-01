package io.sirix.query.startup;

import io.brackit.query.BrackitQueryContext;
import io.brackit.query.Query;
import io.brackit.query.compiler.CompileChain;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A program that has run a query of the engine alone gets the functions of Sirix afterwards. The
 * functions are registered once for a JVM, so the test needs one of its own.
 */
@Verifies("JAPI-322")
final class EngineUsedFirstTest {

  @TempDir
  Path directory;

  @Test
  void theFunctionsOfSirixComeFirst() throws Exception {
    final Path input = Files.writeString(directory.resolve("input.json"), "[1,2]");
    final Path output = directory.resolve("output");
    final ProcessBuilder builder =
        new ProcessBuilder(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx256m",
            "--enable-preview", "--add-modules=jdk.incubator.vector", "--enable-native-access=ALL-UNNAMED", "-cp",
            System.getProperty("java.class.path"), Program.class.getName(), directory.toString(), input.toString()));
    builder.redirectErrorStream(true).redirectOutput(output.toFile());
    final Process process = builder.start();
    assertTrue(process.waitFor(120, TimeUnit.SECONDS));
    final List<String> lines = Files.readAllLines(output);
    assertEquals(0, process.exitValue(), () -> String.join("\n", lines));
    assertEquals("[1,2]", lines.getLast());
  }

  static final class Program {
    public static void main(final String[] arguments) {
      new Query(new CompileChain(), "jn:parse('[1]')").evaluate(new BrackitQueryContext());
      try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(Path.of(arguments[0])).build();
          final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
        new Query(chain, "jn:load('db','numbers','" + Path.of(arguments[1]).toUri() + "')").evaluate(context);
        System.out.println();
        new Query(chain, "jn:doc('db','numbers')").serialize(context, System.out);
        System.out.println();
      }
    }
  }
}
