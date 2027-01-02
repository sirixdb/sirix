package io.sirix.query;

import io.brackit.query.BrackitQueryContext;
import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.function.json.JSONParser;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-817: a query calls the function of Sirix where Brackit has one of the same name, too. What
 * comes first in the process decides the order of their one table, so each case has its own.
 */
@Verifies("QRY-817")
final class FunctionPrecedenceTest {

  /** What the process does before its first {@link SirixCompileChain}. */
  enum Before {
    NOTHING {
      @Override
      void run() {}
    },
    BRACKIT_QUERY {
      @Override
      void run() {
        new Query("jn:size([1, 2])").evaluate(new BrackitQueryContext());
      }
    },
    REFUSED_JSON {
      @Override
      void run() {
        try {
          new JSONParser("{\"broken").parse();
        } catch (final QueryException expected) {
          return;
        }
        throw new AssertionError("broken JSON was parsed");
      }
    };

    abstract void run();
  }

  @ParameterizedTest
  @EnumSource(Before.class)
  void theLoadOfSirixIsCalled(final Before before, @TempDir final Path directory) throws Exception {
    final Path log = directory.resolve("log");
    final ProcessBuilder builder = new ProcessBuilder(
        Path.of(System.getProperty("java.home"), "bin", "java").toString(), "--add-modules=jdk.incubator.vector",
        "--enable-native-access=ALL-UNNAMED", "-Xmx512m", "-Djava.io.tmpdir=" + directory, "-cp", System.getProperty(
            "java.class.path"),
        Child.class.getName(), before.name(), directory.toString()).redirectErrorStream(true)
                                                                   .redirectOutput(log.toFile());
    builder.environment().keySet().removeAll(List.of("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS"));
    final Process process = builder.start();
    try {
      assertTrue(process.waitFor(60, TimeUnit.SECONDS), "the process did not end");
      assertEquals(0, process.exitValue(), () -> read(log));
    } finally {
      process.destroyForcibly().waitFor();
    }
  }

  private static String read(final Path log) {
    try {
      return Files.readString(log);
    } catch (final IOException e) {
      return e.toString();
    }
  }

  /** The program of the process. */
  public static final class Child {

    private Child() {}

    public static void main(final String[] arguments) throws Exception {
      Before.valueOf(arguments[0]).run();
      final Path directory = Path.of(arguments[1]);
      final Path first = Files.writeString(directory.resolve("first.json"), "{\"value\":1}");
      final Path second = Files.writeString(directory.resolve("second.json"), "{\"value\":2}");
      try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory.resolve("store")).build();
          final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
          final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
        new Query(chain, "jn:load('db',(),('" + first + "','" + second + "'))").execute(context);
        final ByteArrayOutputStream answer = new ByteArrayOutputStream();
        new Query(chain, "jn:doc('db','resource1').value, jn:doc('db','resource2').value").serialize(context,
            new PrintStream(answer));
        assertEquals("1 2", answer.toString(StandardCharsets.UTF_8));
      }
    }
  }
}
