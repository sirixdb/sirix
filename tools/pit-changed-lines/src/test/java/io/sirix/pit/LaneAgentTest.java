package io.sirix.pit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.IllegalClassFormatException;
import java.lang.instrument.Instrumentation;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;

/**
 * CONV-205: the lane's agent, started in this JVM as each PIT process starts it. The virtual
 * machine is replaced by one that loads PIT's classes when the agent asks for them; the changed
 * classes then run, and what they do is compared with what the requirement says.
 */
final class LaneAgentTest {
  private static final String LIMITS = "org.pitest.reloc.asm.ComputeLimits";
  private static final String COVERAGE = "org.pitest.coverage.CoverageTransformer";
  private static final String EXECUTOR = "org.pitest.mutationtest.execute.MutationAnalysisExecutor";

  @TempDir
  private Path directory;

  @Test
  void everyLimitOnOperationsIsRaisedAndTheLimitOnMemoryStays() throws Exception {
    final LoadingMachine machine = new LoadingMachine(LIMITS, COVERAGE, EXECUTOR);
    LaneAgent.premain(directory.resolve("record.tsv").toString(), machine.instrumentation());
    assertEquals(Set.of(LIMITS, COVERAGE, EXECUTOR), machine.changed.keySet());
    assertEquals(Set.of(), machine.installed, "no transformer stays behind");

    final Class<?> limits = machine.load(LIMITS);
    final Constructor<?> constructor = limits.getDeclaredConstructor(int.class, long.class);
    constructor.setAccessible(true);
    assertEquals(100_000_000_000L, remaining(constructor.newInstance(10_485_760, 100_000_000L), "remainingOperations"));
    assertEquals(200_000_000_000L,
        remaining(constructor.newInstance(10_485_760, 200_000_000_000L), "remainingOperations"),
        "a higher limit stays");
    assertEquals(10_485_760L, remaining(constructor.newInstance(10_485_760, 100_000_000L), "remainingBytes"));
  }

  @Test
  void aClassPitCannotInstrumentIsRecordedAndStillFails() throws Exception {
    final Path record = directory.resolve("report/record.tsv");
    final LoadingMachine machine = new LoadingMachine(LIMITS, COVERAGE, EXECUTOR);
    LaneAgent.premain(record.toString(), machine.instrumentation());
    assertEquals("", Files.readString(record), "a process that started has a record, empty at first");

    final Predicate<String> included = name -> !name.startsWith("other/");
    final ClassFileTransformer coverage =
        (ClassFileTransformer) machine.load(COVERAGE).getConstructor(Predicate.class).newInstance(included);
    final byte[] noClass = new byte[16];
    final ClassLoader loader = getClass().getClassLoader();
    final Exception failure =
        assertThrows(RuntimeException.class, () -> coverage.transform(loader, "a/B$C", null, null, noClass));
    coverage.transform(loader, "other/Class", null, null, noClass);
    assertEquals(List.of("a.B$C\t" + failure.toString().replaceAll("\\s+", " ")), Files.readAllLines(record));

    // A lost record must stay lost: the reporter takes a missing file for "not measured".
    Files.delete(record);
    final UncheckedIOException lost =
        assertThrows(UncheckedIOException.class, () -> coverage.transform(loader, "a/B", null, null, noClass));
    assertInstanceOf(IOException.class, lost.getCause());
    assertTrue(Files.notExists(record));
  }

  @ParameterizedTest
  @NullAndEmptySource
  void withoutAFileOnlyTheRecordIsLeftOut(final @Nullable String argument) throws Exception {
    final LoadingMachine machine = new LoadingMachine(LIMITS, COVERAGE, EXECUTOR);
    LaneAgent.premain(argument, machine.instrumentation());
    assertEquals(Set.of(LIMITS, EXECUTOR), machine.changed.keySet());
  }

  @Test
  void aProcessInWhichAnAdapterDoesNotTakeEffectDoesNotStart() {
    final String record = directory.resolve("record.tsv").toString();
    for (final LoadingMachine machine : List.of(new LoadingMachine(COVERAGE, EXECUTOR),
        new LoadingMachine(LIMITS, EXECUTOR), new LoadingMachine(LIMITS, COVERAGE))) {
      final Instrumentation instrumentation = machine.instrumentation();
      assertThrows(IllegalStateException.class, () -> LaneAgent.premain(record, instrumentation));
    }
  }

  private static long remaining(final Object limits, final String name) throws ReflectiveOperationException {
    final Field field = limits.getClass().getDeclaredField(name);
    field.setAccessible(true);
    return ((Number) field.get(limits)).longValue();
  }

  /** Hands the given classes, in their released form, to each transformer as loading them would. */
  private static final class LoadingMachine {
    private final List<String> loaded;
    private final Set<Object> installed = new HashSet<>();
    private final Map<String, byte[]> changed = new HashMap<>();

    LoadingMachine(final String... loaded) {
      this.loaded = List.of(loaded);
    }

    Instrumentation instrumentation() {
      return (Instrumentation) Proxy.newProxyInstance(LaneAgentTest.class.getClassLoader(),
          new Class<?>[] {Instrumentation.class}, (proxy, method, arguments) -> switch (method.getName()) {
            case "addTransformer" -> {
              installed.add(arguments[0]);
              transform((ClassFileTransformer) arguments[0]);
              yield null;
            }
            case "removeTransformer" -> installed.remove(arguments[0]);
            default -> throw new UnsupportedOperationException(method.getName());
          });
    }

    private void transform(final ClassFileTransformer transformer) throws IOException, IllegalClassFormatException {
      for (final String name : loaded) {
        final byte[] result = transformer.transform(null, name.replace('.', '/'), null, null, released(name));
        if (result != null) {
          changed.put(name, result);
        }
      }
    }

    private static byte[] released(final String name) throws IOException {
      try (InputStream stream = LaneAgentTest.class.getResourceAsStream('/' + name.replace('.', '/') + ".class")) {
        assertNotNull(stream, name);
        return stream.readAllBytes();
      }
    }

    /** The changed class, in a loader that takes everything else from this JVM. */
    Class<?> load(final String name) throws ClassNotFoundException {
      final byte[] bytes = Objects.requireNonNull(changed.get(name), name);
      return new ClassLoader(LaneAgentTest.class.getClassLoader()) {
        @Override
        protected Class<?> loadClass(final String wanted, final boolean resolve) throws ClassNotFoundException {
          return wanted.equals(name)
              ? defineClass(name, bytes, 0, bytes.length)
              : super.loadClass(wanted, resolve);
        }
      }.loadClass(name);
    }
  }
}
