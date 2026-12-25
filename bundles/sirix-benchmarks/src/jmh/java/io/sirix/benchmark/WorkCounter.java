package io.sirix.benchmark;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Turns the counter that watches this process on and off, so that the start of the JVM and the
 * warm-up are not counted.
 *
 * <ul>
 * <li>{@code -Dsirix.count.perf=<control fifo>,<acknowledge fifo>}: the process runs under
 * {@code perf stat --delay=-1 --control=fifo:<control fifo>,<acknowledge fifo>}.</li>
 * <li>{@code -Dsirix.count.valgrind=<library>}: the process runs under
 * {@code valgrind --tool=callgrind --instr-atstart=no}; the library has the functions
 * {@code count_start} and {@code count_stop} that make the requests of {@code callgrind.h}. Each
 * stop writes one profile, so a process can count several operations one after the other.</li>
 * <li>Neither: nothing is counted.</li>
 * </ul>
 */
final class WorkCounter implements AutoCloseable {

  private final BufferedWriter control;
  private final BufferedReader acknowledge;
  private final MethodHandle start;
  private final MethodHandle stop;

  private WorkCounter(final BufferedWriter control, final BufferedReader acknowledge, final MethodHandle start,
      final MethodHandle stop) {
    this.control = control;
    this.acknowledge = acknowledge;
    this.start = start;
    this.stop = stop;
  }

  static WorkCounter open() throws IOException {
    final String perf = System.getProperty("sirix.count.perf");
    if (perf != null) {
      final String[] pipes = perf.split(",", 2);
      return new WorkCounter(Files.newBufferedWriter(Path.of(pipes[0])), Files.newBufferedReader(Path.of(pipes[1])),
          null, null);
    }
    final String library = System.getProperty("sirix.count.valgrind");
    if (library != null) {
      final SymbolLookup symbols = SymbolLookup.libraryLookup(Path.of(library), Arena.global());
      final Linker linker = Linker.nativeLinker();
      return new WorkCounter(null, null,
          linker.downcallHandle(symbols.find("count_start").orElseThrow(), FunctionDescriptor.ofVoid()),
          linker.downcallHandle(symbols.find("count_stop").orElseThrow(), FunctionDescriptor.ofVoid()));
    }
    return new WorkCounter(null, null, null, null);
  }

  void start() throws Exception {
    call(start, "enable");
  }

  void stop() throws Exception {
    call(stop, "disable");
  }

  private void call(final MethodHandle function, final String command) throws Exception {
    if (control != null) {
      control.write(command);
      control.write('\n');
      control.flush();
      final String answer = acknowledge.readLine();
      if (answer == null || !answer.contains("ack")) {
        throw new IllegalStateException("perf did not acknowledge " + command + ": " + answer);
      }
    } else if (function != null) {
      try {
        function.invokeExact();
      } catch (final Throwable e) {
        throw new IllegalStateException("The counter did not take " + command, e);
      }
    }
  }

  @Override
  public void close() throws IOException {
    if (control != null) {
      control.close();
      acknowledge.close();
    }
  }
}
