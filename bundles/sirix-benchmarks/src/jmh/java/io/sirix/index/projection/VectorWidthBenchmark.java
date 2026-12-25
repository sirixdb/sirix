/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import com.sun.management.ThreadMXBean;
import jdk.incubator.vector.ByteVector;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.results.RunResult;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.VerboseMode;

import java.io.IOException;
import java.io.PrintStream;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;

/**
 * The engine's kernels at 128, 256 and 512 bits and as a plain loop (CONV-311).
 *
 * <p>
 * {@link #main} runs whole rounds. In a round every case runs in all its forms directly after one
 * another, each form in its own JVM, and the first form changes from round to round, so that drift of a
 * shared machine does not fall on one form. A form whose vectors the processor does not have is left
 * out. The output is one line per measurement, {@code TIME round case form nanoseconds}, for
 * {@code vector_width_report.py}, which prints ratios within a round only.
 *
 * <p>
 * {@code main count} warms the cases up and prints the bytes each call allocates. Under
 * {@code scripts/stepcount.c} it also yields the instructions of each call.
 *
 * <p>
 * {@code main check} builds every case, which compares each kernel with its loop, and measures nothing.
 *
 * <pre>
 *   java -jar sirix-benchmarks-jmh.jar VectorWidthBenchmark -p name=countPlain-1023-a   # one case with JMH
 *   java -cp sirix-benchmarks-jmh.jar io.sirix.index.projection.VectorWidthBenchmark rounds 3 '.*'
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 4, time = 150, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 3, time = 100, timeUnit = TimeUnit.MILLISECONDS)
@State(Scope.Thread)
public class VectorWidthBenchmark {

  /** Calls of one warm-up round, and calls in the window whose instructions are counted. */
  private static final int CALLS = 32;
  private static final int COUNTED_CALLS = 2;
  private static final int WARM_UP_ROUNDS = 1000;
  /** A form that runs in the Vector API's Java code is so slow that its warm-up ends by time. */
  private static final long WARM_UP_NANOS = TimeUnit.SECONDS.toNanos(2);
  private static final int MEASURED_CALLS = 2_000;
  /** Calls longer than this run in Java code; single-stepping them would take minutes and say no more. */
  private static final long LONGEST_COUNTED_NANOS = TimeUnit.MICROSECONDS.toNanos(20);
  /** Marks a counted window for stepcount: a system call that changes nothing. */
  private static final int WINDOW_START = 1234;
  private static final int WINDOW_END = 1235;

  @Param("countPlain-1023-a")
  public String name;

  private Arena arena;
  private LongSupplier vector;
  private LongSupplier loop;

  @Setup
  public void setUp() {
    arena = Arena.ofShared();
    final VectorWidthKernels.Case built = VectorWidthKernels.create(name, arena);
    vector = built.vector();
    loop = built.loop();
  }

  @TearDown
  public void tearDown() {
    arena.close();
  }

  @Benchmark
  @Fork(value = 1, jvmArgsAppend = {"-XX:ObjectAlignmentInBytes=64"})
  public long loop() {
    return loop.getAsLong();
  }

  @Benchmark
  @Fork(value = 1, jvmArgsAppend = {"-XX:ObjectAlignmentInBytes=64", "-XX:MaxVectorSize=16"})
  public long width128() {
    return vector.getAsLong();
  }

  @Benchmark
  @Fork(value = 1, jvmArgsAppend = {"-XX:ObjectAlignmentInBytes=64", "-XX:MaxVectorSize=32"})
  public long width256() {
    return vector.getAsLong();
  }

  @Benchmark
  @Fork(value = 1, jvmArgsAppend = {"-XX:ObjectAlignmentInBytes=64", "-XX:MaxVectorSize=64"})
  public long width512() {
    return vector.getAsLong();
  }

  /** The loop that the engine itself runs instead of the vectors, where the kernel has one. */
  @Benchmark
  @Fork(value = 1, jvmArgsAppend = {"-XX:ObjectAlignmentInBytes=64"})
  public long scalar() {
    return VectorWidthKernels.withoutVectors(vector);
  }

  @Benchmark
  @Fork(value = 1, jvmArgsAppend = {"-XX:ObjectAlignmentInBytes=64", "-Dsirix.bench.pinnedBits=128"})
  public long pinned128() {
    return vector.getAsLong();
  }

  @Benchmark
  @Fork(value = 1, jvmArgsAppend = {"-XX:ObjectAlignmentInBytes=64", "-Dsirix.bench.pinnedBits=256"})
  public long pinned256() {
    return vector.getAsLong();
  }

  /** The forms of a case that this processor can run. */
  private static List<String> forms(final String name, final int nativeBits) {
    final List<String> forms = new ArrayList<>(List.of("loop"));
    if (VectorWidthKernels.hasOwnLoop(name)) {
      forms.add("scalar");
    }
    final boolean pinned = VectorWidthKernels.pinnedCases().contains(name);
    for (int bits = 128; bits <= nativeBits; bits <<= 1) {
      forms.add("width" + bits);
      if (pinned && bits < nativeBits) {
        forms.add("pinned" + bits);
      }
    }
    return forms;
  }

  public static void main(final String[] arguments) throws Throwable {
    if (arguments.length == 3 && arguments[0].equals("rounds")) {
      rounds(Integer.parseInt(arguments[1]), Pattern.compile(arguments[2]));
    } else if (arguments.length == 3 && arguments[0].equals("count")) {
      count(arguments[1], Pattern.compile(arguments[2]));
    } else if (arguments.length == 1 && arguments[0].equals("check")) {
      try (Arena arena = Arena.ofShared()) {
        for (final String name : VectorWidthKernels.cases()) {
          VectorWidthKernels.create(name, arena);
        }
      }
    } else {
      throw new IllegalArgumentException("usage: check | rounds <number> <cases> | count <form> <cases>");
    }
  }

  private static void rounds(final int number, final Pattern selection) throws RunnerException, IOException {
    final PrintStream out = System.out;
    final int nativeBits = ByteVector.SPECIES_PREFERRED.vectorBitSize();
    out.println("PREFERRED " + nativeBits);
    for (int round = 0; round < number; round++) {
      for (final String name : VectorWidthKernels.cases()) {
        if (!selection.matcher(name).matches()) {
          continue;
        }
        final List<String> forms = forms(name, nativeBits);
        for (int i = 0; i < forms.size(); i++) {
          final String form = forms.get((i + round) % forms.size());
          final RunResult result = new Runner(new OptionsBuilder().include(
              "^" + Pattern.quote(VectorWidthBenchmark.class.getName() + "." + form) + "$")
                                                                  .param("name", name)
                                                                  .verbosity(VerboseMode.SILENT)
                                                                  .shouldFailOnError(true)
                                                                  .build()).runSingle();
          out.println("TIME " + (round + 1) + " " + name + " " + form + " " + result.getPrimaryResult().getScore());
        }
      }
    }
  }

  private static void count(final String form, final Pattern selection) throws Throwable {
    final Linker linker = Linker.nativeLinker();
    final MethodHandle mark = linker.downcallHandle(linker.defaultLookup().find("getpriority").orElseThrow(),
        FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.JAVA_INT));
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final LongSupplier empty = () -> 0L;
    long sink = 0L;
    // The first calls link the system call and compile the loop; no window may contain that.
    for (int i = 0; i < WARM_UP_ROUNDS * CALLS; i++) {
      sink += (int) mark.invokeExact(0, 0);
      sink += call(empty, 1);
    }
    try (Arena arena = Arena.ofShared()) {
      final List<String> names = VectorWidthKernels.cases();
      for (int id = 0; id < names.size(); id++) {
        final String name = names.get(id);
        if (!selection.matcher(name).matches()) {
          continue;
        }
        final VectorWidthKernels.Case built = VectorWidthKernels.create(name, arena);
        if (form.equals("scalar") && !VectorWidthKernels.hasOwnLoop(name)) {
          continue;
        }
        final LongSupplier vector = built.vector();
        final LongSupplier kernel = switch (form) {
          case "loop" -> built.loop();
          case "scalar" -> () -> VectorWidthKernels.withoutVectors(vector);
          default -> vector;
        };
        final long warmUpEnd = System.nanoTime() + WARM_UP_NANOS;
        for (int i = 0; i < WARM_UP_ROUNDS && System.nanoTime() < warmUpEnd; i++) {
          sink += call(kernel, CALLS);
        }
        final long start = System.nanoTime();
        final long before = threads.getCurrentThreadAllocatedBytes();
        sink += call(kernel, MEASURED_CALLS);
        final long after = threads.getCurrentThreadAllocatedBytes();
        final long nanosPerCall = (System.nanoTime() - start) / MEASURED_CALLS;
        final long idle = threads.getCurrentThreadAllocatedBytes() - after;
        System.out.println("BYTES " + name + " " + form + " " + (after - before - idle) / (double) MEASURED_CALLS);
        if (nanosPerCall > LONGEST_COUNTED_NANOS) {
          continue;
        }
        // stepcount prints the instructions of each window; the empty one is the cost of the marks. The
        // first pass brings in what only a first window needs, and the second one replaces its lines.
        for (int pass = 0; pass < 2; pass++) {
          sink += (int) mark.invokeExact(WINDOW_START, 2 * id);
          sink += call(empty, COUNTED_CALLS);
          sink += (int) mark.invokeExact(WINDOW_END, 2 * id);
          sink += (int) mark.invokeExact(WINDOW_START, 2 * id + 1);
          sink += call(kernel, COUNTED_CALLS);
          sink += (int) mark.invokeExact(WINDOW_END, 2 * id + 1);
        }
        System.out.println("CASE " + id + " " + name + " " + form + " " + COUNTED_CALLS);
      }
    }
    System.out.println("SINK " + sink);
  }

  private static long call(final LongSupplier kernel, final int calls) {
    long sink = 0L;
    for (int i = 0; i < calls; i++) {
      sink += kernel.getAsLong();
    }
    return sink;
  }
}
