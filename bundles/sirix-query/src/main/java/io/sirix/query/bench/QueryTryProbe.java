package io.sirix.query.bench;

import com.sun.management.OperatingSystemMXBean;
import com.sun.management.ThreadMXBean;

import java.io.BufferedWriter;
import java.io.Closeable;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongSupplier;

/**
 * What one try of a benchmark query cost the whole process: wall-clock time, process CPU time (all
 * threads) and the bytes allocated on the heap by all threads, written as one JSON line per try.
 *
 * <p>
 * The nightly benchmark tier records these per query (spec/CONV-conventions.md, CONV-305 query
 * legs): the allocation is its judged figure, the two times are informational. A query runs on
 * several threads, so a thread-local counter would miss most of its work; the probe therefore reads
 * the JVM's total over all threads, live and exited, before and after the try. Whatever else runs
 * in the process during the try is counted too, which is why a query process runs nothing else.
 *
 * <p>
 * The process CPU time is read from {@code clock_gettime(CLOCK_PROCESS_CPUTIME_ID)} where the C
 * library offers it (Linux), in nanoseconds; elsewhere from the platform MXBean, whose Linux
 * implementation counts 10 ms clock ticks, too coarse for a query of a few milliseconds. The probe
 * refuses to start in a JVM that cannot count allocation or process CPU time, so that a night never
 * records a figure the platform could not measure. One line is written per {@link #begin()} and
 * {@link #end(int, int)} pair:
 *
 * <pre>
 *   {"query":3,"try":2,"wall_ns":81234567,"cpu_ns":301234567,"alloc_bytes":1048576}
 * </pre>
 *
 * Not thread-safe: one query thread drives it.
 */
public final class QueryTryProbe implements Closeable {

  private static final int LINE_CHARS = 96;

  /** {@code CLOCK_PROCESS_CPUTIME_ID} of Linux's {@code <time.h>}. */
  private static final int CLOCK_PROCESS_CPUTIME_ID = 2;

  private static final long NANOS_PER_SECOND = 1_000_000_000L;

  private final BufferedWriter out;
  private final LongSupplier allocatedBytes;
  private final LongSupplier cpuNanos;
  private final LongSupplier wallNanos;
  private final StringBuilder line = new StringBuilder(LINE_CHARS);

  private long allocated0;
  private long cpu0;
  private long wall0;
  private boolean open;

  private QueryTryProbe(final BufferedWriter out, final LongSupplier allocatedBytes, final LongSupplier cpuNanos,
      final LongSupplier wallNanos) {
    this.out = out;
    this.allocatedBytes = allocatedBytes;
    this.cpuNanos = cpuNanos;
    this.wallNanos = wallNanos;
  }

  /**
   * A probe over this JVM's counters, writing to {@code file} (created or truncated).
   *
   * @throws IllegalStateException when the JVM cannot count allocated bytes over all threads or
   *         process CPU time
   */
  public static QueryTryProbe open(final Path file) throws IOException {
    Objects.requireNonNull(file, "file");
    if (!(ManagementFactory.getThreadMXBean() instanceof ThreadMXBean threads)
        || !threads.isThreadAllocatedMemorySupported()) {
      throw new IllegalStateException("this JVM cannot count allocated bytes; the query probe needs it");
    }
    // Switched on whatever its state: a JVM may start with the counting off.
    threads.setThreadAllocatedMemoryEnabled(true);
    final LongSupplier cpu = processCpuClock().orElseGet(QueryTryProbe::mxBeanCpuClock);
    return open(file, threads::getTotalThreadAllocatedBytes, cpu, System::nanoTime);
  }

  /** The platform's process CPU time, where the C library's clock is not offered. */
  static LongSupplier mxBeanCpuClock() {
    // -1 is the platform's answer when it cannot read the time.
    if (!(ManagementFactory.getOperatingSystemMXBean() instanceof OperatingSystemMXBean system)
        || system.getProcessCpuTime() == -1L) {
      throw new IllegalStateException("this JVM cannot read the process CPU time; the query probe needs it");
    }
    return system::getProcessCpuTime;
  }

  /**
   * The process CPU clock of the C library, in nanoseconds; empty when it is not offered (not Linux,
   * or no {@code clock_gettime}). A call that fails throws {@link IllegalStateException}, which fails
   * the try that read it.
   */
  static Optional<LongSupplier> processCpuClock() {
    if (!System.getProperty("os.name", "").startsWith("Linux")) {
      return Optional.empty();
    }
    final Linker linker = Linker.nativeLinker();
    final Optional<MemorySegment> symbol = linker.defaultLookup().find("clock_gettime");
    if (symbol.isEmpty()) {
      return Optional.empty();
    }
    final MethodHandle clockGettime = linker.downcallHandle(symbol.get(),
        FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT, ValueLayout.ADDRESS));
    // struct timespec { time_t tv_sec; long tv_nsec; }: two 64-bit fields on the 64-bit Linux ABIs.
    // Allocated once, so that reading the clock allocates nothing on the heap.
    final MemorySegment timespec = Arena.global().allocate(ValueLayout.JAVA_LONG, 2);
    final LongSupplier clock = () -> {
      final int status;
      try {
        status = (int) clockGettime.invokeExact(CLOCK_PROCESS_CPUTIME_ID, timespec);
      } catch (final Throwable error) {
        throw new IllegalStateException("clock_gettime failed", error);
      }
      if (status != 0) {
        throw new IllegalStateException("clock_gettime(CLOCK_PROCESS_CPUTIME_ID) returned " + status);
      }
      return timespec.getAtIndex(ValueLayout.JAVA_LONG, 0) * NANOS_PER_SECOND
          + timespec.getAtIndex(ValueLayout.JAVA_LONG, 1);
    };
    return Optional.of(clock);
  }

  /** A probe over the given counters; for tests, which substitute counters they control. */
  static QueryTryProbe open(final Path file, final LongSupplier allocatedBytes, final LongSupplier cpuNanos,
      final LongSupplier wallNanos) throws IOException {
    Objects.requireNonNull(file, "file");
    final Path parent = file.toAbsolutePath().getParent();
    if (parent != null) {
      Files.createDirectories(parent);
    }
    return new QueryTryProbe(Files.newBufferedWriter(file, StandardCharsets.UTF_8),
        Objects.requireNonNull(allocatedBytes, "allocatedBytes"), Objects.requireNonNull(cpuNanos, "cpuNanos"),
        Objects.requireNonNull(wallNanos, "wallNanos"));
  }

  /** Reads the counters at the start of a try. */
  public void begin() {
    if (open) {
      throw new IllegalStateException("a try is already open");
    }
    open = true;
    // The allocation counter last at the start and first at the end, so that reading the clocks is
    // never counted as the query's allocation.
    cpu0 = cpuNanos.getAsLong();
    wall0 = wallNanos.getAsLong();
    allocated0 = allocatedBytes.getAsLong();
  }

  /**
   * Reads the counters at the end of a try and writes its line.
   *
   * @param query the query's index in its suite
   * @param tryNumber the try, from 1
   * @throws IllegalStateException when no try is open or a counter went backwards
   */
  public void end(final int query, final int tryNumber) throws IOException {
    final long allocated = allocatedBytes.getAsLong() - allocated0;
    final long wall = wallNanos.getAsLong() - wall0;
    final long cpu = cpuNanos.getAsLong() - cpu0;
    if (!open) {
      throw new IllegalStateException("no try is open");
    }
    open = false;
    if (tryNumber < 1) {
      throw new IllegalArgumentException("tries are counted from 1, got " + tryNumber);
    }
    if (wall < 0 || cpu < 0 || allocated < 0) {
      throw new IllegalStateException(String.format(Locale.ROOT,
          "a counter went backwards in q%d try %d: wall %d ns, cpu %d ns, allocated %d bytes", query, tryNumber, wall,
          cpu, allocated));
    }
    line.setLength(0);
    line.append("{\"query\":")
        .append(query)
        .append(",\"try\":")
        .append(tryNumber)
        .append(",\"wall_ns\":")
        .append(wall)
        .append(",\"cpu_ns\":")
        .append(cpu)
        .append(",\"alloc_bytes\":")
        .append(allocated)
        .append("}\n");
    out.append(line);
    out.flush();
  }

  /** Forgets an open try that failed, so that the next {@link #begin()} starts afresh. */
  public void abandon() {
    open = false;
  }

  @Override
  public void close() throws IOException {
    out.close();
  }
}
