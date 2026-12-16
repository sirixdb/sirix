package io.sirix.query.bench;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.sun.management.ThreadMXBean;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.function.LongSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** The per-try probe the nightly tier's query legs read (CONV-305 Query legs). */
final class QueryTryProbeTest {

  /** A counter that returns the next of its values on every read. */
  private static final class Counter implements LongSupplier {
    private final long[] values;
    private int next;

    Counter(final long... values) {
      this.values = values;
    }

    @Override
    public long getAsLong() {
      return values[next++];
    }
  }

  @Test
  void writesOneLineOfDifferencesPerTry(@TempDir final Path directory) throws IOException {
    final Path file = directory.resolve("probe").resolve("q.jsonl");
    try (QueryTryProbe probe = QueryTryProbe.open(file, new Counter(100, 150, 150, 1_150), new Counter(10, 40, 40, 41),
        new Counter(1_000, 1_007, 1_007, 1_010))) {
      probe.begin();
      probe.end(3, 1);
      // Each line is on disk when its try ends: a runner stopped later keeps the tries it finished.
      assertEquals(1, Files.readAllLines(file, StandardCharsets.UTF_8).size());
      probe.begin();
      probe.end(3, 2);
    }
    assertEquals(
        List.of("{\"query\":3,\"try\":1,\"wall_ns\":7,\"cpu_ns\":30,\"alloc_bytes\":50}",
            "{\"query\":3,\"try\":2,\"wall_ns\":3,\"cpu_ns\":1,\"alloc_bytes\":1000}"),
        Files.readAllLines(file, StandardCharsets.UTF_8));
  }

  @Test
  void readsTheAllocationCounterInsideTheClockReads(@TempDir final Path directory) throws IOException {
    final StringBuilder order = new StringBuilder();
    try (QueryTryProbe probe = QueryTryProbe.open(directory.resolve("q.jsonl"), () -> {
      order.append('a');
      return 0L;
    }, () -> {
      order.append('c');
      return 0L;
    }, () -> {
      order.append('w');
      return 0L;
    })) {
      probe.begin();
      probe.end(1, 1);
    }
    // Reading a clock is never counted as the query's allocation.
    assertEquals("cwaawc", order.toString());
  }

  @Test
  void refusesATryThatIsNotOpenOrIsOpenTwice(@TempDir final Path directory) throws IOException {
    try (QueryTryProbe probe = QueryTryProbe.open(directory.resolve("q.jsonl"), () -> 0L, () -> 0L, () -> 0L)) {
      assertThrows(IllegalStateException.class, () -> probe.end(1, 1));
      probe.begin();
      assertThrows(IllegalStateException.class, probe::begin);
      probe.abandon();
      probe.begin();
      probe.end(1, 1);
    }
  }

  @Test
  void refusesATryNumberBelowOne(@TempDir final Path directory) throws IOException {
    try (QueryTryProbe probe = QueryTryProbe.open(directory.resolve("q.jsonl"), () -> 0L, () -> 0L, () -> 0L)) {
      probe.begin();
      assertThrows(IllegalArgumentException.class, () -> probe.end(1, 0));
    }
  }

  @Test
  void refusesACounterThatWentBackwards(@TempDir final Path directory) throws IOException {
    for (final int backwards : new int[] {0, 1, 2}) {
      final long[][] counters = {{5, 5}, {5, 5}, {5, 5}};
      counters[backwards][1] = 4;
      try (QueryTryProbe probe = QueryTryProbe.open(directory.resolve("q" + backwards + ".jsonl"),
          new Counter(counters[0]), new Counter(counters[1]), new Counter(counters[2]))) {
        probe.begin();
        final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> probe.end(2, 1));
        assertTrue(failure.getMessage().contains("q2 try 1"), failure.getMessage());
      }
      assertEquals(0L, Files.size(directory.resolve("q" + backwards + ".jsonl")));
    }
  }

  @Test
  void theProcessClockOfTheCLibraryCountsNanosecondsOfThisProcess() {
    assumeTrue(System.getProperty("os.name", "").startsWith("Linux"), "CLOCK_PROCESS_CPUTIME_ID is read on Linux");
    final Optional<LongSupplier> clock = QueryTryProbe.processCpuClock();
    assertTrue(clock.isPresent());
    final long before = clock.get().getAsLong();
    long spin = 0;
    final long until = System.nanoTime() + 20_000_000L;
    while (System.nanoTime() < until) {
      spin++;
    }
    final long spent = clock.get().getAsLong() - before;
    assertTrue(spin > 0);
    // 20 ms of spinning on this thread, measured finer than the 10 ms tick of the platform MXBean.
    assertTrue(spent >= 15_000_000L && spent % 10_000_000L != 0, "process CPU time spent: " + spent);
  }

  @Test
  void aClosedProbeWritesNoFurtherLine(@TempDir final Path directory) throws IOException {
    final Path file = directory.resolve("q.jsonl");
    final QueryTryProbe probe =
        QueryTryProbe.open(file, new Counter(0, 1, 1, 2), new Counter(0, 1, 1, 2), new Counter(0, 1, 1, 2));
    probe.begin();
    probe.end(1, 1);
    probe.close();
    probe.begin();
    assertThrows(IOException.class, () -> probe.end(1, 2));
    assertEquals(1, Files.readAllLines(file, StandardCharsets.UTF_8).size());
  }

  @Test
  void bothProcessClocksReadTheSameCpuTimeOfThisProcess() {
    assumeTrue(System.getProperty("os.name", "").startsWith("Linux"), "CLOCK_PROCESS_CPUTIME_ID is read on Linux");
    final LongSupplier library = QueryTryProbe.processCpuClock().orElseThrow();
    final LongSupplier platform = QueryTryProbe.mxBeanCpuClock();
    // Past the first second of CPU time, so that the seconds of the C library's timespec count too.
    long spin = 0;
    while (platform.getAsLong() < 1_200_000_000L) {
      spin++;
    }
    assertTrue(spin >= 0);
    final long before = library.getAsLong();
    final long platformReading = platform.getAsLong();
    final long after = library.getAsLong();
    // The platform rounds to its tick; the two readings of one process agree within it.
    final long tick = 20_000_000L;
    assertTrue(platformReading >= before - tick && platformReading <= after + tick,
        "library " + before + ".." + after + " ns, platform " + platformReading + " ns");
  }

  @Test
  void countsAllocationEvenWhenTheJvmHadItSwitchedOff(@TempDir final Path directory) throws IOException {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    threads.setThreadAllocatedMemoryEnabled(false);
    try {
      final Path file = directory.resolve("q.jsonl");
      try (QueryTryProbe probe = QueryTryProbe.open(file)) {
        assertTrue(threads.isThreadAllocatedMemoryEnabled());
        probe.begin();
        final byte[] allocated = new byte[1 << 20];
        allocated[allocated.length - 1] = 1;
        probe.end(4, 1);
      }
      final String line = Files.readString(file, StandardCharsets.UTF_8);
      final long bytes = Long.parseLong(line.substring(line.indexOf("\"alloc_bytes\":") + 14, line.indexOf('}')));
      assertTrue(bytes >= 1 << 20, line);
    } finally {
      threads.setThreadAllocatedMemoryEnabled(true);
    }
  }

  @Test
  void opensOverThisJvmsCounters(@TempDir final Path directory) throws IOException {
    final Path file = directory.resolve("q.jsonl");
    try (QueryTryProbe probe = QueryTryProbe.open(file)) {
      probe.begin();
      final byte[] allocated = new byte[1 << 20];
      allocated[allocated.length - 1] = 1;
      probe.end(4, 1);
    }
    final String line = Files.readString(file, StandardCharsets.UTF_8);
    final long bytes = Long.parseLong(line.substring(line.indexOf("\"alloc_bytes\":") + 14, line.indexOf('}')));
    assertTrue(bytes >= 1 << 20, line);
  }
}
