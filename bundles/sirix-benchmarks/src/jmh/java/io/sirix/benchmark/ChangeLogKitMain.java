package io.sirix.benchmark;

import com.sun.management.ThreadMXBean;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.io.OutputStream;
import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;

/**
 * The untimed parts of {@code change-log-timing.sh}: build a store, print the answers of every
 * read, and count what one operation does.
 *
 * <p>
 * With {@code -Dsirix.changeLog.perfControl} and {@code -Dsirix.changeLog.perfAck} naming the two
 * pipes of {@code perf stat --control}, the counters run only while the counted operations run.
 * Preparations and warm-up are left out.
 * </p>
 */
public final class ChangeLogKitMain {
  private static final String USAGE = """
      build <store> <records> <revisions>
      answers <store>
      count <store> <operation> <operations> <warm-up operations>
      operations steps|reads|cold|writes""";

  private ChangeLogKitMain() {}

  public static void main(final String[] args) throws IOException {
    if (args.length == 4 && args[0].equals("build")) {
      ChangeLogStoreOperations.build(Path.of(args[1]), Integer.parseInt(args[2]), Integer.parseInt(args[3]));
    } else if (args.length == 2 && args[0].equals("answers")) {
      answers(Path.of(args[1]));
    } else if (args.length == 5 && args[0].equals("count")) {
      count(Path.of(args[1]), args[2], positive(args[3]), positive(args[4]));
    } else if (args.length == 2 && args[0].equals("operations")) {
      operations(args[1]);
    } else {
      throw new IllegalArgumentException("Usage:\n" + USAGE);
    }
  }

  private static int positive(final String number) {
    final int value = Integer.parseInt(number);
    if (value < 1) {
      throw new IllegalArgumentException("Not a positive number: " + number);
    }
    return value;
  }

  private static void operations(final String group) {
    if (group.equals("steps")) {
      ChangeLogOperations.NAMES.forEach(System.out::println);
      return;
    }
    for (final String name : ChangeLogStoreOperations.NAMES) {
      final String belongs = name.startsWith("cold")
          ? "cold"
          : name.startsWith("warm") || name.startsWith("uncached")
              ? "reads"
              : "writes";
      if (belongs.equals(group)) {
        System.out.println(name);
      }
    }
  }

  /** One line per read: its name, whether the aggregates answered it, and the answer. */
  private static void answers(final Path store) {
    for (final String name : ChangeLogStoreOperations.NAMES) {
      if (name.startsWith("warm")) {
        final long before = ChangeLogStoreOperations.served();
        try (ChangeLogStoreOperations operation = new ChangeLogStoreOperations(store, name)) {
          operation.run();
          System.out.println(name + " aggregates=" + (ChangeLogStoreOperations.served() - before) + " "
              + operation.answer().replaceAll("\\s+", " "));
        }
      }
    }
  }

  private static void count(final Path store, final String name, final int operations, final int warm)
      throws IOException {
    if (ChangeLogOperations.NAMES.contains(name)) {
      final Path directory = store.resolve("steps-" + ProcessHandle.current().pid());
      try (ChangeLogOperations operation = new ChangeLogOperations(directory, name)) {
        final Count count = new Count();
        for (int i = 0; i < warm; i++) {
          operation.run();
        }
        count.start();
        long slots = 0;
        for (int i = 0; i < operations; i++) {
          operation.run();
          slots += operation.slotsWritten();
        }
        count.stop();
        print(name, operations, count, slots, operation.slabBytes());
      }
      return;
    }
    try (ChangeLogStoreOperations operation = new ChangeLogStoreOperations(store, name)) {
      final Count count = new Count();
      for (int i = 0; i < warm; i++) {
        operation.prepare();
        operation.run();
      }
      long bytes = 0;
      for (int i = 0; i < operations; i++) {
        operation.prepare();
        final long before = operation.storeBytes();
        count.start();
        operation.run();
        count.stop();
        bytes += operation.storeBytes() - before;
      }
      print(name, operations, count, 0, bytes / operations);
    }
  }

  private static void print(final String name, final int operations, final Count count, final long slots,
      final long bytes) {
    System.out.printf(Locale.ROOT,
        "COUNT %s operations=%d allocated=%d slots=%.2f bytes=%d leaves=%.2f older-fragments=%.2f reads=%.2f read-bytes=%d%n",
        name, operations, count.allocated / operations, slots / (double) operations, bytes,
        count.leaves / (double) operations, count.fragments / (double) operations, count.reads / (double) operations,
        count.readBytes / operations);
  }

  /**
   * Allocation of this thread, HOT leaves read, the older fragments walked for them and the counters
   * of {@code perf}, between start and stop. Leaves and fragments need
   * {@code -Dsirix.hot.mergeDiag=true}. Reads are the read calls of the process as Linux counts them,
   * so a page that is never merged counts too; they are 0 elsewhere.
   */
  private static final class Count {
    private final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    private static final Path PROCESS_IO = Path.of("/proc/self/io");

    private final OutputStream control;
    private final InputStream acknowledged;
    private long allocated;
    private long leaves;
    private long fragments;
    private long reads;
    private long readBytes;
    private long before;

    Count() throws IOException {
      final String pipe = System.getProperty("sirix.changeLog.perfControl");
      control = pipe == null
          ? null
          : Files.newOutputStream(Path.of(pipe));
      acknowledged = pipe == null
          ? null
          : Files.newInputStream(Path.of(System.getProperty("sirix.changeLog.perfAck")));
      final long[] once = readCalls();
      final long[] twice = readCalls();
      ownCalls = twice[0] - once[0];
      ownBytes = twice[1] - once[1];
    }

    private final long ownCalls;
    private final long ownBytes;

    private static long leavesRead() {
      return VersioningType.singleFragmentReads() + VersioningType.completeDumpShortCircuits()
          + VersioningType.multiFragmentMerges() + VersioningType.pointLeafReads();
    }

    private static long fragmentsWalked() {
      return VersioningType.fragmentsWalked() + VersioningType.pointFragmentsWalked();
    }

    /** Read calls and the bytes they returned, of this process since it started. */
    private static long[] readCalls() throws IOException {
      final long[] io = new long[2];
      if (Files.exists(PROCESS_IO)) {
        for (final String line : Files.readAllLines(PROCESS_IO, StandardCharsets.US_ASCII)) {
          if (line.startsWith("syscr: ")) {
            io[0] = Long.parseLong(line, 7, line.length(), 10);
          } else if (line.startsWith("rchar: ")) {
            io[1] = Long.parseLong(line, 7, line.length(), 10);
          }
        }
      }
      return io;
    }

    void start() throws IOException {
      leaves -= leavesRead();
      fragments -= fragmentsWalked();
      final long[] io = readCalls();
      reads -= io[0];
      readBytes -= io[1];
      tell("enable\n");
      before = threads.getCurrentThreadAllocatedBytes();
    }

    void stop() throws IOException {
      allocated += threads.getCurrentThreadAllocatedBytes() - before;
      tell("disable\n");
      leaves += leavesRead();
      fragments += fragmentsWalked();
      final long[] io = readCalls();
      // Without the call that the first of the two looks at itself with.
      reads += Math.max(0, io[0] - ownCalls);
      readBytes += Math.max(0, io[1] - ownBytes);
    }

    private void tell(final String command) throws IOException {
      if (control == null) {
        return;
      }
      control.write(command.getBytes(StandardCharsets.US_ASCII));
      control.flush();
      // perf answers "ack\n" and, since 5.18, a trailing zero byte with it.
      for (int read = acknowledged.read(); read != '\n'; read = acknowledged.read()) {
        if (read < 0) {
          throw new IOException("perf closed its acknowledgement pipe");
        }
      }
    }
  }
}
