package io.sirix.benchmark;

import com.sun.management.ThreadMXBean;
import io.sirix.settings.VersioningType;

import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Runs the operations of {@link CursorMoveBenchmark} for counting instead of timing.
 *
 * <pre>
 *   CursorMoveCounts store DIRECTORY FORMAT VERSIONING RECORDS
 *   CursorMoveCounts callgrind|allocation DIRECTORY FORMAT VERSIONING TRANSACTION KEYS WARMUP BATCHES
 * </pre>
 *
 * <p>
 * {@code store} creates the store in an existing empty directory, and the other modes use and delete
 * it: created under callgrind, it would take most of the time. {@code callgrind} has to run under {@code valgrind --tool=callgrind --instr-atstart=no}. Every
 * operation is warmed up without counting and then counted into a dump of its own, whose trigger is
 * the operation's name. A count that a garbage collection ran into is refused. {@code allocation}
 * prints the bytes this thread allocated for every operation, exactly. Both end with the bytes of
 * the store's files.
 * </p>
 */
public final class CursorMoveCounts {

  private static final List<String> OPERATIONS =
      List.of("nothing", "move", "firstChild", "rightSibling", "leftSibling", "absent", "parent", "links", "number",
          "text", "name", "children");

  /**
   * The operations of the pseudo transaction {@code LIFECYCLE}: whole transactions beside a reader.
   * They have a process of their own because they take far more code, and so far longer to compile.
   */
  private static final List<String> LIFECYCLE = List.of("nothing", "open", "commit");

  private CursorMoveCounts() {}

  public static void main(final String[] args) throws Exception {
    if (args.length == 5 && "store".equals(args[0])) {
      final CursorMoveBenchmark benchmark = benchmarkOf(args);
      benchmark.records = Integer.parseInt(args[4]);
      benchmark.createStore(Path.of(args[1]));
      return;
    }
    if (args.length != 8) {
      throw new IllegalArgumentException("usage: store DIRECTORY FORMAT VERSIONING RECORDS"
          + " | callgrind|allocation DIRECTORY FORMAT VERSIONING TRANSACTION KEYS WARMUP BATCHES");
    }
    final boolean callgrind = switch (args[0]) {
      case "callgrind" -> true;
      case "allocation" -> false;
      default -> throw new IllegalArgumentException("mode must be store, callgrind or allocation: " + args[0]);
    };
    final int warmup = Integer.parseInt(args[6]);
    final int batches = Integer.parseInt(args[7]);
    if (warmup < 0 || batches < 1) {
      throw new IllegalArgumentException("WARMUP must not be negative and BATCHES must be positive");
    }
    final CursorMoveBenchmark benchmark = benchmarkOf(args);
    final boolean lifecycle = "LIFECYCLE".equals(args[4]);
    benchmark.transaction = lifecycle
        ? "READ"
        : args[4];
    benchmark.keys = args[5];
    benchmark.openStore(Path.of(args[1]));
    final List<String> operations = lifecycle
        ? LIFECYCLE
        : OPERATIONS;
    long sum = 0;
    try {
      // All operations first, so that the shared code below them has seen every caller once.
      for (int round = 0; round < warmup; round++) {
        for (final String operation : operations) {
          sum += benchmark.runByName(operation);
        }
      }
      if (callgrind) {
        // The first round with instrumentation also pays for starting the control process.
        control("--instr=on");
        sum += benchmark.runByName("nothing");
        control("--dump=settle");
        control("--instr=off");
      }
      for (final String operation : operations) {
        if (callgrind) {
          // A collection falls into one operation or another by chance and costs more than arms differ.
          System.gc();
          final long collections = collections();
          control("--instr=on");
          // The simulated caches start empty; what fills them belongs to no operation.
          sum += benchmark.runByName(operation);
          control("--zero");
          for (int batch = 0; batch < batches; batch++) {
            sum += benchmark.runByName(operation);
          }
          control("--dump=" + operation);
          control("--instr=off");
          System.out.println("counted " + operation + " " + (long) batches * CursorMoveBenchmark.operationsOf(operation));
          if (collections() != collections) {
            throw new IllegalStateException("the garbage collector ran while " + operation
                + " was counted: count fewer BATCHES or give the young generation more room");
          }
        } else {
          System.out.println("allocation " + String.join(" ", args[2], args[3], args[4], args[5]) + " " + operation
              + " " + allocatedBytesPerOperation(benchmark, operation, batches));
        }
      }
      System.out.println("stored " + benchmark.storedBytes());
    } finally {
      benchmark.tearDown();
    }
    System.out.println("sum " + sum);
  }

  private static CursorMoveBenchmark benchmarkOf(final String[] args) {
    final CursorMoveBenchmark benchmark = new CursorMoveBenchmark();
    benchmark.format = args[2];
    benchmark.versioning = VersioningType.valueOf(args[3]);
    return benchmark;
  }

  private static long collections() {
    long collections = 0;
    for (final GarbageCollectorMXBean collector : ManagementFactory.getGarbageCollectorMXBeans()) {
      collections += collector.getCollectionCount();
    }
    return collections;
  }

  private static double allocatedBytesPerOperation(final CursorMoveBenchmark benchmark, final String operation,
      final int batches) {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    benchmark.runByName(operation);
    final long before = threads.getCurrentThreadAllocatedBytes();
    for (int batch = 0; batch < batches; batch++) {
      benchmark.runByName(operation);
    }
    final long after = threads.getCurrentThreadAllocatedBytes();
    // The two readings and the loop allocate nothing, so the quotient is the operation's own.
    return (after - before) / (double) ((long) batches * CursorMoveBenchmark.operationsOf(operation));
  }

  private static void control(final String command) throws IOException, InterruptedException {
    final Process process =
        new ProcessBuilder("callgrind_control", command, Long.toString(ProcessHandle.current().pid())).inheritIO()
                                                                                                      .start();
    if (!process.waitFor(2, TimeUnit.MINUTES) || process.exitValue() != 0) {
      process.destroyForcibly();
      throw new IllegalStateException("callgrind_control " + command + " failed");
    }
  }
}
