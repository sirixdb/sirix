package io.sirix.benchmark;

import com.sun.management.ThreadMXBean;
import io.sirix.benchmark.HotLeafStoreWork.Read;
import io.sirix.benchmark.HotLeafWork.Operation;
import io.sirix.benchmark.HotLeafWork.Shape;
import java.lang.management.CompilationMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;

/**
 * Counts what an operation costs, for the counting stage of {@code scripts/hot-leaf-timing.sh}: a
 * process repeats one operation until it is compiled, turns the counter on, repeats it a given
 * number of times, and turns the counter off.
 *
 * <p>
 * Usage:
 * {@code HotLeafCountMain <subject> <operation>[,<operation>...] <repetitions> [<warm-up calls>]}.
 * The subject is
 * <ul>
 * <li>a {@link Shape}: the operations are those of {@link HotLeafWork}, on one leaf;</li>
 * <li>{@code first} or {@code last}: the reads of {@link HotLeafStoreWork} at that revision of the
 * store {@code -Dsirix.hotLeaf.db}, which has {@code -Dsirix.hotLeaf.records} records;</li>
 * <li>{@code commit}: the operations are numbers of inserted records, see
 * {@link HotLeafCommitBenchmark}.</li>
 * </ul>
 * The counter is chosen by {@link WorkCounter}; under {@code perf} a process counts one operation.
 * Prints one line per operation. {@code allocated} is what the calling thread allocated per call,
 * {@code compiling} the milliseconds the JIT compiler worked while the counter was on: {@code perf}
 * counts them too, so they must be few.
 */
public final class HotLeafCountMain {

  /**
   * After fewer calls some methods still run in a lower compiler tier, which hides what they cost.
   */
  private static final int WARM_UP_CALLS = 60_000;

  /** An operation by name. */
  private interface Subject extends AutoCloseable {

    /** Run it once and return a figure that every correct build agrees on. */
    long run(String operation) throws Exception;

    @Override
    void close();
  }

  private HotLeafCountMain() {}

  public static void main(final String[] args) throws Exception {
    if (args.length < 3 || args.length > 4) {
      throw new IllegalArgumentException(
          "Usage: HotLeafCountMain <subject> <operation,...> <repetitions> [<warm-up calls>]");
    }
    final int repetitions = Integer.parseInt(args[2]);
    final int warmUp = args.length == 4
        ? Integer.parseInt(args[3])
        : WARM_UP_CALLS;
    final CompilationMXBean compiler = ManagementFactory.getCompilationMXBean();
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    try (Subject subject = subject(args[0]); WorkCounter counter = WorkCounter.open()) {
      for (final String operation : args[1].split(",")) {
        // Warm up by count and not by time, so that both builds see the same work.
        repeat(subject, operation, warmUp);
        final long before = threads.getCurrentThreadAllocatedBytes();
        repeat(subject, operation, repetitions);
        final long allocated = threads.getCurrentThreadAllocatedBytes() - before;
        // Else a young collection falls into the counted calls of some processes and not of others.
        System.gc();
        final long compiling = compiler.getTotalCompilationTime();
        counter.start();
        final long check = repeat(subject, operation, repetitions);
        counter.stop();
        final long compiled = compiler.getTotalCompilationTime() - compiling;
        System.out.printf("count shape=%s operation=%s n=%d allocated=%.1f compiling=%d %s check=%d%n", args[0],
            operation, repetitions, allocated / (double) repetitions, compiled, subject, check);
      }
    }
  }

  private static long repeat(final Subject subject, final String operation, final int repetitions) throws Exception {
    long sum = 0;
    for (int i = 0; i < repetitions; i++) {
      sum = sum * 31 + subject.run(operation);
    }
    return sum;
  }

  private static Subject subject(final String name) throws Exception {
    return switch (name) {
      case "first", "last" -> new StoreReads(name.equals("last"));
      case "commit" -> new Commits();
      default -> new LeafOperations(Shape.valueOf(name));
    };
  }

  private static final class LeafOperations implements Subject {

    private final HotLeafWork work;

    private LeafOperations(final Shape shape) throws Exception {
      work = new HotLeafWork(shape);
    }

    @Override
    public long run(final String operation) throws Exception {
      return work.run(Operation.valueOf(operation));
    }

    @Override
    public String toString() {
      return "stored=" + work.storedBytes() + " fragment=" + work.fragmentBytes();
    }

    @Override
    public void close() {
      work.close();
    }
  }

  private static final class StoreReads implements Subject {

    private final HotLeafStoreWork work;

    private StoreReads(final boolean last) {
      work = new HotLeafStoreWork(Path.of(System.getProperty("sirix.hotLeaf.db")),
          Integer.getInteger("sirix.hotLeaf.records"), last);
    }

    @Override
    public long run(final String operation) {
      return work.run(Read.valueOf(operation)).hashCode();
    }

    @Override
    public String toString() {
      return "stored=0 fragment=0";
    }

    @Override
    public void close() {
      work.close();
    }
  }

  private static final class Commits implements Subject {

    private final HotLeafCommitBenchmark work = new HotLeafCommitBenchmark();

    private Commits() {
      work.setup();
    }

    @Override
    public long run(final String operation) {
      work.changes = Integer.parseInt(operation);
      return work.commit();
    }

    @Override
    public String toString() {
      return "stored=0 fragment=0";
    }

    @Override
    public void close() {
      work.tearDown();
    }
  }
}
