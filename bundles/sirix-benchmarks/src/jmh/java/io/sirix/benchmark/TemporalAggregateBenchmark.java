package io.sirix.benchmark;

import io.sirix.access.Databases;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/**
 * Times the operations of {@link TemporalAggregateOperation}. The script
 * {@code temporal-aggregate-timing.sh} prepares the stores, names the operations and runs both
 * builds in pairs; the stores are given by {@code -Dsirix.aggregateBench.stores} and a directory to
 * write in by {@code -Dsirix.aggregateBench.work}.
 */
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class TemporalAggregateBenchmark {
  private static Path directory(final String property) {
    return Path.of(System.getProperty(property));
  }

  private static TemporalAggregateOperation open(final String operation) {
    return TemporalAggregateOperation.open(operation, directory("sirix.aggregateBench.stores"),
        directory("sirix.aggregateBench.work"));
  }

  /** A read whose pages are cached. */
  @State(Scope.Benchmark)
  public static class Warm {
    @Param("day/sums/last/point")
    public String operation;
    private TemporalAggregateOperation opened;

    @Setup(Level.Trial)
    public void open() {
      opened = TemporalAggregateBenchmark.open(operation);
    }

    @TearDown(Level.Trial)
    public void close() {
      opened.close();
    }
  }

  /**
   * A read in a warm process whose data is neither in the caches of SirixDB nor in those of the
   * operating system. Opening the store is not measured, but what it reads is cached then.
   */
  @State(Scope.Benchmark)
  public static class Cold {
    @Param("day/sums/last/point")
    public String operation;
    private TemporalAggregateOperation opened;

    @Setup(Level.Invocation)
    public void open() throws IOException, InterruptedException {
      Databases.clearGlobalCaches();
      evict();
      opened = TemporalAggregateBenchmark.open(operation);
      if (!operation.contains("/q")) {
        // Choosing the points reads every head. Only the parts and the way to them stay to be read.
        Databases.clearGlobalCaches();
        evict();
      }
    }

    static void evict() throws IOException, InterruptedException {
      final Process process = new ProcessBuilder("python3", System.getProperty("sirix.aggregateBench.evict"),
          directory("sirix.aggregateBench.stores").toString()).redirectErrorStream(true).start();
      process.getInputStream().readAllBytes();
      if (process.waitFor() != 0) {
        throw new IllegalStateException("The page cache was not evicted");
      }
    }

    @TearDown(Level.Invocation)
    public void close() {
      opened.close();
    }
  }

  /**
   * A commit, a publication or a bulk load. Every run leaves the store in the state for the next one.
   */
  @State(Scope.Benchmark)
  public static class Writing {
    @Param("commit/20000/1")
    public String operation;
    private TemporalAggregateOperation opened;

    @Setup(Level.Trial)
    public void open() {
      opened = TemporalAggregateBenchmark.open(operation);
    }

    @Setup(Level.Invocation)
    public void prepare() {
      opened.prepare();
    }

    @TearDown(Level.Invocation)
    public void complete() {
      opened.complete();
    }

    @TearDown(Level.Trial)
    public void close() {
      opened.close();
    }
  }

  @Benchmark
  @BenchmarkMode(Mode.AverageTime)
  public long warm(final Warm state) {
    return state.opened.run();
  }

  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  public long cold(final Cold state) {
    return state.opened.run();
  }

  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  public long write(final Writing state) {
    return state.opened.run();
  }
}
