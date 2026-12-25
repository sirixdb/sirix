package io.sirix.benchmark;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/**
 * The timed form of {@link ChangeLogOperations} and {@link ChangeLogStoreOperations}, for
 * {@code scripts/change-log-timing.sh}. The driver names the operations and builds the store that
 * {@code -Dsirix.changeLog.store} points to.
 */
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(value = 1,
    jvmArgs = {"--add-modules=jdk.incubator.vector", "--enable-preview", "--enable-native-access=ALL-UNNAMED"})
public class ChangeLogBenchmark {

  private static Path store() {
    final String store = System.getProperty("sirix.changeLog.store");
    if (store == null || !Files.isDirectory(Path.of(store))) {
      throw new IllegalStateException("-Dsirix.changeLog.store must name the store ChangeLogKitMain built");
    }
    return Path.of(store);
  }

  /** One of the single steps. */
  @State(Scope.Benchmark)
  public static class Step {
    @Param("encode-1")
    public String operation;

    private ChangeLogOperations target;

    @Setup(Level.Trial)
    public void open() {
      target = new ChangeLogOperations(store().resolve("steps-" + ProcessHandle.current().pid()), operation);
    }

    @TearDown(Level.Trial)
    public void close() {
      target.close();
    }
  }

  /** One operation on the store. */
  @State(Scope.Benchmark)
  public static class OnStore {
    @Param("warm-point-last")
    public String operation;

    private ChangeLogStoreOperations target;

    @Setup(Level.Trial)
    public void open() {
      target = new ChangeLogStoreOperations(store(), operation);
    }

    @Setup(Level.Invocation)
    public void prepare() {
      target.prepare();
    }

    @TearDown(Level.Trial)
    public void close() {
      target.close();
    }
  }

  @Benchmark
  @BenchmarkMode(Mode.AverageTime)
  @Warmup(iterations = 5, time = 300, timeUnit = TimeUnit.MILLISECONDS)
  @Measurement(iterations = 10, time = 300, timeUnit = TimeUnit.MILLISECONDS)
  public long step(final Step step) {
    return step.target.run();
  }

  /** What {@link ChangeLogStoreOperations#prepare} does before each run is not timed. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 100)
  @Measurement(iterations = 200)
  public long store(final OnStore on) {
    return on.target.run();
  }
}
