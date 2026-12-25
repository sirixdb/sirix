package io.sirix.benchmark;

import io.sirix.benchmark.HotLeafStoreWork.Read;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Each read of {@link HotLeafStoreWork}. {@link #warm} repeats it in an open store. {@link #cold}
 * is run once per process, with the store out of the page cache, and includes opening the store.
 */
@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class HotLeafStoreBenchmark {

  /** The database directory that {@code HotLeafStores} wrote. */
  private static final Path DATABASE = Path.of(System.getProperty("sirix.hotLeaf.db", "missing"));

  @Param({"NUMBER", "TEXT", "ABSENT", "RANGE", "SCAN", "PATH", "NAME", "VALID_TIME", "AGGREGATE", "RANGE_SUM"})
  public Read read;
  @Param({"first", "last"})
  public String revision;
  @Param({"100000"})
  public int records;
  private HotLeafStoreWork work;

  /** Open the store for the warm benchmark. */
  @State(Scope.Thread)
  public static class Opened {

    private HotLeafStoreWork work;

    @Setup
    public void setup(final HotLeafStoreBenchmark benchmark) {
      work = benchmark.open();
    }

    @TearDown
    public void tearDown() {
      work.close();
    }
  }

  private HotLeafStoreWork open() {
    return new HotLeafStoreWork(DATABASE, records, revision.equals("last"));
  }

  @Benchmark
  @BenchmarkMode(Mode.AverageTime)
  @Warmup(iterations = 3, time = 1)
  @Measurement(iterations = 3, time = 1)
  public String warm(final Opened opened) {
    return opened.work.run(read);
  }

  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 0)
  @Measurement(iterations = 1)
  public String cold() {
    work = open();
    return work.run(read);
  }

  @TearDown
  public void tearDown() {
    if (work != null) {
      work.close();
    }
  }
}
