package io.sirix.benchmark;

import io.sirix.benchmark.HotLeafWork.Operation;
import io.sirix.benchmark.HotLeafWork.Shape;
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

/** Each operation of {@link HotLeafWork} on one leaf in memory, one arm per build. */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 3, time = 1)
public class HotLeafTimingBenchmark {

  @Param({"NUMBERS", "UNEVEN_TEXTS", "LONG_TEXTS", "MANY_REFERENCES"})
  public Shape shape;
  @Param({"LOAD", "LOAD_AND_READ", "FIND", "MISS", "READ", "SCAN", "COMBINE", "FIRST_CHANGE", "NEXT_CHANGE",
      "WRITE_ALL", "WRITE_CHANGE"})
  public Operation operation;
  private HotLeafWork work;

  @Setup
  public void setup() throws Exception {
    work = new HotLeafWork(shape);
  }

  @Benchmark
  public long leaf() throws Exception {
    return work.run(operation);
  }

  @TearDown
  public void tearDown() {
    work.close();
  }
}
