/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import io.sirix.index.projection.ProjectionLaneKernels;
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
import org.openjdk.jmh.annotations.Warmup;

import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * One operation on the integer lanes of 16 row groups; {@code projection-forms-timing.sh} runs it.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
@Warmup(iterations = 3, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 5, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Fork(value = 1,
    jvmArgs = {"--add-modules=jdk.incubator.vector", "--enable-preview", "--enable-native-access=ALL-UNNAMED"})
public class ProjectionLaneBenchmark {

  /**
   * {@code shape:rows:operation}, one name so that a list of cases is not a product of three lists.
   */
  @Param({"time:1024:sum"})
  public String lane;

  private LongSupplier operation;

  @Setup
  public void prepare() {
    final String[] parts = lane.split(":");
    operation = ProjectionLaneKernels.operation(parts[0], Integer.parseInt(parts[1]), parts[2]);
  }

  @Benchmark
  public long run() {
    return operation.getAsLong();
  }
}
