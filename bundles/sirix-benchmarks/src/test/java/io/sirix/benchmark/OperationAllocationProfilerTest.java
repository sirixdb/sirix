package io.sirix.benchmark;

import org.junit.jupiter.api.Test;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.IterationParams;
import org.openjdk.jmh.results.Result;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

final class OperationAllocationProfilerTest {
  // Keep sampled allocations observable so escape analysis cannot discard them.
  @SuppressWarnings("UnusedVariable")
  private static volatile byte[] retained;

  @Test
  void txn908CountsOperationAllocationAndExcludesPreparation() {
    final OperationAllocationProfiler profiler = new OperationAllocationProfiler();
    final BenchmarkParams benchmark = mock(BenchmarkParams.class);
    when(benchmark.getThreads()).thenReturn(1);
    when(benchmark.getMode()).thenReturn(Mode.SingleShotTime);
    final IterationParams iteration = mock(IterationParams.class);
    when(iteration.getBatchSize()).thenReturn(1);
    profiler.beforeIteration(benchmark, iteration);
    retained = new byte[16 * 1024 * 1024];
    final long before = OperationAllocationProfiler.begin();
    retained = new byte[1024 * 1024];
    OperationAllocationProfiler.end(before);
    final Result<?> result = profiler.afterIteration(benchmark, iteration, null).iterator().next();
    assertEquals("gc.alloc.rate.norm", result.getLabel());
    assertEquals("B/op", result.getScoreUnit());
    assertTrue(result.getScore() >= 1024 * 1024, "the measured allocation must be counted");
    assertTrue(result.getScore() < 8 * 1024 * 1024, "the preparation allocation must be excluded");
    profiler.beforeIteration(benchmark, iteration);
    assertThrows(IllegalStateException.class, () -> profiler.afterIteration(benchmark, iteration, null));
  }
}
