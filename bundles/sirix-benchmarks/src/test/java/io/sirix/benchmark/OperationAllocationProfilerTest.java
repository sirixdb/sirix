package io.sirix.benchmark;

import com.sun.management.ThreadMXBean;
import java.lang.management.ManagementFactory;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.IterationParams;
import org.openjdk.jmh.results.Result;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

final class OperationAllocationProfilerTest {
  // Keep sampled allocations observable so escape analysis cannot discard them.
  @SuppressWarnings("UnusedVariable")
  private static volatile byte[] retained;

  @Test
  void txn908EnablesInitiallyDisabledAllocationAccounting() {
    // ThreadMXBean's public contract returns -1 while allocation accounting is disabled.
    // TXN-908 still requires measured allocation, rather than a silently skipped operation.
    final ThreadMXBean accounting = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final boolean originallyEnabled = accounting.isThreadAllocatedMemoryEnabled();
    try {
      accounting.setThreadAllocatedMemoryEnabled(false);
      assertEquals(-1, accounting.getTotalThreadAllocatedBytes());
      new OperationAllocationProfiler();
      assertTrue(accounting.isThreadAllocatedMemoryEnabled());
      assertTrue(OperationAllocationProfiler.begin() >= 0);
    } finally {
      accounting.setThreadAllocatedMemoryEnabled(originallyEnabled);
    }
  }

  @Test
  void txn908ReportsAZeroAllocationOperation() {
    // The JVM accounting interface admits zero total bytes and a zero-byte delta.
    // This independent counter fixture rejects treating zero as unsupported or decreasing.
    final ThreadMXBean accounting = mock(ThreadMXBean.class);
    when(accounting.isThreadAllocatedMemorySupported()).thenReturn(true);
    when(accounting.getTotalThreadAllocatedBytes()).thenReturn(0L);
    try (MockedStatic<ManagementFactory> platform = mockStatic(ManagementFactory.class)) {
      platform.when(ManagementFactory::getThreadMXBean).thenReturn(accounting);
      final OperationAllocationProfiler profiler = new OperationAllocationProfiler();
      final BenchmarkParams benchmark = mock(BenchmarkParams.class);
      when(benchmark.getThreads()).thenReturn(1);
      when(benchmark.getMode()).thenReturn(Mode.SingleShotTime);
      final IterationParams iteration = mock(IterationParams.class);
      when(iteration.getBatchSize()).thenReturn(1);
      profiler.beforeIteration(benchmark, iteration);
      final long before = OperationAllocationProfiler.begin();
      assertEquals(0, before);
      OperationAllocationProfiler.end(before);
      final Result<?> result = profiler.afterIteration(benchmark, iteration, null).iterator().next();
      assertEquals(0.0, result.getScore());
      assertEquals("B/op", result.getScoreUnit());
    }
  }

  @Test
  void jmhProfilerHasADiscoverableDescription() {
    // JMH exposes this text to users selecting a profiler; an empty description is unusable.
    assertFalse(new OperationAllocationProfiler().getDescription().isBlank());
  }

  @Test
  void txn908RefusesUnavailableAllocationCounters() {
    // TXN-908 allocation evidence must fail rather than report an unsupported JVM's sentinel.
    final ThreadMXBean accounting = mock(ThreadMXBean.class);
    try (MockedStatic<ManagementFactory> platform = mockStatic(ManagementFactory.class)) {
      platform.when(ManagementFactory::getThreadMXBean).thenReturn(accounting);
      assertThrows(IllegalStateException.class, OperationAllocationProfiler::new);
      when(accounting.isThreadAllocatedMemorySupported()).thenReturn(true);
      when(accounting.getTotalThreadAllocatedBytes()).thenReturn(-1L);
      assertThrows(IllegalStateException.class, OperationAllocationProfiler::new);
    }
  }

  @Test
  void txn908RefusesMeasurementsThatDoNotRepresentOneOperation() {
    // The allocation leg measures one operation per sample; other JMH modes cannot provide it.
    final OperationAllocationProfiler profiler = new OperationAllocationProfiler();
    final BenchmarkParams benchmark = mock(BenchmarkParams.class);
    when(benchmark.getThreads()).thenReturn(2);
    when(benchmark.getMode()).thenReturn(Mode.SingleShotTime);
    final IterationParams iteration = mock(IterationParams.class);
    when(iteration.getBatchSize()).thenReturn(1);
    assertThrows(IllegalArgumentException.class, () -> profiler.beforeIteration(benchmark, iteration));
    when(benchmark.getThreads()).thenReturn(1);
    when(benchmark.getMode()).thenReturn(Mode.Throughput);
    assertThrows(IllegalArgumentException.class, () -> profiler.beforeIteration(benchmark, iteration));
    when(benchmark.getMode()).thenReturn(Mode.SingleShotTime);
    when(iteration.getBatchSize()).thenReturn(2);
    assertThrows(IllegalArgumentException.class, () -> profiler.beforeIteration(benchmark, iteration));
  }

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
