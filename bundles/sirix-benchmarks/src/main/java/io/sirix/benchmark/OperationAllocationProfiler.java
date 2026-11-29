package io.sirix.benchmark;

import com.sun.management.ThreadMXBean;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.IterationParams;
import org.openjdk.jmh.profile.InternalProfiler;
import org.openjdk.jmh.results.AggregationPolicy;
import org.openjdk.jmh.results.IterationResult;
import org.openjdk.jmh.results.Result;
import org.openjdk.jmh.results.ScalarResult;

import java.lang.management.ManagementFactory;
import java.util.Collection;
import java.util.List;

public final class OperationAllocationProfiler implements InternalProfiler {
  private static ThreadMXBean bean;
  private static long allocated;
  private static long operations;

  // JMH creates one profiler per fork; benchmark operations share its allocation counters.
  @SuppressWarnings("StaticAssignmentInConstructor")
  public OperationAllocationProfiler() {
    final Object platform = ManagementFactory.getThreadMXBean();
    if (!(platform instanceof ThreadMXBean allocation) || !allocation.isThreadAllocatedMemorySupported()) {
      throw new IllegalStateException("VM has no allocation accounting");
    }
    allocation.setThreadAllocatedMemoryEnabled(true);
    if (allocation.getTotalThreadAllocatedBytes() < 0) {
      throw new IllegalStateException("VM has no total thread allocation accounting");
    }
    bean = allocation;
  }

  static long begin() {
    return bean == null
        ? -1
        : bean.getTotalThreadAllocatedBytes();
  }

  static void end(final long before) {
    if (before >= 0) {
      final long bytes = bean.getTotalThreadAllocatedBytes() - before;
      if (bytes < 0)
        throw new IllegalStateException("allocation accounting decreased");
      allocated += bytes;
      operations++;
    }
  }

  @Override
  public void beforeIteration(final BenchmarkParams benchmark, final IterationParams iteration) {
    if (benchmark.getThreads() != 1 || benchmark.getMode() != Mode.SingleShotTime || iteration.getBatchSize() != 1) {
      throw new IllegalArgumentException("operation allocation requires one thread, single-shot mode and batch size 1");
    }
    allocated = 0;
    operations = 0;
  }

  @Override
  public Collection<? extends Result> afterIteration(final BenchmarkParams benchmark, final IterationParams iteration,
      final IterationResult result) {
    if (operations != 1)
      throw new IllegalStateException("expected one measured operation, got " + operations);
    return List.of(new ScalarResult("gc.alloc.rate.norm", allocated, "B/op", AggregationPolicy.AVG));
  }

  @Override
  public String getDescription() {
    return "Allocation across all threads within the TXN-908 operation, excluding fixtures";
  }
}
