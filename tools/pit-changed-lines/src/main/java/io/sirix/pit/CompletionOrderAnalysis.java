package io.sirix.pit;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.function.Consumer;
import org.pitest.mutationtest.ClassMutationResults;
import org.pitest.mutationtest.MutationMetaData;
import org.pitest.mutationtest.MutationResultInterceptor;
import org.pitest.mutationtest.MutationResultListener;
import org.pitest.mutationtest.build.MutationAnalysisUnit;
import org.pitest.util.Unchecked;

/**
 * PIT 1.30.2's execution protocol, draining completed units instead of submission-order futures.
 */
public final class CompletionOrderAnalysis {
  private CompletionOrderAnalysis() {}

  /** Called by the lane's agent in place of PIT's head-of-line-blocking executor loop. */
  public static void run(final ThreadPoolExecutor executor, final MutationResultInterceptor interceptor,
      final List<MutationResultListener> listeners, final List<MutationAnalysisUnit> units) {
    for (final MutationResultListener listener : listeners) {
      listener.runStart();
    }
    final LoneConfirmation confirmation = LoneConfirmation.requested();
    try {
      drain(executor, interceptor, units, results -> {
        for (final MutationResultListener listener : listeners) {
          listener.handleMutationResult(results);
        }
        if (confirmation != null) {
          confirmation.note(results);
        }
      });
      for (final ClassMutationResults results : interceptor.remaining()) {
        for (final MutationResultListener listener : listeners) {
          listener.handleMutationResult(results);
        }
      }
      // The report of the first results is complete before any mutant runs again (CONV-208).
      for (final MutationResultListener listener : listeners) {
        listener.runEnd();
      }
      if (confirmation != null) {
        drain(executor, interceptor, confirmation.units(units), confirmation::record);
      }
    } finally {
      executor.shutdown();
    }
  }

  /** Runs the units and hands on the results of each as soon as it has finished. */
  private static void drain(final ThreadPoolExecutor executor, final MutationResultInterceptor interceptor,
      final List<MutationAnalysisUnit> units, final Consumer<ClassMutationResults> sink) {
    final ExecutorCompletionService<MutationMetaData> completed = new ExecutorCompletionService<>(executor);
    for (final MutationAnalysisUnit unit : units) {
      completed.submit(unit);
    }
    try {
      for (int remaining = units.size(); remaining > 0; remaining--) {
        interceptor.modify(completed.take().get().toClassResults()).forEach(sink);
      }
    } catch (final InterruptedException error) {
      Thread.currentThread().interrupt();
      throw Unchecked.translateCheckedException(error);
    } catch (final ExecutionException error) {
      throw Unchecked.translateCheckedException(error);
    }
  }
}
