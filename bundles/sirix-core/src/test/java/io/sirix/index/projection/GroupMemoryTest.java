package io.sirix.index.projection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.mockito.Mockito.mock;

import io.sirix.cache.AggregationBudget;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import java.util.List;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder;
import org.junit.platform.launcher.core.LauncherFactory;
import org.junit.platform.launcher.listeners.SummaryGeneratingListener;
import org.junit.platform.launcher.listeners.TestExecutionSummary;

/** What {@link GroupMemory} promises the tests that use it, whatever ran in the process before. */
@Isolated
final class GroupMemoryTest {

  private static final int LANES = 1 << 10;

  /** As the build runs them: one class after the other in one process. */
  private static TestExecutionSummary run(final Class<?>... classes) {
    final SummaryGeneratingListener listener = new SummaryGeneratingListener();
    final var request = LauncherDiscoveryRequestBuilder.request()
                                                       .configurationParameter("junit.jupiter.conditions.deactivate",
                                                           "org.junit.jupiter.engine.extension.DisabledCondition");
    for (final Class<?> selected : classes) {
      request.selectors(selectClass(selected));
    }
    LauncherFactory.create().execute(request.build(), listener);
    return listener.getSummary();
  }

  @Test
  void aRefusedGrantFailsTheTestAndTheNextClassRuns() {
    final TestExecutionSummary summary = run(RefusedGrant.class, NextClass.class);
    final List<Throwable> failures =
        summary.getFailures().stream().map(TestExecutionSummary.Failure::getException).toList();
    assertEquals(2L, summary.getTestsFailedCount(), () -> "the test and the template: " + failures);
    assertEquals(1L, summary.getTestsSucceededCount(), "the class behind them");
    for (final Throwable failure : failures) {
      assertTrue(failure.getMessage().contains("exceeds grant"), failure.getMessage());
      assertEquals(OutOfMemoryError.class, failure.getCause().getClass());
    }
  }

  @Test
  void anExhaustedHeapStaysTheEndOfTheRun() {
    assertEquals("Java heap space",
        assertThrows(OutOfMemoryError.class, () -> run(ExhaustedHeap.class, NextClass.class)).getMessage());
  }

  /** The state that other classes can leave: nothing of the budget of the process is free. */
  @Test
  void aTestWithItsOwnBudgetRunsWhenTheProcessHasNoneLeft() {
    // Whoever is first sizes the allocator for every class that follows, so this asks for no less.
    Allocators.getInstance().init(8L << 30);
    final ExtensionContext context = mock(ExtensionContext.class);
    final AggregationBudget process = Allocators.getInstance().aggregationBudget();
    final GroupMemory memory = GroupMemory.withOwnBudget(64L << 20);
    try (var _ = process.acquire(process.capacity(), 1L)) {
      final long taken = process.grantedBytes();
      assertEquals(process.capacity(), taken);
      memory.beforeEach(context);
      final GroupTableSpill spill =
          memory.keep(new GroupTableSpill(32, 59, () -> new NumericGroupAggTable(1, 1 << 12, true, 0L, 0)));
      final NumericGroupAggTable table = spill.freshLocal();
      for (long key = 1; key <= 3_000; key++) {
        table.acquire(key, key);
      }
      spill.flush(table);
      assertEquals(3_000L, spill.groupsSpilled());
      memory.workspace().newBlock(LANES);
      assertEquals(taken, process.grantedBytes());
      memory.afterEach(context);
    }
  }

  @Disabled("Artificial fixture, run only by the test above")
  static final class RefusedGrant {

    @RegisterExtension
    static final GroupMemory MEMORY = new GroupMemory();

    @Test
    void aTest() {
      takeMoreThanTheGrant();
    }

    @ParameterizedTest
    @ValueSource(ints = 1)
    void aTemplate(final int ignored) {
      takeMoreThanTheGrant();
    }

    private static void takeMoreThanTheGrant() {
      final FrameSlotAllocator allocator = new FrameSlotAllocator(1L << 20);
      try (GroupWorkspace workspace = new GroupWorkspace(allocator)) {
        while (true) {
          workspace.newBlock(LANES);
        }
      } finally {
        allocator.shutdown();
      }
    }
  }

  @Disabled("Artificial fixture, run only by the test above")
  static final class ExhaustedHeap {

    @RegisterExtension
    static final GroupMemory MEMORY = new GroupMemory();

    @Test
    void hasNoHeapLeft() {
      throw new OutOfMemoryError("Java heap space");
    }
  }

  @Disabled("Artificial fixture, run only by the tests above")
  static final class NextClass {

    @Test
    void runs() {
      assertTrue(GroupWorkspace.openedCount() >= GroupWorkspace.closedCount());
    }
  }
}
