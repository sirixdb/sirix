/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.cache.FrameSlotAllocator;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.InvocationInterceptor;
import org.junit.jupiter.api.extension.ReflectiveInvocationContext;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The group tables and spills that a test builds outside of any scan. Each of them takes its memory
 * from a workspace of its own. Without a close, that memory comes back only when the garbage
 * collector finds the table, and with the large heap of the test JVM this is too late: the grants
 * of finished tests pile up until a later test gets none.
 *
 * <p>
 * Register it as a static field and hand every standalone table and spill to {@link #keep}. They
 * are closed after each test, and a test that leaves another workspace open fails.
 * </p>
 *
 * <p>
 * A refused grant is an {@link OutOfMemoryError}, which JUnit takes for the end of the process: the
 * build then stops the test JVM, and the classes that were to follow never run. Here it is the
 * failure of the one test. A test with {@linkplain #withOwnBudget its own budget} does not depend
 * on what the tests before it left of the budget of the process either.
 * </p>
 */
final class GroupMemory implements BeforeEachCallback, AfterEachCallback, InvocationInterceptor {

  private final List<Runnable> kept = new ArrayList<>();
  private final long ownBudgetBytes;
  private @Nullable FrameSlotAllocator own;
  private long openBefore;

  /** The tables and spills of a test take their memory from the allocator of the process. */
  GroupMemory() {
    this(0L);
  }

  private GroupMemory(final long ownBudgetBytes) {
    this.ownBudgetBytes = ownBudgetBytes;
  }

  /**
   * Each test has an allocator of its own, which its spills and the workspaces of {@link #workspace}
   * take their memory from.
   *
   * @param bytes the budget of the allocator; group tables can have an eighth of it
   */
  static GroupMemory withOwnBudget(final long bytes) {
    return new GroupMemory(bytes);
  }

  /** @return {@code table}, which is closed at the end of the test */
  synchronized NumericGroupAggTable keep(final NumericGroupAggTable table) {
    kept.add(table::close);
    return table;
  }

  /** @return {@code spill}, which is closed at the end of the test */
  synchronized GroupTableSpill keep(final GroupTableSpill spill) {
    kept.add(spill::close);
    return own == null
        ? spill
        : spill.inWorkspace(workspace());
  }

  /** @return a new workspace on the budget of this test, which is closed at the end of the test */
  synchronized GroupWorkspace workspace() {
    final GroupWorkspace workspace = own == null
        ? new GroupWorkspace()
        : new GroupWorkspace(own);
    kept.add(workspace::close);
    return workspace;
  }

  @Override
  public void beforeEach(final ExtensionContext context) {
    openBefore = openWorkspaces();
    if (ownBudgetBytes != 0L) {
      own = new FrameSlotAllocator(ownBudgetBytes);
    }
  }

  // JUnit rethrows an OutOfMemoryError before it asks an exception handler, so the call is wrapped.
  @Override
  public void interceptTestMethod(final Invocation<@Nullable Void> test,
      final ReflectiveInvocationContext<Method> method, final ExtensionContext context) throws Throwable {
    failingOnRefusedGrant(test);
  }

  @Override
  public void interceptTestTemplateMethod(final Invocation<@Nullable Void> test,
      final ReflectiveInvocationContext<Method> method, final ExtensionContext context) throws Throwable {
    failingOnRefusedGrant(test);
  }

  private static void failingOnRefusedGrant(final Invocation<@Nullable Void> test) throws Throwable {
    try {
      test.proceed();
    } catch (final OutOfMemoryError failure) {
      if (isRefusedGrant(failure)) {
        throw new AssertionError("a group table got no memory: " + failure.getMessage(), failure);
      }
      throw failure;
    }
  }

  /** An exhausted budget, which leaves the process as sound as it was; an exhausted heap does not. */
  private static boolean isRefusedGrant(final OutOfMemoryError failure) {
    final String message = failure.getMessage();
    return message != null && (message.contains("aggregation") || message.startsWith("FrameSlotAllocator"));
  }

  @Override
  public synchronized void afterEach(final ExtensionContext context) {
    kept.forEach(Runnable::run);
    kept.clear();
    final FrameSlotAllocator allocator = own;
    if (allocator != null) {
      own = null;
      final long granted = allocator.aggregationBudget().grantedBytes();
      allocator.shutdown();
      assertEquals(0L, granted, "bytes of the test's own budget are still granted");
    }
    // A workspace of an earlier class can come back meanwhile, so there may be fewer than before.
    final long left = openWorkspaces() - openBefore;
    assertTrue(left <= 0, () -> left + " group workspaces are still open: hand their tables to keep()");
  }

  private static long openWorkspaces() {
    return GroupWorkspace.openedCount() - GroupWorkspace.closedCount();
  }
}
