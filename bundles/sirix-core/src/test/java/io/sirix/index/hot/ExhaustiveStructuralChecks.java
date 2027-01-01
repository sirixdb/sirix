/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import net.jqwik.api.lifecycle.AroundContainerHook;
import net.jqwik.api.lifecycle.ContainerLifecycleContext;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * Turns the exhaustive structural checks of the HOT writer on while a test class runs (FMT-311
 * clause 5): every child of every node an insert passes is then read and judged, as it was before
 * the checks of an insert were bounded by what the insert made. A Jupiter class carries it with
 * {@code @ExtendWith}, a jqwik class with {@code @AddLifecycleHook}.
 *
 * <p>
 * The switch belongs to the process. Classes which run at the same time share it, so it goes off
 * with the last of them; a test which counts page reads has to run alone.
 * </p>
 */
public final class ExhaustiveStructuralChecks implements BeforeAllCallback, AfterAllCallback, AroundContainerHook {
  private static int users;
  private static boolean before;

  /** For the two test engines, which make one of these for each class. */
  public ExhaustiveStructuralChecks() {}

  static synchronized void on() {
    if (users++ == 0) {
      before = AbstractHOTIndexWriter.setExhaustiveStructuralChecks(true);
    }
  }

  static synchronized void off() {
    if (--users == 0) {
      AbstractHOTIndexWriter.setExhaustiveStructuralChecks(before);
    }
  }

  @Override
  public void beforeAll(final ExtensionContext context) {
    on();
  }

  @Override
  public void afterAll(final ExtensionContext context) {
    off();
  }

  @Override
  public void beforeContainer(final ContainerLifecycleContext context) {
    on();
  }

  @Override
  public void afterContainer(final ContainerLifecycleContext context) {
    off();
  }
}
