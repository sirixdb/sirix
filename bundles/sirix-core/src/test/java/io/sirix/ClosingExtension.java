/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.util.ArrayDeque;

/**
 * Closes what a test made, after the test and its {@code @AfterEach} methods. A page or a region
 * table holds memory of the page pool, which no garbage collector returns. Closing one a second
 * time does nothing, so a test may still close it itself.
 */
public final class ClosingExtension implements AfterEachCallback {

  private final ArrayDeque<AutoCloseable> owned = new ArrayDeque<>();

  /** @return {@code resource}, which is closed when the test has ended */
  public <T extends AutoCloseable> T own(final T resource) {
    owned.push(resource);
    return resource;
  }

  @Override
  public void afterEach(final ExtensionContext context) throws Exception {
    while (!owned.isEmpty()) {
      owned.pop().close();
    }
  }
}
