/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.index.hot.page.HOTLeafPage;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.util.ArrayList;
import java.util.List;

/**
 * The leaf pages that a test builds outside of any store. Each of them holds a frame of the memory
 * pool, and no cache and no transaction knows it, so without a close the frame is gone for every
 * later test of the JVM.
 */
final class LeafPages implements AfterEachCallback {

  private final List<HOTLeafPage> kept = new ArrayList<>();

  /** @return {@code page}, which is closed at the end of the test */
  synchronized HOTLeafPage keep(final HOTLeafPage page) {
    kept.add(page);
    return page;
  }

  @Override
  public synchronized void afterEach(final ExtensionContext context) {
    for (final HOTLeafPage page : kept) {
      if (!page.isClosed()) {
        page.close();
      }
    }
    kept.clear();
  }
}
