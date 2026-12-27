/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.api.StorageEngineWriter;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.page.PageReference;
import org.jspecify.annotations.Nullable;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Watches the stored indirect pages that the storage engine hands to a writer.
 *
 * <p>
 * The engine does not promise that a stored page belongs to the caller alone. A writer may note the
 * resolved child on a stored node, but the node has to go on naming the pages of its own revision:
 * a child that gets a new place in the transaction log or in the file gets it on a copy (TXN-313).
 * </p>
 */
final class HOTStoredNodeObserver implements InvocationHandler {

  private final StorageEngineWriter engine;
  private final StorageEngineWriter proxy;
  private final Map<HOTIndirectPage, long[]> childOffsets = new IdentityHashMap<>();
  private final List<Long> loadedNodes = new ArrayList<>();
  private final Map<Long, Object> handedOut = new HashMap<>();
  private final List<Long> readAgain = new ArrayList<>();
  private final Map<Long, Integer> requests = new HashMap<>();
  private int loadedLeaves;
  private @Nullable String interceptedCall;
  private @Nullable Consumer<StorageEngineWriter> interceptor;

  HOTStoredNodeObserver(final StorageEngineWriter engine) {
    this.engine = engine;
    proxy = (StorageEngineWriter) Proxy.newProxyInstance(StorageEngineWriter.class.getClassLoader(),
        new Class<?>[] {StorageEngineWriter.class}, this);
  }

  /** Run {@code action} before each call of {@code method}; {@code null} ends that. */
  void before(final String method, final @Nullable Consumer<StorageEngineWriter> action) {
    interceptedCall = method;
    interceptor = action;
  }

  /** The engine to hand a writer. */
  StorageEngineWriter engine() {
    return proxy;
  }

  /** Watch all stored nodes under {@code reference}, also those that are resolved already. */
  void watch(final PageReference reference) {
    if (engine.loadHOTPage(reference) instanceof HOTIndirectPage node) {
      childOffsets.computeIfAbsent(node, HOTStoredNodeObserver::offsets);
      for (int slot = 0; slot < node.getNumChildren(); slot++) {
        watch(node.getChildReference(slot));
      }
    }
  }

  /** The offsets of the stored nodes that were loaded, in order, and again if loaded again. */
  List<Long> loadedNodes() {
    return loadedNodes;
  }

  /**
   * The offsets of the stored pages, nodes and leaves, that were read more than once. A cache hands
   * out the page it holds; only a further read makes another one.
   */
  List<Long> readAgain() {
    return List.copyOf(readAgain);
  }

  /** How often the page stored at {@code offset} was asked for, to hold it or not. */
  int requests(final long offset) {
    return requests.getOrDefault(offset, 0);
  }

  /** How often a stored leaf was asked for. */
  int loadedLeaves() {
    return loadedLeaves;
  }

  @Override
  public Object invoke(final Object self, final Method method, final Object[] args) throws Throwable {
    final Consumer<StorageEngineWriter> action = interceptor;
    if (action != null && method.getName().equals(interceptedCall)) {
      action.accept(engine);
    }
    final PageReference stored =
        method.getName().equals("loadHOTPage") && args[0] instanceof PageReference reference && isStored(reference)
            ? reference
            : null;
    final long offset =
        method.getName().startsWith("loadHOTPage") && args[0] instanceof PageReference reference && isStored(reference)
            ? reference.getKey()
            : -1;
    final Object result;
    try {
      result = method.invoke(engine, args);
    } catch (final InvocationTargetException failure) {
      throw failure.getCause();
    }
    if (offset >= 0) {
      requests.merge(offset, 1, Integer::sum);
      final Object earlier = handedOut.put(offset, result);
      if (earlier != null && earlier != result) {
        readAgain.add(offset);
      }
    }
    if (stored != null) {
      if (result instanceof HOTIndirectPage node) {
        loadedNodes.add(stored.getKey());
        childOffsets.computeIfAbsent(node, HOTStoredNodeObserver::offsets);
      } else {
        loadedLeaves++;
      }
    }
    return result;
  }

  private static boolean isStored(final PageReference reference) {
    return reference.getKey() >= 0 && reference.getLogKey() < 0 && reference.transactionLogReference() == null
        && !(reference.getPage() instanceof HOTIndirectPage);
  }

  private static long[] offsets(final HOTIndirectPage node) {
    final long[] offsets = new long[node.getNumChildren()];
    for (int slot = 0; slot < offsets.length; slot++) {
      offsets[slot] = node.getChildReference(slot).getKey();
    }
    return offsets;
  }

  /** Every node handed out still names the stored pages it named then, and nothing in the log. */
  void verifyUntouched() {
    childOffsets.forEach((node, offsets) -> {
      assertEquals(offsets.length, node.getNumChildren());
      for (int slot = 0; slot < offsets.length; slot++) {
        final PageReference child = node.getChildReference(slot);
        final String what = "child " + slot + " of the stored node " + node.getPageKey();
        assertEquals(offsets[slot], child.getKey(), what);
        assertEquals(null, child.transactionLogReference(), what + " is in the log");
      }
    });
  }
}
