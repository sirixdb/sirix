/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.interfaces.PageFragmentKey;

import java.lang.reflect.Constructor;

/**
 * Entries of older fragments for the benchmarks that write a parent page themselves. The entry of
 * today has the revision and the key. Older builds had the identifiers of the resource behind them,
 * and the builds of the first form of FMT-249 a checksum too, without which they refuse the page.
 * The driver compiles this source with each of them, so the constructor is looked up at run time.
 */
final class FragmentKeys {
  private static final Constructor<?> LONGEST = longest();

  private FragmentKeys() {}

  /** The entry of the fragment at {@code key}, with {@code checksum} if this build stores one. */
  static PageFragmentKey of(final int revision, final long key, final long checksum) {
    try {
      return (PageFragmentKey) switch (LONGEST.getParameterCount()) {
        case 2 -> LONGEST.newInstance(revision, key);
        case 4 -> LONGEST.newInstance(revision, key, 0L, 0L);
        case 6 -> LONGEST.newInstance(revision, key, 0L, 0L, true, checksum);
        default -> throw new IllegalStateException("unknown entry of a fragment: " + LONGEST);
      };
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException("cannot make the entry of a fragment", e);
    }
  }

  private static Constructor<?> longest() {
    Constructor<?> longest = PageFragmentKeyImpl.class.getConstructors()[0];
    for (final Constructor<?> constructor : PageFragmentKeyImpl.class.getConstructors()) {
      if (constructor.getParameterCount() > longest.getParameterCount()) {
        longest = constructor;
      }
    }
    return longest;
  }
}
