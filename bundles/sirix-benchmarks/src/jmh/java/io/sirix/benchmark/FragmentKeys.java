/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.interfaces.PageFragmentKey;

import java.lang.reflect.Constructor;

/**
 * Entries of older fragments for the benchmarks that write a parent page themselves. The builds
 * between the first form of FMT-249 and the one of today stored a checksum in each entry and refuse
 * a page without it; those before and behind them have no place for one. The driver compiles this
 * source with each of them, so the constructor is looked up at run time.
 */
final class FragmentKeys {
  private static final Constructor<?> WITH_CHECKSUM = withChecksum();

  private FragmentKeys() {}

  /** The entry of the fragment at {@code key}, with {@code checksum} if this build stores one. */
  static PageFragmentKey of(final int revision, final long key, final long checksum) {
    if (WITH_CHECKSUM == null) {
      return new PageFragmentKeyImpl(revision, key, 0, 0);
    }
    try {
      return (PageFragmentKey) WITH_CHECKSUM.newInstance(revision, key, 0L, 0L, true, checksum);
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException("cannot make a fragment entry with a checksum", e);
    }
  }

  private static Constructor<?> withChecksum() {
    for (final Constructor<?> constructor : PageFragmentKeyImpl.class.getConstructors()) {
      if (constructor.getParameterCount() == 6) {
        return constructor;
      }
    }
    return null;
  }
}
