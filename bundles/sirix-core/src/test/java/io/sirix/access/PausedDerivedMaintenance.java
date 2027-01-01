/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.api.Database;
import io.sirix.index.aggregate.DerivedIndexMaintainer;

import java.lang.reflect.Field;

/**
 * Pauses the maintenance of derived resources before a database opens its first resource.
 *
 * <p>
 * The first session of a resource with a derived sibling registers it, and that wakes the
 * background worker. A test that pauses afterwards races with it: whether the worker has published
 * its first batch by then depends on the scheduler. The pause belongs to the maintainer of the
 * whole database, so a maintainer that is paused already never starts on a resource by itself.
 */
public final class PausedDerivedMaintenance {

  private PausedDerivedMaintenance() {
    throw new AssertionError("no instances");
  }

  /**
   * Pauses the maintenance of a database that has no open resource yet.
   *
   * @param database a handle that {@link Databases} returned
   */
  public static void of(final Database<?> database) {
    try {
      final Field owner = DatabaseHandle.class.getDeclaredField("owner");
      owner.setAccessible(true);
      final LocalDatabase<?, ?> local = ((Databases.OpenDatabase<?>) owner.get(database)).localDatabase;
      final Field field = LocalDatabase.class.getDeclaredField("derivedMaintainer");
      field.setAccessible(true);
      synchronized (local) {
        DerivedIndexMaintainer maintainer = (DerivedIndexMaintainer) field.get(local);
        if (maintainer == null) {
          maintainer = new DerivedIndexMaintainer(local.getName(), local.getNotifications().getCommitsInProgress());
          field.set(local, maintainer);
        }
        maintainer.pause();
      }
    } catch (final ReflectiveOperationException e) {
      throw new LinkageError("the owner of the maintainer has changed", e);
    }
  }
}
