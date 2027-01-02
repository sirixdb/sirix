package io.sirix.cache;

import io.sirix.index.name.Names;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Names are cached by database, resource and revision number. A truncate gives revision numbers to
 * later commits, and a database made again takes the id of the one before it: the names of what was
 * removed must go, and no others.
 */
@ExtendWith(PoolReliefRestored.class)
final class NamesCacheSweepTest {
  private static final NamesCacheKey OWN = new NamesCacheKey(1, 2, 3, 0);
  private static final NamesCacheKey OTHER_RESOURCE = new NamesCacheKey(1, 5, 3, 0);
  private static final NamesCacheKey OTHER_DATABASE = new NamesCacheKey(7, 2, 3, 0);

  @Test
  @Verifies("TXN-404")
  void theNamesOfOneResourceOrOfOneDatabaseAreDroppedAndNoOthers() {
    try (BufferManagerImpl manager = new BufferManagerImpl(1L << 20, 1L << 28, 1L << 20, 4, 16, 4)) {
      final NamesCache names = manager.getNamesCache();
      for (final NamesCacheKey key : new NamesCacheKey[] {OWN, OTHER_RESOURCE, OTHER_DATABASE}) {
        names.put(key, Names.getInstance(0));
      }

      manager.clearCachesForResource(1, 2);
      assertNull(names.get(OWN), "the names of the resource are dropped");
      assertNotNull(names.get(OTHER_RESOURCE), "another resource of the database keeps its names");
      assertNotNull(names.get(OTHER_DATABASE), "the resource of the same id in another database keeps its names");

      names.put(OWN, Names.getInstance(0));
      manager.clearCachesForDatabase(1);
      assertNull(names.get(OWN), "the names of every resource of the database are dropped");
      assertNull(names.get(OTHER_RESOURCE), "the names of every resource of the database are dropped");
      assertNotNull(names.get(OTHER_DATABASE), "another database keeps its names");
    }
  }
}
