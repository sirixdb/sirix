package io.sirix.access;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.sirix.api.Database;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.BufferManager;
import io.sirix.cache.BufferManagerImpl;
import io.sirix.cache.PageCache;
import io.sirix.cache.ShardedPageCache;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Runs alone: global allocator and cache policy deliberately cannot be resized between tests. */
final class ConfigurationStartupTest {
  /** An odd allowance: no frame cache may take a rounded share of it for a cap. */
  private static final long ALLOWANCE = (64L << 20) + 7;

  @TempDir
  Path directory;

  @BeforeEach
  void resetManagerForAnIndependentStartupObservation() throws Exception {
    // PIT can reuse its JVM. Reset only the cache owner; the allocator's first allowance stays fixed.
    final Field manager = Databases.class.getDeclaredField("GLOBAL_BUFFER_MANAGER");
    manager.setAccessible(true);
    final BufferManager existing = (BufferManager) manager.get(null);
    if (existing != null) {
      existing.close();
    }
    manager.set(null, null);
  }

  @ParameterizedTest
  @ValueSource(strings = {Databases.PROP_RECORD_PAGE_CACHE, Databases.PROP_RECORD_PAGE_FRAGMENT_CACHE})
  @DisplayName("MEM-201: a removed frame-cache cap fails startup until it is unset")
  void aRemovedFrameCacheCapFailsStartupUntilItIsUnset(final String property) {
    // The same allowance as the other startup observation: the first initialization wins.
    Allocators.getInstance().init(ALLOWANCE);
    final String previous = System.getProperty(property);
    System.setProperty(property, "1073741824");
    try {
      final IllegalArgumentException refusal =
          assertThrows(IllegalArgumentException.class, Databases::getGlobalBufferManager);

      assertTrue(refusal.getMessage().contains(property), refusal.getMessage());
      assertTrue(refusal.getMessage().contains("sirix.allocator.maxSize"), refusal.getMessage());
      assertNull(Databases.peekGlobalBufferManager(), "a refused startup must leave no buffer manager behind");
    } finally {
      if (previous == null) {
        System.clearProperty(property);
      } else {
        System.setProperty(property, previous);
      }
    }
    final BufferManagerImpl started = (BufferManagerImpl) Databases.getGlobalBufferManager();
    assertEquals(0L, started.getRecordPageCacheMaxWeightBytes(), "without the property the cache has no cap");
    assertEquals(0L, started.getRecordPageFragmentCacheMaxWeightBytes());
  }

  @Test
  void persistedRequestsCannotResizeTheProcessAndLogsDescribeEffectiveCaps() {
    assertEquals(128L << 20, DatabaseConfiguration.defaultSegmentAllocationSize(),
        "the launcher cap must also be the pre-database cache startup request");
    final long allowance = ALLOWANCE;
    Allocators.getInstance().init(allowance);
    final Logger logger = (Logger) LoggerFactory.getLogger(Databases.class);
    final Logger cacheLogger = (Logger) LoggerFactory.getLogger(BufferManagerImpl.class);
    final ListAppender<ILoggingEvent> events = new ListAppender<>();
    events.start();
    logger.addAppender(events);
    cacheLogger.addAppender(events);
    final Path first = directory.resolve("first");
    final Path second = directory.resolve("second");
    try {
      final BufferManager manager = Databases.getGlobalBufferManager();
      assertTrue(
          Databases.createJsonDatabase(new DatabaseConfiguration(first).setMaxSegmentAllocationSize(128L << 20)));
      assertEquals(allowance, Allocators.getInstance().getMaxBufferSize());
      // MEM-201: no frame cache has a cap by default; the allocator's frame budget bounds them jointly.
      final BufferManagerImpl shared = (BufferManagerImpl) manager;
      assertEquals(0L, shared.getRecordPageCacheMaxWeightBytes());
      assertEquals(0L, shared.getRecordPageFragmentCacheMaxWeightBytes());
      assertEquals(0L, shared.getHOTLeafPageCacheMaxWeightBytes());
      assertEquals(0L, shared.getNativeHOTLeafFragmentCacheMaxWeightBytes());
      // The heap-only HOT caches keep the bounds they had while record pages took half the allowance:
      // a quarter of that half is the HOT allowance, less the 2 MiB fragment share, of which the
      // resolved slots take 1/16 and the verified blobs half as much again.
      assertEquals(393_216L, shared.getHOTMiniPageCacheMaxWeightBytes());
      assertEquals(196_608L, shared.getProjectionBlobCache().getMaxWeightBytes());
      assertEquals(7, ((PageCache) manager.getPageCache()).maxEntries());
      for (final String expected : new String[] {
          "Initializing global BufferManager with effective allocator allowance: 67108871 bytes",
          "  - RevisionRootPageCache size: 20000 entries (default)", "  - NamesCache size: 500 (fixed)",
          "  - PathSummaryCache size: 20 (fixed)",
          "GLOBAL ClockSweeper threads started (PostgreSQL bgwriter pattern)"}) {
        assertTrue(events.list.stream().anyMatch(event -> event.getFormattedMessage().equals(expected)), expected);
      }
      assertTrue(
          events.list.stream().anyMatch(event -> event.getFormattedMessage().equals("  - PageCache: 7 entries")));
      assertTrue(
          events.list.stream()
                     .anyMatch(event -> event.getFormattedMessage()
                                             .equals("  - Frame cache caps in bytes (0: none): RecordPageCache 0, "
                                                 + "RecordPageFragmentCache 0, HOTLeafPageCache 0, "
                                                 + "native HOTLeafFragmentCache 0")));
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(first)) {
        assertTrue(
            Databases.createJsonDatabase(new DatabaseConfiguration(second).setMaxSegmentAllocationSize(256L << 20)));
        assertEquals(allowance, Allocators.getInstance().getMaxBufferSize());
        assertTrue(
            events.list.stream()
                       .anyMatch(
                           event -> event.getFormattedMessage()
                                         .equals(
                                             "Allocator startup request: 268435456 bytes; effective process allowance: 67108871 bytes. "
                                                 + "The first initialization wins; later database requests do not resize it.")));
        assertEquals(128L << 20, database.getDatabaseConfig().getMaxSegmentAllocationSize());
      }
      final String previousEntries = System.getProperty("sirix.cache.page.max.entries");
      final String previousBytes = System.getProperty("sirix.cache.page");
      try {
        System.clearProperty("sirix.cache.page.max.entries");
        System.clearProperty("sirix.cache.page");
        Databases.reinitializeBufferManagerForTesting(48L << 20, 8L << 20, 3_000L);
        assertEquals(3, ((PageCache) Databases.getGlobalBufferManager().getPageCache()).maxEntries());
        assertEquals(48L << 20,
            ((ShardedPageCache<?>) Databases.getGlobalBufferManager().getRecordPageCache()).getMaxWeightBytes());
        assertEquals(8L << 20, ((ShardedPageCache<?>) Databases.getGlobalBufferManager()
                                                               .getRecordPageFragmentCache()).getMaxWeightBytes());
        Databases.reinitializeBufferManagerForTesting(48L << 20, 8L << 20);
        assertEquals(50_000, ((PageCache) Databases.getGlobalBufferManager().getPageCache()).maxEntries());
        final BufferManagerImpl capped = (BufferManagerImpl) Databases.getGlobalBufferManager();
        assertEquals(12L << 20,
            capped.getHOTLeafPageCacheMaxWeightBytes() + capped.getNativeHOTLeafFragmentCacheMaxWeightBytes()
                + capped.getHOTMiniPageCacheMaxWeightBytes() + capped.getProjectionBlobCache().getMaxWeightBytes(),
            "a record-page cap sizes the HOT caches at a quarter of it");
        // A non-positive weight is no cap: what a test saved from the default manager restores it.
        Databases.reinitializeBufferManagerForTesting(0L, 8L << 20);
        final BufferManagerImpl restored = (BufferManagerImpl) Databases.getGlobalBufferManager();
        assertEquals(0L, restored.getRecordPageCacheMaxWeightBytes());
        assertEquals(8L << 20, restored.getRecordPageFragmentCacheMaxWeightBytes());
        assertEquals(0L, restored.getHOTLeafPageCacheMaxWeightBytes());
        assertEquals(393_216L, restored.getHOTMiniPageCacheMaxWeightBytes());
        Databases.reinitializeBufferManagerForTesting(48L << 20, 0L);
        assertEquals(48L << 20,
            ((BufferManagerImpl) Databases.getGlobalBufferManager()).getRecordPageCacheMaxWeightBytes());
        assertEquals(0L,
            ((BufferManagerImpl) Databases.getGlobalBufferManager()).getRecordPageFragmentCacheMaxWeightBytes());
        for (final String expected : new String[] {"  - RecordPageCache: 50331648 bytes (48 MB)",
            "  - RecordPageFragmentCache: 8388608 bytes (8 MB)",
            "  - PageCache legacy estimate: 3000 bytes; effective entry cap logged by PageCache",
            "  - PageCache legacy estimate: 50000000 bytes; effective entry cap logged by PageCache",
            "  - PageCache: 3 entries", "  - PageCache: 50000 entries"}) {
          assertTrue(events.list.stream().anyMatch(event -> event.getFormattedMessage().equals(expected)), expected);
        }
      } finally {
        if (previousEntries != null) {
          System.setProperty("sirix.cache.page.max.entries", previousEntries);
        }
        if (previousBytes != null) {
          System.setProperty("sirix.cache.page", previousBytes);
        }
      }
    } finally {
      logger.detachAppender(events);
      cacheLogger.detachAppender(events);
      events.stop();
      Databases.removeDatabase(first);
      Databases.removeDatabase(second);
    }
  }
}
