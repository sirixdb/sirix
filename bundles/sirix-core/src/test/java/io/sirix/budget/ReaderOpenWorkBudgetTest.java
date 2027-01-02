/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import com.github.benmanes.caffeine.cache.Cache;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.RevisionInfo;
import io.sirix.api.StorageEngineReader;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.io.IOStorage;
import io.sirix.io.Reader;
import io.sirix.io.StorageProvider;
import io.sirix.io.StorageProviders;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Opening a reader reads the pages of its revision and nothing else. TXN-404 coordinates that open
 * with a truncation, and the coordination must stay in memory: every storage read an open issues is
 * counted here by method, cold and warm, so an added page, record or metadata read fails.
 */
@Isolated
@Verifies("TXN-404")
final class ReaderOpenWorkBudgetTest {

  private static final String RESOURCE = "resource";

  private static final String PROVIDER = "FILE_CHANNEL";

  /** Reads issued through any reader of the counted storage, by method name; guarded by itself. */
  private final Map<String, Integer> reads = new TreeMap<>();

  /** Raw readers the counted storage has handed out and that are not closed yet; guarded by reads. */
  private int openStorageReaders;

  /** What the next read of a revision root and the next close of a reader fail with. */
  private volatile RuntimeException rootFailure;
  private volatile RuntimeException closeFailure;

  /** Runs when a reader of the counted storage has closed. */
  private volatile Runnable onReaderClose;

  private StorageProvider provider;

  private Database<JsonResourceSession> database;

  private JsonResourceSession session;

  @TempDir
  Path directory;

  @BeforeEach
  void setUp() {
    provider = new CountingProvider();
    assertNull(providers().putIfAbsent(PROVIDER, provider), "another provider shadows " + PROVIDER);
    final Path path = directory.resolve("database");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    database = Databases.openJsonDatabase(path);
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                            .storageType(StorageType.FILE_CHANNEL)
                                                            .buildPathSummary(true)
                                                            .build()));
    session = database.beginResourceSession(RESOURCE);
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":[1,2,3]}"), JsonNodeTrx.Commit.NO);
      writer.commit();
      for (int revision = 2; revision <= 4; revision++) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertObjectRecordAsFirstChild("b" + revision, new StringValue("v"));
        writer.commit();
      }
    }
  }

  @AfterEach
  void tearDown() {
    try {
      session.close();
      database.close();
    } finally {
      providers().remove(PROVIDER, provider);
    }
  }

  @Test
  void openingAReaderReadsOnlyItsOwnRevision() {
    final Map<String, Integer> warm = Map.of("createReader", 1);
    assertReads(Map.of("createReader", 1, "readRevisionRootPage", 1), warm, () -> {
      try (StorageEngineReader reader = session.beginStorageEngineReader(2)) {
        assertEquals(2, reader.getRevisionNumber());
      }
    });
    assertReads(Map.of("createReader", 1, "read", 2, "readRevisionRootPage", 1), warm, () -> {
      try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(2)) {
        assertEquals(2, reader.getRevisionNumber());
      }
    });
    assertReads(Map.of("createReader", 1, "read", 3, "readRevisionRootPage", 1), warm, () -> {
      try (PathSummaryReader reader = session.openPathSummary(2)) {
        assertEquals(0, reader.getNodeKey());
      }
    });
    // Once loaded, the history opens nothing at all.
    assertReads(Map.of("createReader", 4, "readRevisionRootPage", 4), Map.of(),
        () -> assertEquals(4, session.getHistory().size()));
  }

  @Test
  void aRevisionThatDoesNotExistIsRefusedWithoutTouchingStorage() {
    assertReads(Map.of(), Map.of(),
        () -> assertThrows(IllegalArgumentException.class, () -> session.beginStorageEngineReader(5)));
  }

  /**
   * A truncation that overtakes an open makes it fail and start over, so a failed open keeps nothing.
   */
  @Test
  void aFailedOpenClosesItsStorageReader() {
    Databases.clearGlobalCaches();
    final int before = openStorageReaders();
    final IllegalStateException unreadable = new IllegalStateException("unreadable");
    rootFailure = unreadable;
    assertCausedBy(unreadable, assertThrows(IllegalStateException.class, () -> session.beginStorageEngineReader(2)));
    assertEquals(before, openStorageReaders());

    // A close that fails as well does not hide why the open failed.
    final IllegalStateException unclosable = new IllegalStateException("unclosable");
    rootFailure = unreadable;
    closeFailure = unclosable;
    final IllegalStateException failure =
        assertThrows(IllegalStateException.class, () -> session.beginStorageEngineReader(2));
    assertCausedBy(unreadable, failure);
    assertArrayEquals(new Throwable[] {unclosable}, failure.getSuppressed());

    try (StorageEngineReader reader = session.beginStorageEngineReader(2)) {
      assertEquals(2, reader.getRevisionNumber());
    }
    assertEquals(before, openStorageReaders());
  }

  /** The failure of a page names the page and has what went wrong as its cause (FMT-248). */
  private static void assertCausedBy(final Throwable reason, final Throwable failure) {
    Throwable cause = failure;
    while (cause != null && cause != reason) {
      cause = cause.getCause();
    }
    assertSame(reason, cause, () -> "not the reason of " + failure);
  }

  private int openStorageReaders() {
    synchronized (reads) {
      return openStorageReaders;
    }
  }

  /** A session that starts on existing history opens no reader but the requested one. */
  @Test
  void pathSummaryOfAReopenedSessionOpensOneReader() {
    session.close();
    session = database.beginResourceSession(RESOURCE);
    assertReads(Map.of("createReader", 1, "read", 3, "readRevisionRootPage", 1), Map.of("createReader", 1), () -> {
      try (PathSummaryReader reader = session.openPathSummary(2)) {
        assertEquals(0, reader.getNodeKey());
      }
    });
  }

  /**
   * A history entry is kept from the moment its reader closes. Afterwards the revision may be
   * truncated away, and an entry that arrives later would describe the revision that reuses it.
   */
  @Test
  void aHistoryEntryIsKeptBeforeItsReaderCloses() {
    Databases.clearGlobalCaches();
    final List<Integer> kept = Collections.synchronizedList(new ArrayList<>());
    // Looks at the cache only: a second load of the same revision could wait for the first one.
    onReaderClose = () -> {
      onReaderClose = null;
      keptHistoryEntries().forEach(entry -> kept.add(entry.getRevision()));
    };
    assertEquals(2, session.getHistory(2, 2).getFirst().getRevision());
    assertEquals(List.of(2), kept, "the closing reader's entry was not kept yet");
  }

  private void assertReads(final Map<String, Integer> cold, final Map<String, Integer> warm, final Runnable open) {
    Databases.clearGlobalCaches();
    assertEquals(cold, count(open), "a cold open reads more or less than its revision");
    assertEquals(warm, count(open), "an open whose pages are cached reads storage, or opens more than one reader");
  }

  private Map<String, Integer> count(final Runnable open) {
    synchronized (reads) {
      reads.clear();
    }
    open.run();
    synchronized (reads) {
      return new TreeMap<>(reads);
    }
  }

  /** Hands out the built-in file storage with every reader method that reads counted. */
  private final class CountingProvider implements StorageProvider {
    @Override
    public String getName() {
      return PROVIDER;
    }

    @Override
    public boolean isAvailable() {
      return true;
    }

    @Override
    public IOStorage createStorage(final ResourceConfiguration configuration) {
      final IOStorage builtIn = StorageType.FILE_CHANNEL.getInstance(configuration);
      return wrap(IOStorage.class, builtIn, (method, result) -> {
        if (!"createReader".equals(method)) {
          return result;
        }
        synchronized (reads) {
          reads.merge(method, 1, Integer::sum);
          openStorageReaders++;
        }
        return wrap(Reader.class, (Reader) result, this::countRead);
      });
    }

    private Object countRead(final String method, final Object result) {
      if (method.startsWith("read") || method.startsWith("getRevisionFileData")) {
        synchronized (reads) {
          reads.merge(method, 1, Integer::sum);
        }
      }
      final RuntimeException unreadable = rootFailure;
      if (unreadable != null && "readRevisionRootPage".equals(method)) {
        rootFailure = null;
        throw unreadable;
      }
      if ("close".equals(method)) {
        synchronized (reads) {
          openStorageReaders--;
        }
        final RuntimeException unclosable = closeFailure;
        if (unclosable != null) {
          closeFailure = null;
          throw unclosable;
        }
      }
      final Runnable closed = onReaderClose;
      if (closed != null && "close".equals(method)) {
        closed.run();
      }
      return result;
    }
  }

  @FunctionalInterface
  private interface Observer {
    Object observe(String method, Object result);
  }

  private static <T> T wrap(final Class<T> type, final T delegate, final Observer observer) {
    return type.cast(
        Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, arguments) -> {
          final Object result;
          try {
            result = method.invoke(delegate, arguments);
          } catch (final InvocationTargetException failure) {
            throw failure.getCause();
          }
          return observer.observe(method.getName(), result);
        }));
  }

  @SuppressWarnings("unchecked")
  private static List<RevisionInfo> keptHistoryEntries() {
    try {
      final Field field = AbstractResourceSession.class.getDeclaredField("REVISION_INFO_CACHE");
      field.setAccessible(true);
      return List.copyOf(((Cache<?, RevisionInfo>) field.get(null)).asMap().values());
    } catch (final ReflectiveOperationException failure) {
      throw new IllegalStateException("Cannot access the history cache", failure);
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<String, StorageProvider> providers() {
    try {
      final Field field = StorageProviders.class.getDeclaredField("PROVIDERS");
      field.setAccessible(true);
      return (Map<String, StorageProvider>) field.get(null);
    } catch (final ReflectiveOperationException failure) {
      throw new IllegalStateException("Cannot access the storage provider registry", failure);
    }
  }
}
