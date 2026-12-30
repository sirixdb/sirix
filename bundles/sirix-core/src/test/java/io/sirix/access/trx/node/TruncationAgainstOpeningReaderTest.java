/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.io.IOStorage;
import io.sirix.io.Reader;
import io.sirix.io.RevisionIndexHolder;
import io.sirix.io.StorageProvider;
import io.sirix.io.StorageProviders;
import io.sirix.io.StorageType;
import io.sirix.io.Writer;
import io.sirix.io.bytepipe.ByteHandler;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A reader that opens a revision while a truncation removes it (TXN-404).
 *
 * <p>
 * The counterexample comes from {@code docs/model-checking/truncate/Truncate.tla}. The test states
 * the requirement and fails on the present code; set {@code SIRIX_OPEN_FAULTS=true} to run it.
 */
@Isolated
@EnabledIfEnvironmentVariable(named = "SIRIX_OPEN_FAULTS", matches = "true",
    disabledReason = "open fault, see docs/model-checking/README.md")
final class TruncationAgainstOpeningReaderTest {

  private static final int REISSUED = 2;

  private final CountDownLatch rootRead = new CountDownLatch(1);

  private final CountDownLatch goOn = new CountDownLatch(1);

  private final AtomicBoolean armed = new AtomicBoolean();

  @AfterEach
  void tearDown() throws ReflectiveOperationException {
    goOn.countDown();
    providers().remove(StorageType.FILE_CHANNEL.name());
    Databases.clearGlobalCaches();
  }

  /**
   * The reader has read the root of revision 2 when the truncation to revision 1 runs. A commit then
   * writes a new revision 2. Whatever the late reader answers, every reader that opens revision 2
   * afterwards sees what the commit wrote.
   */
  @Test
  @Verifies("TXN-404")
  void aReissuedRevisionNeverAnswersWithTheRemovedOne(@TempDir final Path root) throws Exception {
    final Path store = root.toRealPath().resolve("db");
    FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx writer = session.beginNodeTrx()) {
      while (session.getMostRecentRevisionNumber() < REISSUED) {
        FaultedStore.insert(writer, 10 + session.getMostRecentRevisionNumber());
        writer.commit();
      }
    }

    providers().put(StorageType.FILE_CHANNEL.name(), new PausingProvider());
    Databases.clearGlobalCaches();
    final String written;
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      armed.set(true);
      final CompletableFuture<Void> late = CompletableFuture.runAsync(() -> {
        try (final var reader = session.beginNodeReadOnlyTrx(REISSUED)) {
          reader.moveToDocumentRoot();
        } catch (final Exception refused) {
          // The late reader may be refused: its revision is gone.
        }
      });
      assertTrue(rootRead.await(20, TimeUnit.SECONDS), "the reader reads the root");
      try (final StorageEngineWriter writer = session.beginStorageEngineWriter()) {
        writer.truncateTo(REISSUED - 1);
      }
      goOn.countDown();
      late.get(20, TimeUnit.SECONDS);
      try (final NodeTrx writer = session.beginNodeTrx()) {
        FaultedStore.insert(writer, 99);
        writer.commit();
      }
      assertEquals(REISSUED, session.getMostRecentRevisionNumber());

      String answered;
      try {
        answered = FaultedStore.content(session, REISSUED);
      } catch (final RuntimeException | Error failure) {
        answered = failure.toString();
      }
      written = answered;
    }

    Databases.clearGlobalCaches();
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      assertEquals(FaultedStore.content(session, REISSUED), written, "the answer before the reopen");
    }
  }

  private Object pause(final Reader reader, final Method method, final Object[] arguments) throws Throwable {
    final Object result;
    try {
      result = method.invoke(reader, arguments);
    } catch (final InvocationTargetException failure) {
      throw failure.getCause();
    }
    if (method.getName().equals("readRevisionRootPage") && (int) arguments[0] == REISSUED
        && armed.compareAndSet(true, false)) {
      rootRead.countDown();
      goOn.await();
    }
    return result;
  }

  private final class PausingProvider implements StorageProvider {

    @Override
    public String getName() {
      return StorageType.FILE_CHANNEL.name();
    }

    @Override
    public boolean isAvailable() {
      return true;
    }

    @Override
    public IOStorage createStorage(final ResourceConfiguration configuration) {
      return new PausingStorage(StorageType.FILE_CHANNEL.getInstance(configuration));
    }
  }

  private final class PausingStorage implements IOStorage {

    private final IOStorage delegate;

    private PausingStorage(final IOStorage delegate) {
      this.delegate = delegate;
    }

    @Override
    public Reader createReader() {
      final Reader reader = delegate.createReader();
      return (Reader) Proxy.newProxyInstance(Reader.class.getClassLoader(), new Class<?>[] {Reader.class},
          (_, method, arguments) -> pause(reader, method, arguments));
    }

    @Override
    public Writer createWriter() {
      return delegate.createWriter();
    }

    @Override
    public void close() {
      delegate.close();
    }

    @Override
    public boolean exists() {
      return delegate.exists();
    }

    @Override
    public ByteHandler getByteHandler() {
      return delegate.getByteHandler();
    }

    @Override
    public RevisionIndexHolder getRevisionIndexHolder() {
      return delegate.getRevisionIndexHolder();
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<String, StorageProvider> providers() throws ReflectiveOperationException {
    final Field field = StorageProviders.class.getDeclaredField("PROVIDERS");
    field.setAccessible(true);
    return (Map<String, StorageProvider>) field.get(null);
  }
}
