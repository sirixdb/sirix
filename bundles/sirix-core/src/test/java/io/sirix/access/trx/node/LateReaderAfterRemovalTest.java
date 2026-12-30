/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * TXN-206: a thread that reads ahead asks for its reader when the resource is already closed. The
 * interleaving is fixed here: the reader is held at the storage until the close, and whatever is
 * removed after it, are done.
 */
final class LateReaderAfterRemovalTest {

  private static final long TIMEOUT_SECONDS = 60;

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  @Verifies("TXN-206")
  void aLateReaderDoesNotPutARemovedDatabaseBack(final StorageType storage) throws Exception {
    final Path path = directory.resolve("bt");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    store(database, storage, "[1]");

    final Throwable outcome = readLate(database.beginResourceSession("contracts"), () -> {
      database.close();
      Databases.removeDatabase(path);
    });

    assertFalse(Files.exists(path), "the late reader put the directory of the removed database back");
    assertRefused(outcome);
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (Database<JsonResourceSession> replacement = Databases.openJsonDatabase(path)) {
      store(replacement, storage, "[1,2]");
      assertMembers(replacement, 2);
    }
  }

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  @Verifies("TXN-206")
  void aLateReaderDoesNotTakeTheNameOfARemovedResource(final StorageType storage) throws Exception {
    final Path path = directory.resolve("bt");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      store(database, storage, "[1]");
      final JsonResourceSession session = database.beginResourceSession("contracts");

      final Path resource = session.getResourceConfig().getResource();
      final Throwable outcome = readLate(session, () -> {
        session.close();
        database.removeResource("contracts");
      });

      assertFalse(Files.exists(resource), "the late reader put the directory of the removed resource back");
      assertRefused(outcome);
      store(database, storage, "[1,2]");
      assertMembers(database, 2);
    }
  }

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  @Verifies("TXN-206")
  void aLateReaderIsRefusedAlthoughTheFilesAreThere(final StorageType storage) throws Exception {
    final Path path = directory.resolve("bt");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    store(database, storage, "[1]");

    assertRefused(readLate(database.beginResourceSession("contracts"), database::close));

    try (Database<JsonResourceSession> reopened = Databases.openJsonDatabase(path)) {
      assertMembers(reopened, 1);
    }
  }

  /**
   * Only the close refuses a reader: one that comes before the first write finds an empty storage.
   */
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  @Verifies("TXN-206")
  void aReaderOfAnOpenStorageWithoutFilesIsNotRefused(final StorageType storage) {
    final Path resource = directory.resolve("resource");
    final ResourceConfiguration configuration =
        ResourceConfiguration.newBuilder("resource").storageType(storage).build();
    configuration.resourcePath = resource;
    final IOStorage opened = storage.getInstance(configuration);
    try {
      opened.createReader().close();
      assertFalse(opened.exists());
    } finally {
      opened.close();
    }
  }

  private static void assertRefused(final Throwable outcome) {
    final IllegalStateException refusal = assertInstanceOf(IllegalStateException.class, outcome);
    assertTrue(String.valueOf(refusal.getMessage()).contains("The storage is closed"), refusal::toString);
  }

  /**
   * Run {@code retire} while a reader of {@code session} waits at the storage, then let it go on.
   *
   * @return what the opening of that reader failed with
   */
  private static Throwable readLate(final JsonResourceSession session, final Runnable retire) throws Exception {
    final CountDownLatch atStorage = new CountDownLatch(1);
    final CountDownLatch retired = new CountDownLatch(1);
    holdReaders(session, atStorage, retired);
    try (ExecutorService readAhead = Executors.newSingleThreadExecutor()) {
      final Future<JsonNodeReadOnlyTrx> late = readAhead.submit(() -> session.beginNodeReadOnlyTrx(1));
      try {
        assertTrue(atStorage.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "the premise: the reader reached the storage");
        retire.run();
      } finally {
        retired.countDown();
      }
      return assertThrows(ExecutionException.class, () -> late.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)).getCause();
    }
  }

  /** The storage belongs to the resource, not to the user's session, so the last close closes it. */
  private static void holdReaders(final JsonResourceSession session, final CountDownLatch atStorage,
      final CountDownLatch retired) throws ReflectiveOperationException {
    final Field field = AbstractResourceSession.class.getDeclaredField("storage");
    field.setAccessible(true);
    final IOStorage real = (IOStorage) field.get(session);
    final IOStorage held = mock(IOStorage.class, delegatesTo(real));
    doAnswer(open -> {
      atStorage.countDown();
      assertTrue(retired.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
      return real.createReader();
    }).when(held).createReader();
    field.set(session, held);
  }

  private static void store(final Database<JsonResourceSession> database, final StorageType storage,
      final String json) {
    assertTrue(database.createResource(ResourceConfiguration.newBuilder("contracts").storageType(storage).build()));
    try (JsonResourceSession session = database.beginResourceSession("contracts");
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
  }

  private static void assertMembers(final Database<JsonResourceSession> database, final int members) {
    try (JsonResourceSession session = database.beginResourceSession("contracts");
        JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertTrue(reader.moveToDocumentRoot() && reader.moveToFirstChild());
      assertEquals(members, reader.getChildCount());
    }
  }
}
