/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.filechannel;

import io.sirix.access.DatabaseConfiguration.DatabasePaths;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.io.IOStorage;
import io.sirix.io.Reader;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.Encryptor;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Which history the references of a page name that a storage reader has read (TXN-404). */
@Verifies("TXN-404")
final class ReaderCacheIdentityTest {

  @TempDir
  Path root;

  @AfterEach
  void tearDown() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @CsvSource({"FILE_CHANNEL, false, false", "FILE_CHANNEL, true, false", "MEMORY_MAPPED, false, false",
      "MEMORY_MAPPED, true, false", "FILE_CHANNEL, false, true", "FILE_CHANNEL, true, true"})
  void aBoundReaderNamesTheHistoryItIsBoundTo(final StorageType type, final boolean ofAWriter, final boolean encrypted)
      throws Exception {
    final Path store = root.toRealPath().resolve("db");
    final ResourceConfiguration.Builder resource =
        ResourceConfiguration.newBuilder(FaultedStore.RESOURCE).storageType(type);
    if (encrypted) {
      resource.byteHandlerPipeline(new ByteHandlerPipeline(
          new Encryptor(store.resolve(DatabasePaths.DATA.getFile()).resolve(FaultedStore.RESOURCE))));
    }
    FaultedStore.create(store, Flavor.JSON, resource);
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      final ResourceConfiguration configuration = session.getResourceConfig();
      final long databaseId = configuration.getDatabaseId();
      final long identity = configuration.getCacheIdentity();
      final IOStorage storage = type.getInstance(configuration);
      try (final Reader reader = ofAWriter
          ? storage.createWriter()
          : storage.createReader()) {
        assertNames(databaseId, identity, reader, configuration);

        reader.bindCacheIdentity(databaseId + 1, identity + 1);

        assertNames(databaseId + 1, identity + 1, reader, configuration);
      } finally {
        storage.close();
      }
    }
  }

  private static void assertNames(final long databaseId, final long identity, final Reader reader,
      final ResourceConfiguration configuration) {
    final PageReference names = reader.readRevisionRootPage(1, configuration).getNamePageReference();
    assertEquals(databaseId, names.getDatabaseId());
    assertEquals(identity, names.getResourceId());
  }
}
