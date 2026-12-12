/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.UnsupportedStoreFeatureException;
import io.sirix.io.IOStorage;
import io.sirix.io.PageHasher;
import io.sirix.io.StorageType;
import io.sirix.page.StoreFeatures;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-222 on a whole store: a store whose beacons carry the reserved {@code incompat} bit is
 * refused when its resource is opened, and a store written through the public API never carries an
 * {@code incompat} bit.
 */
@DisplayName("Reserved store feature bit for access-group encryption")
final class ReservedStoreFeatureConformanceTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  @DisplayName("a store that carries incompat bit 0 is refused at open, naming the reservation")
  void storeWithTheReservedBitIsRefusedAtOpen(final StorageType storageType) throws IOException {
    final Path databasePath = directory.resolve("db");
    final ResourceConfiguration config;
    final int revisions;
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(storageType).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        config = session.getResourceConfig();
        try (final JsonNodeTrx trx = session.beginNodeTrx()) {
          trx.commit();
        }
        revisions = session.getMostRecentRevisionNumber() + 1;
      }
    }
    final Path dataFile = config.resourcePath.resolve("data").resolve(IOStorage.FILENAME);

    // Unchanged beacons except for the feature words: the store opens before the bit is installed.
    replaceBeacons(dataFile, revisions, StoreFeatures.NONE);
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEquals(revisions - 1, session.getMostRecentRevisionNumber());
    }

    replaceBeacons(dataFile, revisions, new StoreFeatures(1, 0, 0));
    Databases.clearGlobalCaches();
    final byte[] before = Files.readAllBytes(dataFile);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      final UnsupportedStoreFeatureException refusal =
          assertThrows(UnsupportedStoreFeatureException.class, () -> database.beginResourceSession(RESOURCE));
      assertTrue(refusal.getMessage().contains("reserved for access-group encryption"), refusal.getMessage());
      assertTrue(refusal.getMessage().contains("not supported in this version"), refusal.getMessage());
    }
    assertArrayEquals(before, Files.readAllBytes(dataFile), "a refused open changes no byte");
  }

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  @DisplayName("a store written through the API carries no incompat bit, a revert included")
  void writtenStoresCarryNoIncompatBit(final StorageType storageType) {
    final Path databasePath = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(storageType).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertEquals(0, features(session).incompat(), "a new resource");
        try (final JsonNodeTrx trx = session.beginNodeTrx()) {
          trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[\"first\"]"), JsonNodeTrx.Commit.NO);
          trx.commit();
          assertEquals(0, features(session).incompat(), "after an insert");
          trx.moveToDocumentRoot();
          trx.moveToFirstChild();
          trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"second\":2}"), JsonNodeTrx.Commit.NO);
          trx.commit();
        }
        try (final JsonNodeTrx trx = session.beginNodeTrx()) {
          trx.revertTo(1);
          trx.commit();
        }
        final StoreFeatures afterRevert = features(session);
        // The revert publishes the one feature bit 1.0 knows, in the readOnlyCompat word.
        assertEquals(StoreFeatures.CONDITIONAL_WRITE_METADATA, afterRevert.readOnlyCompat());
        assertEquals(0, afterRevert.incompat(), "after a revert");
      }
    }
  }

  private static StoreFeatures features(final JsonResourceSession session) {
    try (final JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      return rtx.getStorageEngineReader().getUberPage().getFeatures();
    }
  }

  /** Writes both beacons by hand from FMT-107 and FMT-205: length, uber payload, XXH3-64 trailer. */
  private static void replaceBeacons(final Path dataFile, final int revisions, final StoreFeatures features)
      throws IOException {
    final ByteBuffer payload;
    if (features.isEmpty()) {
      payload = ByteBuffer.allocate(7).order(ByteOrder.LITTLE_ENDIAN);
      payload.put(new byte[] {3, 0, 0});
    } else {
      payload = ByteBuffer.allocate(22).order(ByteOrder.LITTLE_ENDIAN);
      payload.put(new byte[] {3, 0, (byte) 0x80, 14, (byte) 0xC1, 12});
      payload.putInt(features.incompat()).putInt(features.readOnlyCompat()).putInt(features.compat());
    }
    payload.putInt(revisions);
    final ByteBuffer slot = ByteBuffer.allocate(IOStorage.BEACON_SLOT_BYTES).order(ByteOrder.LITTLE_ENDIAN);
    slot.putInt(payload.capacity()).put(payload.array());
    slot.order(ByteOrder.BIG_ENDIAN).putLong(PageHasher.computeLong(payload.array()));
    try (final FileChannel channel = FileChannel.open(dataFile, StandardOpenOption.WRITE)) {
      for (final long offset : new long[] {IOStorage.PRIMARY_BEACON_OFFSET, IOStorage.SECONDARY_BEACON_OFFSET}) {
        slot.clear();
        while (slot.hasRemaining()) {
          channel.write(slot, offset + slot.position());
        }
      }
      channel.force(true);
    }
  }
}
