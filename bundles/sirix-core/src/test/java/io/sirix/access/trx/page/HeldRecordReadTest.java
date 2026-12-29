/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.MemorySegmentAllocator;
import io.sirix.index.IndexType;
import io.sirix.node.json.StringNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NamePage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.Fixed;
import io.sirix.settings.StringCompressionType;
import io.sirix.utils.FSSTCompressor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.foreign.Arena;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A page may hold a record as an object beside its slots, and a read has to answer with it
 * ({@link StorageEngineReader#getValue}). A compressed string is readable only with the symbol table
 * its page names, so the read hands the record that table.
 */
final class HeldRecordReadTest {

  private static final String RESOURCE = "resource";

  private static final long NODE_KEY = 7;

  private static final String TEXT = "the quick brown fox jumps over the lazy dog, the quick brown fox";

  @TempDir
  Path directory;

  @BeforeEach
  void createResource() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).stringCompressionType(StringCompressionType.FSST).build());
    }
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void aHeldRecordIsReadAndACompressedOneIsReadableWithTheTableOfItsPage() {
    final byte[] table = symbolTable();
    final byte[] compressed = FSSTCompressor.encode(TEXT.getBytes(StandardCharsets.UTF_8), table);
    assertEquals(FSSTCompressor.HEADER_COMPRESSED, compressed[0], "the example has to be compressed");

    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final Arena arena = Arena.ofConfined()) {
      final long tableId;
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1]"), JsonNodeTrx.Commit.NO);
        tableId = store(table, writer.getStorageEngineWriter());
        writer.commit();
      }
      try (final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
        assertTrue(cursor.moveToFirstChild(), "a read of a document page loads the symbol tables");
        final StorageEngineReader reader = cursor.getStorageEngineReader();
        final KeyValueLeafPage page = new KeyValueLeafPage(0, IndexType.DOCUMENT, session.getResourceConfig(),
            reader.getRevisionNumber(), arena.allocate(MemorySegmentAllocator.SIXTYFOUR_KB), null);
        try {
          page.setFsstSymbolTableId(tableId);
          final StringNode held = string(session.getResourceConfig(), compressed);
          page.setRecord(held);

          final StringNode read = assertInstanceOf(StringNode.class, reader.getValue(page, NODE_KEY));

          assertSame(held, read);
          assertEquals(TEXT, read.getValue());
        } finally {
          page.close();
        }
      }
    }
  }

  private static StringNode string(final ResourceConfiguration configuration, final byte[] value) {
    final long none = Fixed.NULL_NODE_KEY.getStandardProperty();
    return new StringNode(NODE_KEY, 1, Constants.NULL_REVISION_NUMBER, 1, none, none, 0, value,
        configuration.nodeHashFunction, (byte[]) null, true, null);
  }

  private static byte[] symbolTable() {
    final List<byte[]> samples = new ArrayList<>();
    for (int i = 0; i < 2 * FSSTCompressor.MIN_SAMPLES_FOR_TABLE; i++) {
      samples.add((TEXT + ' ' + i).getBytes(StandardCharsets.UTF_8));
    }
    return FSSTCompressor.buildSymbolTable(samples);
  }

  private static long store(final byte[] table, final StorageEngineWriter writer) {
    final NamePage names = writer.getNamePage(writer.getActualRevisionRootPage());
    return names.setFsstSymbolTable(table, DatabaseType.JSON, writer, writer.getLog());
  }
}
