/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.foreign.MemorySegment;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A member whose value is too long for its record leaves a mark there, and a cursor that meets the
 * mark takes a slower way. Every other record of the page has to be told apart from it by one byte.
 */
final class OverflowDescriptorsOfAPageTest {

  private static final int SMALL_MEMBERS = 40;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  @DisplayName("only a text or a number that is stored elsewhere is marked")
  void onlyLongValuesAreMarked() {
    final Path file = directory.resolve("d");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(file)));
    try (var database = Databases.openJsonDatabase(file)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder("r").build()));
      try (var session = database.beginResourceSession("r")) {
        final Map<Long, NodeKind> longValues = new HashMap<>();
        try (var writer = session.beginNodeTrx()) {
          writer.insertObjectAsFirstChild();
          final long object = writer.getNodeKey();
          for (int i = 0; i < SMALL_MEMBERS; i++) {
            // Values of every length and type of number, so that the byte read is not always the same.
            writer.insertObjectRecordAsFirstChild("text" + i, new StringValue("x".repeat(i * 7)));
            writer.moveTo(object);
            writer.insertObjectRecordAsFirstChild("number" + i, new NumberValue(number(i)));
            writer.moveTo(object);
          }
          writer.insertObjectRecordAsFirstChild("long", new StringValue("y".repeat(200_000)));
          longValues.put(writer.getNodeKey(), NodeKind.OBJECT_NAMED_STRING);
          writer.moveTo(object);
          writer.insertObjectRecordAsFirstChild("digits", new NumberValue(BigInteger.ONE.shiftLeft(1_000_000)));
          longValues.put(writer.getNodeKey(), NodeKind.OBJECT_NAMED_NUMBER);
          writer.commit();
        }
        try (var reader = session.beginNodeReadOnlyTrx()) {
          final var storage = reader.getStorageEngineReader();
          final var found = storage.getRecordPage(new IndexLogKey(IndexType.DOCUMENT, 0, 0, 1));
          assertNotNull(found);
          final KeyValueLeafPage page = assertInstanceOf(KeyValueLeafPage.class, found.page());
          final MemorySegment stored = page.getSlottedPage();
          assertNotNull(stored);
          final Map<Long, NodeKind> marked = new HashMap<>();
          for (int slot = 0; slot <= reader.getMaxNodeKey(); slot++) {
            page.ensureChunkFor(slot);
            final long entry = PageLayout.getDirEntry(stored, slot);
            final int kind = PageLayout.dirEntryNodeKindId(entry);
            final boolean namedString = kind == KeyValueLeafPage.FUSED_OBJECT_NAMED_STRING_KIND_ID;
            final boolean isMarked = (namedString || kind == NodeKind.OBJECT_NAMED_NUMBER.getId())
                && page.isFusedOverflowDescriptor(slot,
                    PageLayout.heapAbsoluteOffset(PageLayout.dirEntryHeapOffset(entry)), namedString);
            assertEquals(page.isFusedOverflowDescriptor(slot), isMarked, "slot " + slot);
            if (isMarked) {
              marked.put((long) slot, NodeKind.getKind((byte) kind));
            }
          }
          assertEquals(longValues, marked);
        }
      }
    }
  }

  @Test
  @DisplayName("a cursor that stands on a neighbour goes to the member with the long value")
  void aCursorGoesToALongValue() {
    final Path file = directory.resolve("cursor");
    final String text = "y".repeat(200_000);
    final BigInteger digits = BigInteger.ONE.shiftLeft(1_000_000);
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(file)));
    try (var database = Databases.openJsonDatabase(file)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder("r").build()));
      try (var session = database.beginResourceSession("r")) {
        final long small;
        final long longText;
        final long longNumber;
        try (var writer = session.beginNodeTrx()) {
          writer.insertObjectAsFirstChild();
          final long object = writer.getNodeKey();
          writer.insertObjectRecordAsFirstChild("digits", new NumberValue(digits));
          longNumber = writer.getNodeKey();
          writer.moveTo(object);
          writer.insertObjectRecordAsFirstChild("long", new StringValue(text));
          longText = writer.getNodeKey();
          writer.moveTo(object);
          writer.insertObjectRecordAsFirstChild("small", new StringValue("s"));
          small = writer.getNodeKey();
          writer.commit();
        }
        try (var reader = session.beginNodeReadOnlyTrx()) {
          for (int round = 0; round < 2; round++) {
            assertTrue(reader.moveTo(small));
            assertEquals("s", reader.getValue());
            assertTrue(reader.moveTo(longText));
            assertEquals(longText, reader.getNodeKey());
            assertEquals("long", reader.getName().getLocalName());
            assertEquals(text, reader.getValue());
            assertTrue(reader.moveTo(small));
            assertEquals(small, reader.getNodeKey());
            assertTrue(reader.moveTo(longNumber));
            assertEquals(longNumber, reader.getNodeKey());
            assertEquals(digits, reader.getNumberValue());
          }
        }
      }
    }
  }

  private static Number number(final int i) {
    return switch (i % 5) {
      case 0 -> i;
      case 1 -> Long.MAX_VALUE - i;
      case 2 -> i + 0.5;
      case 3 -> BigDecimal.valueOf(i, 3);
      default -> BigInteger.TEN.pow(20 + i);
    };
  }
}
