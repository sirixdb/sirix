/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.node.DeltaVarIntCodec;
import io.sirix.node.NodeKind;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The text a page reads for a field without a node is the text of the node, compressed or not. */
@Verifies("QRY-206")
final class CompressedFieldTextReadTest {

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("a page reads the text of every field, compressed or not")
  void pageAndNodeReadTheSameText(final VersioningType versioning) {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    // Only a slotted page has a compressed field of its own. Records as alike as these become rows.
    try (ForcedForms _ = ForcedForms.slotted(); Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r")
                                                   .versioningApproach(versioning)
                                                   .stringCompressionType(StringCompressionType.FSST)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("r")) {
        final StringBuilder records = new StringBuilder("[");
        for (int i = 0; i < 400; i++) {
          records.append(i == 0
              ? ""
              : ",")
                 .append("{\"t\":\"https://example.org/catalogue/products/\u00fc/item-")
                 .append(i)
                 .append("\",\"s\":\"")
                 .append((char) ('a' + i % 26))
                 .append("\"}");
        }
        try (JsonNodeTrx wtx = session.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(records.append(']').toString()),
              JsonNodeTrx.Commit.NO);
          wtx.commit();
          wtx.moveTo(3);
          assertEquals(NodeKind.OBJECT_NAMED_STRING, wtx.getKind());
          wtx.setStringValue("changed");
          wtx.commit();
        }
        for (int revision = 1; revision <= 2; revision++) {
          assertEveryField(session, revision);
        }
      }
    }
  }

  private static void assertEveryField(final JsonResourceSession session, final int revision) {
    int compressed = 0;
    int plain = 0;
    try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      final StorageEngineReader reader = rtx.getStorageEngineReader();
      for (long key = 1; key <= rtx.getMaxNodeKey(); key++) {
        if (!rtx.moveTo(key) || rtx.getKind() != NodeKind.OBJECT_NAMED_STRING) {
          continue;
        }
        final var loaded = requirePresent(reader.getRecordPage(
            new IndexLogKey(IndexType.DOCUMENT, key >> Constants.NDP_NODE_COUNT_EXPONENT, 0, revision)));
        final KeyValueLeafPage page = (KeyValueLeafPage) loaded.page();
        reader.ensureFsstSymbolTable(page);
        final int slot = (int) (key & Constants.NDP_NODE_COUNT - 1);
        if (page.isFusedObjectNamedStringValueCompressed(slot)) {
          if (compressed++ == 0) {
            assertNoTextWithoutItsHeader(page, slot);
          }
        } else {
          plain++;
        }
        assertEquals(rtx.getValue(), new String(page.readFusedObjectNamedStringBytes(slot), StandardCharsets.UTF_8),
            "node " + key + " in revision " + revision);
      }
    }
    assertTrue(compressed > 0 && plain > 0, compressed + " compressed and " + plain + " plain fields");
  }

  /**
   * The first byte of a compressed value says that symbols follow. Without it they are not read as
   * text.
   */
  private static void assertNoTextWithoutItsHeader(final KeyValueLeafPage page, final int slot) {
    final MemorySegment slots = page.getSlottedPage();
    final long record = PageLayout.heapAbsoluteOffset(PageLayout.getDirHeapOffset(slots, slot));
    final long payload = record + 1 + NodeFieldLayout.OBJECT_NAMED_STRING_FIELD_COUNT
        + (slots.get(ValueLayout.JAVA_BYTE, record + 1 + NodeFieldLayout.OBJNAMEDSTR_PAYLOAD) & 0xFF);
    assertEquals(ObjectNamedStringNode.PAYLOAD_FLAG_FSST, slots.get(ValueLayout.JAVA_BYTE, payload));
    final long header = payload + 1 + DeltaVarIntCodec.readSignedVarintWidth(slots, payload + 1);
    final byte stored = slots.get(ValueLayout.JAVA_BYTE, header);
    slots.set(ValueLayout.JAVA_BYTE, header, (byte) (stored + 1));
    try {
      assertNull(page.readFusedObjectNamedStringBytes(slot));
    } finally {
      slots.set(ValueLayout.JAVA_BYTE, header, stored);
    }
  }

  private static <T> T requirePresent(final T value) {
    assertNotNull(value);
    return value;
  }
}
