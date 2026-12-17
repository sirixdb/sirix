package io.sirix.access.trx.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.json.StringNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** VER-206 / TXN-901: field growth must preserve every later write in a structural fixup. */
final class RevisionFixupPagePressureTest {
  @TempDir
  Path directory;

  // Use the same heap-pressure construction as DetachedCountFieldOverflowTest. Filler records are
  // outside the document's reachable tree; its links/counts still have an operation-derived oracle.
  private static KeyValueLeafPage fillPage(final JsonNodeTrx writer, final long key) {
    final FlyweightNode node = writer.getStorageEngineWriter().prepareRecordForModificationDocument(key);
    final KeyValueLeafPage page = node.getOwnerPage();
    assertNotNull(page, "the fixture must begin with a bound record");
    int slot = 400;
    final MemorySegment scratch = MemorySegment.ofArray(new byte[1024]);
    for (final int length : new int[] {500, 24, 0}) {
      final byte[] value = new byte[length];
      Arrays.fill(value, (byte) 'v');
      while (true) {
        assertTrue(slot < Constants.NDP_NODE_COUNT, "fixture must fill the heap before exhausting slots");
        final var filler = new StringNode(slot, 0, -1, 1, -1, -1, 0, value, LongHashFunction.xx3(), (byte[]) null);
        final int bytes = filler.serializeToHeap(scratch, 0);
        final long offset = page.prepareHeapForDirectWriteOrOverflow(bytes, 0);
        if (offset == KeyValueLeafPage.DIRECT_WRITE_OVERFLOW) {
          break;
        }
        assertEquals(bytes, filler.serializeToHeap(page.getSlottedPage(), offset));
        page.completeDirectWrite(filler.getKind().getId(), slot, slot, bytes, null);
        slot++;
      }
    }
    return page;
  }

  @Test
  void bulkFixupsPreservePointersAndCountsAfterFieldGrowth() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res")
                                                   .hashKind(HashType.NONE)
                                                   .storeChildCount(true)
                                                   .descendantCounts(true)
                                                   .build());
      try (final var session = database.beginResourceSession("res")) {
        try (final var writer = session.beginNodeTrx()) {
          // Reserve earlier keys so the replacement document pointer crosses a varint boundary.
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[" + "0,".repeat(128) + "0]"));
          writer.commit();
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.remove();
          writer.commit();
          final var sink = new WtxBulkRecordSink((JsonNodeTrxImpl) writer, false);
          final long root = sink.createArrayNode(0, -1, 0);
          long first = -1;
          long last = -1;
          for (int i = 0; i < 128; i++) {
            final long child = sink.createNumberNode(root, last, i == 127
                ? -1
                : root + i + 2, i, 0);
            if (i == 0) {
              first = child;
            }
            last = child;
          }
          assertTrue(root > 64);
          final FlyweightNode rootRecord = writer.getStorageEngineWriter().prepareRecordForModificationDocument(root);
          final KeyValueLeafPage inlinePage = rootRecord.getOwnerPage();
          final FlyweightNode document = writer.getStorageEngineWriter().prepareRecordForModificationDocument(0);
          inlinePage.serializeNewRecord((FlyweightNode) document.toSnapshot(), 0, 0);
          assertEquals(null, inlinePage.getRecord(0), "the document must start inline");
          final KeyValueLeafPage page = fillPage(writer, root);
          sink.fixupContainer(root, first, last, 128, 128, -1);
          sink.fixupDocument(0, root, root, 1, 129);
          assertNotNull(page.getRecord((int) root), "the container must leave the full heap");
          assertNotNull(page.getRecord(0), "the document must leave the full heap");
          sink.accountRecords(129);
          assertTrue(writer.moveTo(root));
          assertEquals(first, writer.getFirstChildKey());
          assertEquals(last, writer.getLastChildKey());
          assertEquals(128, writer.getChildCount());
          assertEquals(128, writer.getDescendantCount());
          writer.moveToDocumentRoot();
          assertEquals(root, writer.getFirstChildKey());
          assertEquals(root, writer.getLastChildKey());
          assertEquals(1, writer.getChildCount());
          assertEquals(129, writer.getDescendantCount());
          writer.commit();
        }
        try (final var reader = session.beginNodeReadOnlyTrx()) {
          reader.moveToDocumentRoot();
          assertEquals(129, reader.getDescendantCount());
          assertTrue(reader.moveToFirstChild());
          assertEquals(128, reader.getChildCount());
          assertEquals(128, reader.getDescendantCount());
        }
      }
    }
  }

  @Test
  void interiorInsertPreservesAllNeighbourLinksUnderPagePressure() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openJsonDatabase(directory)) {
      database.createResource(
          ResourceConfiguration.newBuilder("res").hashKind(HashType.NONE).storeChildCount(true).build());
      try (final var session = database.beginResourceSession("res"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[0,1]"));
        for (int revision = 1; revision <= 64; revision++) {
          writer.commit();
        }
        final int revision = writer.getRevisionNumber();
        final FlyweightNode parent = writer.getStorageEngineWriter().prepareRecordForModificationDocument(1);
        final KeyValueLeafPage inlinePage = parent.getOwnerPage();
        for (int key = 2; key <= 3; key++) {
          final FlyweightNode sibling = writer.getStorageEngineWriter().prepareRecordForModificationDocument(key);
          inlinePage.serializeNewRecord((FlyweightNode) sibling.toSnapshot(), key, key);
          assertEquals(null, inlinePage.getRecord(key), "the sibling must start inline");
        }
        final KeyValueLeafPage page = fillPage(writer, 1);
        assertTrue(writer.moveTo(2));
        writer.insertBooleanValueAsRightSibling(true);
        final long inserted = writer.getNodeKey();
        for (int key = 1; key <= 3; key++) {
          assertNotNull(page.getRecord(key), "the changed record must leave the full heap: " + key);
        }
        assertEquals(2, writer.getLeftSiblingKey());
        assertEquals(3, writer.getRightSiblingKey());
        assertTrue(writer.moveTo(2));
        assertEquals(inserted, writer.getRightSiblingKey());
        assertTrue(writer.moveTo(3));
        assertEquals(inserted, writer.getLeftSiblingKey());
        assertTrue(writer.moveTo(1));
        assertEquals(3, writer.getChildCount());
        assertEquals(revision, writer.getLastModifiedRevisionNumber());
        writer.commit();
        try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
          assertTrue(reader.moveTo(2));
          assertEquals(inserted, reader.getRightSiblingKey());
          assertTrue(reader.moveTo(3));
          assertEquals(inserted, reader.getLeftSiblingKey());
          assertTrue(reader.moveTo(1));
          assertEquals(3, reader.getChildCount());
        }
      }
    }
  }
}
