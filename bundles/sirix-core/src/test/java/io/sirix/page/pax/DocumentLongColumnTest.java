package io.sirix.page.pax;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.io.Reader;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.page.SlottedPages;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@SlottedPages("a column of numbers that is read without the rest of its page")
final class DocumentLongColumnTest {
  private static RegionsOnlyPage mixed(final long populated, final int tag, final byte kind) {
    final var table = new RegionTable();
    final long[] map = new long[16];
    map[0] = populated;
    table.set(RegionTable.KIND_NUMBER, NumberRegion.encode(new long[] {41, 47}, new int[] {tag, tag}, 2, kind));
    table.set(RegionTable.KIND_OBJECT_KEY_NAMEKEY,
        ObjectKeyNameKeyRegion.encode(new int[] {0, 3, 0}, new int[] {1, 2, 4}, 3));
    return new RegionsOnlyPage(0, 1, 3, -1, table, map, true);
  }

  @Test
  void mixedColumnRequiresNameAndTagAlignmentAndDefinedSlots() {
    final var pin = mock(StorageEngineReader.class);
    final var session = mock(JsonResourceSession.class);
    doReturn(session).when(pin).getResourceSession();
    final var io = mock(Reader.class);
    when(pin.getReader()).thenReturn(io);
    when(pin.getRevisionNumber()).thenReturn(1);
    final var root = mock(RevisionRootPage.class);
    final var indirect = new PageReference();
    when(root.getIndirectDocumentIndexPageReference()).thenReturn(indirect);
    when(pin.loadRevRoot(1)).thenReturn(root);
    final var ref = new PageReference();
    ref.setKey(20);
    ref.setHash(1L);
    when(pin.getReferenceToLeafOfSubtree(indirect, 0, -1, IndexType.DOCUMENT, root)).thenReturn(ref);
    final int mask =
        RegionTable.maskOf(RegionTable.KIND_NUMBER) | RegionTable.maskOf(RegionTable.KIND_OBJECT_KEY_NAMEKEY);
    when(io.readRegionsOnly(ref, null, mask, 0)).thenReturn(mixed(22, 7, NumberRegion.TAG_KIND_PATH_NODE))
                                                .thenReturn(mixed(22, 0, NumberRegion.TAG_KIND_NAME))
                                                .thenReturn(mixed(22, 7, NumberRegion.TAG_KIND_PATH_NODE))
                                                .thenReturn(mixed(22, 7, NumberRegion.TAG_KIND_PATH_NODE))
                                                .thenReturn(mixed(6, 7, NumberRegion.TAG_KIND_PATH_NODE))
                                                .thenReturn(mixed(14, 7, NumberRegion.TAG_KIND_PATH_NODE));
    final var column = new DocumentLongColumn();
    assertTrue(column.read(pin, 1, 0, 0, 7));
    assertEquals(2, column.size());
    assertEquals(1, column.slot(0));
    assertEquals(4, column.slot(1));
    assertEquals(47L, column.value(1));
    assertTrue(column.read(pin, 1, 0, 0, 7));
    assertFalse(column.read(pin, 1, 0, 0, 8));
    assertFalse(column.read(pin, 1, 0, 3, 7));
    assertFalse(column.read(pin, 1, 0, 0, 7));
    assertFalse(column.read(pin, 1, 0, 0, 7));
    assertEquals(0, column.size());
  }

  @Test
  void requireDurableOwnerAndVisibleFragment() {
    final var pin = mock(StorageEngineReader.class);
    final var session = mock(JsonResourceSession.class);
    doReturn(session).when(pin).getResourceSession();
    final var io = mock(Reader.class);
    when(pin.getReader()).thenReturn(io);
    when(pin.getRevisionNumber()).thenReturn(3);
    final var root = mock(RevisionRootPage.class);
    final var indirect = new PageReference();
    when(root.getIndirectDocumentIndexPageReference()).thenReturn(indirect);
    when(pin.loadRevRoot(0)).thenReturn(root);
    when(pin.loadRevRoot(3)).thenReturn(root);
    final var column = new DocumentLongColumn();
    assertThrows(IllegalArgumentException.class, () -> column.read(mock(StorageEngineWriter.class), 0, 0));
    assertFalse(column.read(pin, 0, 0));
    final var ref = new PageReference();
    when(pin.getReferenceToLeafOfSubtree(indirect, 0, -1, IndexType.DOCUMENT, root)).thenReturn(ref);
    final long[] map = new long[16];
    map[0] = 3;

    when(io.readRegionsOnly(ref, null, RegionTable.maskOf(RegionTable.KIND_NUMBER), 0))
                                                                                       .thenReturn(
                                                                                           numericPage(0, 2, map))
                                                                                       .thenReturn(
                                                                                           numericPage(1, 2, map))
                                                                                       .thenReturn(
                                                                                           numericPage(0, 4, map))
                                                                                       .thenReturn(null);
    ref.setHash(11L);
    assertFalse(column.read(pin, 3, 0));
    ref.setKey(0);
    ref.clearHash();
    assertFalse(column.read(pin, 3, 0));
    ref.setHash(11L);
    assertTrue(column.read(pin, 3, 0));
    assertEquals(12L, column.value(1));
    assertFalse(column.read(pin, 3, 0));
    assertEquals(0, column.size());
    assertFalse(column.read(pin, 3, 0));
    assertFalse(column.read(pin, 3, 0));
  }

  /** The column of a page whose reference has older fragments; the page itself names none. */
  @Test
  @Verifies("FMT-249")
  void refuseAPageWithoutTheChecksumsOfItsOlderFragments() {
    final var pin = mock(StorageEngineReader.class);
    doReturn(mock(JsonResourceSession.class)).when(pin).getResourceSession();
    final var io = mock(Reader.class);
    when(pin.getReader()).thenReturn(io);
    when(pin.getRevisionNumber()).thenReturn(3);
    final var root = mock(RevisionRootPage.class);
    final var indirect = new PageReference();
    when(root.getIndirectDocumentIndexPageReference()).thenReturn(indirect);
    when(pin.loadRevRoot(3)).thenReturn(root);
    final var ref = new PageReference().setKey(20);
    ref.setHash(11L);
    when(pin.getReferenceToLeafOfSubtree(indirect, 0, -1, IndexType.DOCUMENT, root)).thenReturn(ref);
    final long[] map = new long[16];
    map[0] = 3;
    when(io.readRegionsOnly(ref, null, RegionTable.maskOf(RegionTable.KIND_NUMBER), 0)).thenAnswer(
        call -> numericPage(0, 2, map));
    final var column = new DocumentLongColumn();
    assertTrue(column.read(pin, 3, 0));

    ref.addPageFragment(new PageFragmentKeyImpl(1, 8));
    final var refusal = assertThrows(SirixCorruptionException.class, () -> column.read(pin, 3, 0));
    assertTrue(refusal.getMessage().contains("missing: 0 checksums for 1"), refusal.getMessage());
    assertEquals(0, column.size());
  }

  private static RegionsOnlyPage numericPage(final long key, final int revision, final long[] map) {
    final var table = new RegionTable();
    table.set(RegionTable.KIND_NUMBER, NumberRegion.encode(new long[] {11, 12}, new int[] {1, 1}, 2));
    return new RegionsOnlyPage(key, revision, 2, -1, table, map, true);
  }

  @Test
  void readEarlierDeltasThroughOnePinnedReader(@TempDir final Path path) {
    final Path database = path.resolve("column");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    final long a;
    final long b;
    try (var db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder("items")
                                             .storageType(StorageType.FILE_CHANNEL)
                                             .versioningApproach(VersioningType.DIFFERENTIAL)
                                             .maxNumberOfRevisionsToRestore(4)
                                             .build());
      try (var session = db.beginResourceSession("items"); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"p\":1},{\"p\":2}]"),
            JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        final long first = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        a = writer.getNodeKey();
        assertTrue(writer.moveTo(first));
        assertTrue(writer.moveToRightSibling());
        assertTrue(writer.moveToFirstChild());
        b = writer.getNodeKey();
        writer.commit();
        for (int r = 2; r <= 8; r++) {
          assertTrue(writer.moveTo(r % 2 == 0
              ? b
              : a));
          writer.setNumberValue(-r);
          writer.commit();
        }
      }
    }
    try (var db = Databases.openJsonDatabase(database);
        var session = db.beginResourceSession("items");
        var pin = session.beginStorageEngineReader(7)) {
      final long page = pin.pageKey(a, IndexType.DOCUMENT);
      final var column = new DocumentLongColumn();
      for (final int revision : new int[] {7, 5, 6, 5}) {
        assertTrue(column.read(pin, revision, page));
        assertEquals(revision == 5
            ? 1
            : 2, column.size());
        try (var cursor = session.beginNodeReadOnlyTrx(revision)) {
          for (int i = 0; i < column.size(); i++) {
            final long key = i == 0
                ? a
                : b;
            assertTrue(cursor.moveTo(key));
            assertEquals(StorageEngineReader.recordPageOffset(key), column.slot(i));
            assertEquals(cursor.getNumberValue().longValue(), column.value(i));
          }
        }
      }
      assertThrows(IllegalArgumentException.class, () -> column.read(pin, 8, page));
      assertEquals(0, column.size());
      assertFalse(column.read(pin, 4, page));
      assertFalse(column.read(pin, 5, page + 1));
      assertThrows(IllegalArgumentException.class, () -> column.read(pin, 5, -1));
      assertThrows(IllegalArgumentException.class, () -> column.read(pin, -1, page));
      assertEquals(7, pin.getRevisionNumber());
    }
  }

  @Test
  void detachedValuesSurviveRegionCloseAndAreClearedOnRejection() {
    final var column = new DocumentLongColumn();
    final long[] map = new long[16];
    map[0] = 1L << 63;
    map[15] = 1L << 63;
    try (var page = fragment(map, true, 2, 1)) {
      assertTrue(column.decode(page));
    }
    assertEquals(2, column.size());
    assertEquals(63, column.slot(0));
    assertEquals(-17L, column.value(0));
    assertEquals(1023, column.slot(1));
    assertEquals(9000000000L, column.value(1));
    try (var mixed = fragment(map, true, 2, 2);
        var incomplete = fragment(map, false, 2, 1);
        var wrongCount = fragment(map, true, 3, 1);
        var missing = fragment(null, true, 2, 1);
        var empty = fragment(new long[16], true, 2, 1);
        var absent = new RegionsOnlyPage(0, 1, 2, -1, new RegionTable(), map, true)) {
      assertFalse(column.decode(mixed));
      assertEquals(0, column.size());
      assertThrows(IndexOutOfBoundsException.class, () -> column.slot(0));
      assertThrows(IndexOutOfBoundsException.class, () -> column.value(0));
      assertFalse(column.decode(incomplete));
      assertFalse(column.decode(wrongCount));
      assertFalse(column.decode(missing));
      assertFalse(column.decode(empty));
      assertFalse(column.decode(absent));
    }
  }

  @Test
  void rejectMisalignedGroupsAndNestedCountsBeforeBulkDecode() {
    final var h = new NumberRegion.Header();
    h.dictSize = 1;
    h.tagStart = new int[] {0};
    h.tagCount = new int[] {0};
    assertFalse(DocumentLongColumn.aligned(h, 0));
    h.tagCount[0] = h.count = 1025;
    assertFalse(DocumentLongColumn.aligned(h, 1025));
    h.tagCount[0] = h.count = 1024;
    assertTrue(DocumentLongColumn.aligned(h, 1024));
    h.tagStart[0] = 1;
    assertFalse(DocumentLongColumn.aligned(h, 1024));
    h.tagStart[0] = 0;
    h.tagCount[0] = 1023;
    assertFalse(DocumentLongColumn.aligned(h, 1024));
    h.tagCount[0] = 1024;
    h.encodingKind = NumberRegion.ENC_DELTA_ZM;
    assertFalse(DocumentLongColumn.aligned(h, 1024));
    h.deltaHeader = new NumberRegionDelta.Header();
    h.deltaHeader.count = 1025;
    assertFalse(DocumentLongColumn.aligned(h, 1024));
    h.deltaHeader.count = 1024;
    assertTrue(DocumentLongColumn.aligned(h, 1024));
  }

  @Test
  void reuseScratchAcrossAllSlotsAndSparseColumns() {
    final var column = new DocumentLongColumn();
    final long[] map = new long[16];
    final long[] values = new long[1024];
    for (int i = 0; i < values.length; i++) {
      values[i] = 9_000_000_000L + i * 7L;
      map[i >>> 6] |= 1L << i;
    }
    final var table = new RegionTable();
    table.set(RegionTable.KIND_NUMBER, NumberRegion.encode(values, new int[1024], 1024));
    try (var page = new RegionsOnlyPage(0, 1, 1024, -1, table, map, true)) {
      assertTrue(column.decode(page));
      for (int i = 0; i < values.length; i++) {
        assertEquals(i, column.slot(i));
        assertEquals(values[i], column.value(i));
      }
    }
    final long[] sparse = new long[16];
    sparse[1] = 3;
    try (var page = fragment(sparse, true, 2, 1)) {
      assertTrue(column.decode(page));
      assertEquals(2, column.size());
      assertEquals(64, column.slot(0));
      assertEquals(65, column.slot(1));
      assertEquals(-17L, column.value(0));
    }
  }

  private static RegionsOnlyPage fragment(final long[] bitmap, final boolean complete, final int count, final int tag) {
    final var table = new RegionTable();
    table.set(RegionTable.KIND_NUMBER, NumberRegion.encode(new long[] {-17L, 9000000000L}, new int[] {1, tag}, 2));
    return new RegionsOnlyPage(0, 1, count, -1, table, bitmap, complete);
  }
}
