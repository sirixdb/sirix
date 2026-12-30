package io.sirix.page.pax;

import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.index.IndexType;
import io.sirix.io.Reader;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.interfaces.NumericValueNode;
import io.sirix.page.PageReference;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.page.RevisionRootPage;
import java.time.Instant;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class PreparedLongReaderTest {
  private static final class Fixture {
    final StorageEngineReader pin = mock(StorageEngineReader.class);
    final InternalResourceSession<?, ?> session = mock(InternalResourceSession.class);
    final Reader io = mock(Reader.class);
    final ResourceConfiguration config = ResourceConfiguration.newBuilder("items").storeNodeHistory(true).build();
    final PageReference ref = new PageReference();

    Fixture() {
      doReturn(session).when(pin).getResourceSession();
      when(session.getResourceConfig()).thenReturn(config);
      when(session.storesNodeHistory()).thenReturn(true);
      when(pin.getRevisionNumber()).thenReturn(10);
      when(pin.getReader()).thenReturn(io);
      final var root = mock(RevisionRootPage.class);
      final var indirect = new PageReference();
      when(root.getIndirectDocumentIndexPageReference()).thenReturn(indirect);
      // The history lookup asks the pinned root for its last-revert revision; 0 means no revert.
      when(pin.getActualRevisionRootPage()).thenReturn(root);
      for (int r = 0; r <= 10; r++) {
        when(pin.loadRevRoot(r)).thenReturn(root);
      }
      ref.setKey(17);
      ref.setHash(23L);
      when(pin.getReferenceToLeafOfSubtree(indirect, 1, -1, IndexType.DOCUMENT, root)).thenReturn(ref);
      for (final long k : new long[] {1024, 1026, 1027, 1030}) {
        when(pin.pageKey(k, IndexType.DOCUMENT)).thenReturn(1L);
      }
      history(1024, 1, 3, 10);
      history(1026, 1, 3, 7);
      history(1027, 1, 6);
      history(1030, 1);
      history(2048, 1);
    }

    void history(final long k, final int... revisions) {
      doReturn(new RevisionReferencesNode(k, revisions)).when(pin).getRecord(k, IndexType.RECORD_TO_REVISIONS, 0);
    }

    void supply(final int mask) {
      when(io.readRegionsOnly(ref, config, mask, 0)).thenAnswer(invocation -> {
        final long[] map = new long[16];
        map[0] = 1 | (1L << 2) | (1L << 3) | (1L << 7);
        final var table = new RegionTable();
        table.set(RegionTable.KIND_NUMBER, NumberRegion.encode(new long[] {11, 12, 13, 14}, new int[] {2, 2, 2, 2}, 4));
        return new RegionsOnlyPage(1, 1, 4, -1, table, map, true);
      });
    }
  }

  @Test
  void sparseMembersShareOneFragmentAndRespectThePayloadLimit() {
    final var f = new Fixture();
    final int mask =
        RegionTable.maskOf(RegionTable.KIND_NUMBER) | RegionTable.maskOf(RegionTable.KIND_OBJECT_KEY_NAMEKEY);
    f.supply(mask);
    final var reader = PreparedLongReader.forPersistentMembers(f.pin, 0, 2, 76, 1027, 1026, 2048, 11);
    assertTrue(reader.tryRead(1026, 5));
    assertEquals(12, reader.value());
    assertEquals(76, reader.historyBytes());
    verify(f.pin, never()).getRecord(11, IndexType.RECORD_TO_REVISIONS, 0);
    verify(f.pin, never()).getRecord(2048, IndexType.RECORD_TO_REVISIONS, 0);
    assertTrue(reader.tryRead(1027, 2));
    assertEquals(13, reader.value());
    assertTrue(reader.tryRead(1026, 3));
    assertEquals(12, reader.value());
    verify(f.pin).loadRevRoot(3);
    verify(f.pin, never()).loadRevRoot(1);
    verify(f.io).readRegionsOnly(f.ref, f.config, mask, 0);
    reader.clearValues();
    assertThrows(IllegalStateException.class, reader::value);
    assertTrue(reader.tryRead(1026, 5));
    verify(f.io, times(2)).readRegionsOnly(f.ref, f.config, mask, 0);
    final var limited = PreparedLongReader.forPersistentMembers(f.pin, 0, 2, 75, 1026, 1027);
    assertTrue(limited.tryRead(1026, 5));
    assertEquals(44, limited.historyBytes());
  }

  @Test
  void aNodeWithoutAHistoryLeavesThePreparedHistoriesOfItsPageInUse() {
    final var f = new Fixture();
    f.supply(RegionTable.maskOf(RegionTable.KIND_NUMBER) | RegionTable.maskOf(RegionTable.KIND_OBJECT_KEY_NAMEKEY));
    // 1025 has no entry; 1026 follows it on the same page.
    final var reader = PreparedLongReader.forPersistentMembers(f.pin, 0, 2, 64, 1025, 1026);
    assertTrue(reader.tryRead(1026, 5));
    assertEquals(12, reader.value());
    assertEquals(44, reader.historyBytes());
    verify(f.pin).loadRevRoot(3);
    verify(f.pin, never()).loadRevRoot(5);
  }

  @Test
  void unavailableChangeFragmentFallsBackToTheRequestedRevision() {
    final var f = new Fixture();
    // Only the exact read has a decodable number column. The history projection is unavailable.
    f.supply(RegionTable.maskOf(RegionTable.KIND_NUMBER));
    final var reader = PreparedLongReader.forPersistentMembers(f.pin, 0, 2, 64, 1026);
    assertTrue(reader.tryRead(1026, 5));
    assertEquals(12, reader.value());
    verify(f.pin).loadRevRoot(3);
    verify(f.pin).loadRevRoot(5);
  }

  @Test
  void retainedSnapshotReconstructsWhenItsCachedChangeWasPruned() {
    final var f = new Fixture();
    f.supply(RegionTable.maskOf(RegionTable.KIND_NUMBER) | RegionTable.maskOf(RegionTable.KIND_OBJECT_KEY_NAMEKEY));
    f.supply(RegionTable.maskOf(RegionTable.KIND_NUMBER));
    final var reader = PreparedLongReader.forPersistentMembers(f.pin, 0, 2, 64, 1024);
    assertTrue(reader.tryRead(1024, 1));
    doThrow(new SirixRevisionPrunedException(1, Instant.EPOCH)).when(f.session).assertAccess(1);
    assertTrue(reader.tryRead(1024, 2));
    assertEquals(11, reader.value());
    verify(f.pin).loadRevRoot(2);
  }

  @Test
  void pageBoundaryKeysAndRetentionAreCheckedEvenOnValueHits() {
    final var f = new Fixture();
    f.supply(RegionTable.maskOf(RegionTable.KIND_NUMBER) | RegionTable.maskOf(RegionTable.KIND_OBJECT_KEY_NAMEKEY));
    f.supply(RegionTable.maskOf(RegionTable.KIND_NUMBER));
    final var reader = PreparedLongReader.forPersistentMembers(f.pin, 0, 2, 64, 1024);
    assertTrue(reader.tryRead(1024, 1));
    assertEquals(11, reader.value());
    assertTrue(reader.tryRead(1024, 2));
    verify(f.pin).loadRevRoot(1);
    doThrow(new SirixRevisionPrunedException(2, Instant.EPOCH)).when(f.session).assertAccess(2);
    assertThrows(SirixRevisionPrunedException.class, () -> reader.tryRead(1024, 2));
    assertThrows(IllegalStateException.class, reader::value);
    doThrow(new SirixRevisionPrunedException(1, Instant.EPOCH)).when(f.session).assertAccess(1);
    assertTrue(reader.tryRead(1024, 3));
    assertEquals(11, reader.value());
    verify(f.pin).loadRevRoot(3);
    final var ordinary = PreparedLongReader.forPersistentMembers(f.pin, 0, 2, 0, 1026);
    assertTrue(ordinary.tryRead(1026, 9));
    assertEquals(12, ordinary.value());
    verify(f.pin, never()).getRecord(1026, IndexType.RECORD_TO_REVISIONS, 0);
    assertThrows(IllegalArgumentException.class, () -> new PreparedLongReader(mock(StorageEngineWriter.class)));
    when(f.pin.hasTrxIntentLog()).thenReturn(true);
    assertThrows(IllegalArgumentException.class, () -> new PreparedLongReader(f.pin));
  }

  @Test
  void exactReadAtThePinnedRevisionAnswersFromThePinAndReleasesAnyOlderSnapshot() {
    final var f = new Fixture();
    f.supply(RegionTable.maskOf(RegionTable.KIND_NUMBER));
    final var number = mock(NumericValueNode.class);
    when(number.getValue()).thenReturn(-5L);
    doReturn(number).when(f.pin).getRecord(1030L, IndexType.DOCUMENT, -1);
    final var reader = new PreparedLongReader(f.pin);
    assertTrue(reader.tryRead(1030, 10));
    assertEquals(-5L, reader.value());
    verify(f.pin).getRecord(1030L, IndexType.DOCUMENT, -1);
    verify(f.session, never()).beginStorageEngineReader(anyInt());
    final var snapshot = mock(StorageEngineReader.class);
    doReturn(number).when(snapshot).getRecord(1030L, IndexType.DOCUMENT, -1);
    doReturn(snapshot).when(f.session).beginStorageEngineReader(9);
    assertTrue(reader.tryRead(1030, 9));
    assertEquals(-5L, reader.value());
    verify(f.session).beginStorageEngineReader(9);
    verify(snapshot).close();
    verify(f.pin, times(1)).getRecord(1030L, IndexType.DOCUMENT, -1);
  }

  private static void assertInitialStateAndInvalidBindings(final PreparedLongReader history,
      final StorageEngineReader pin, final int name, final long pathKey, final long a, final long b) {
    assertEquals(0, history.historyBytes());
    assertThrows(IllegalStateException.class, history::value);
    assertThrows(IllegalArgumentException.class,
        () -> PreparedLongReader.forPersistentMembers(pin, name, pathKey, -1, a));
    assertThrows(IllegalArgumentException.class,
        () -> PreparedLongReader.forPersistentMembers(pin, name, pathKey, 8, b, b));
    assertThrows(IllegalArgumentException.class,
        () -> PreparedLongReader.forPersistentMembers(pin, name, pathKey, 8, -1));
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void historyAndOrdinaryReadsAgreeAcrossWindows(final VersioningType type, @TempDir final Path dir) {
    final Path path = dir.resolve("numbers");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("items")
                                             .storageType(StorageType.FILE_CHANNEL)
                                             .storeNodeHistory(true)
                                             .versioningApproach(type)
                                             .maxNumberOfRevisionsToRestore(4)
                                             .build());
      try (var session = db.beginResourceSession("items"); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"p\":1},{\"p\":2},3]"),
            JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        final long a = writer.getNodeKey();
        final int name = writer.getNameKey();
        final long pathKey = writer.getPathNodeKey();
        assertTrue(writer.moveToParent());
        assertTrue(writer.moveToRightSibling());
        assertTrue(writer.moveToFirstChild());
        final long b = writer.getNodeKey();
        assertTrue(writer.moveToParent());
        assertTrue(writer.moveToRightSibling());
        final long other = writer.getNodeKey();
        writer.commit();
        for (int r = 2; r <= 10; r++) {
          assertTrue(writer.moveTo(r % 3 == 0
              ? b
              : a));
          writer.setNumberValue(r % 2 == 0
              ? -9_000_000_000L - r
              : r);
          writer.commit();
        }
        try (var pin = session.beginStorageEngineReader(9)) {
          final var history = PreparedLongReader.forPersistentMembers(pin, name, pathKey, 4096, b, a);
          final var bounded = PreparedLongReader.forPersistentMembers(pin, name, pathKey, 1, a, b);
          final var exact = new PreparedLongReader(pin);
          assertInitialStateAndInvalidBindings(history, pin, name, pathKey, a, b);
          for (int r : new int[] {8, 2, 6, 9, 7, 3, 5, 1, 4, 9}) {
            try (var cursor = session.beginNodeReadOnlyTrx(r)) {
              for (long key : new long[] {a, b, other}) {
                assertTrue(cursor.moveTo(key));
                for (var reader : new PreparedLongReader[] {history, bounded, exact}) {
                  assertTrue(reader.tryRead(key, r));
                  assertEquals(cursor.getNumberValue().longValue(), reader.value());
                }
              }
            }
          }
          assertTrue(history.historyBytes() > 0);
          assertEquals(0, bounded.historyBytes());
          assertTrue(history.tryRead(a, 9));
          assertThrows(IllegalArgumentException.class, () -> history.tryRead(a, 10));
          assertThrows(IllegalStateException.class, history::value);
          assertThrows(IllegalArgumentException.class, () -> history.tryRead(-1, 1));
          assertThrows(IllegalArgumentException.class, () -> history.tryRead(a, -1));
          history.clearValues();
          assertTrue(history.tryRead(b, 9));
          assertEquals(9, history.value());
          assertFalse(history.tryRead(1L << 40, 4));
          assertThrows(IllegalStateException.class, history::value);
        }
      }
    }
  }

  @Test
  void exactFallbackHandlesDeletionAndMissingHistory(@TempDir final Path dir) {
    final Path path = dir.resolve("changing");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("items").storeNodeHistory(false).build());
      try (var session = db.beginResourceSession("items"); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"p\":-7},2.5]"), JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        final long parent = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        final long key = writer.getNodeKey();
        final int name = writer.getNameKey();
        final long pathKey = writer.getPathNodeKey();
        assertTrue(writer.moveTo(parent));
        assertTrue(writer.moveToRightSibling());
        final long decimal = writer.getNodeKey();
        writer.commit();
        assertTrue(writer.moveTo(parent));
        writer.remove();
        writer.commit();
        final PreparedLongReader reader;
        try (var pin = session.beginStorageEngineReader(2)) {
          reader = PreparedLongReader.forPersistentMembers(pin, name, pathKey, 1024, key);
          assertTrue(reader.tryRead(key, 1));
          assertEquals(-7, reader.value());
          assertFalse(reader.tryRead(key, 2));
          assertFalse(reader.tryRead(decimal, 1));
          assertFalse(reader.tryRead(0, 1));
          assertEquals(0, reader.historyBytes());
          assertThrows(IllegalStateException.class, reader::value);
        }
        assertThrows(IllegalStateException.class, () -> reader.tryRead(key, 1));
      }
    }
  }
}
