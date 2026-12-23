package io.sirix.page.pax;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import java.nio.file.Path;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

final class PreparedScalarReaderTest {
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void readsArrayAndObjectScalarsAcrossRemovalAndEdits(final VersioningType type, @TempDir final Path dir) {
    final Path path = dir.resolve("scalars");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("items")
                                             .storageType(StorageType.FILE_CHANNEL)
                                             .storeNodeHistory(false)
                                             .versioningApproach(type)
                                             .maxNumberOfRevisionsToRestore(4)
                                             .build());
      try (var session = db.beginResourceSession("items"); var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(
            JsonShredder.createStringReader(
                "[{\"s\":\"λ\",\"b\":true,\"n\":null,\"f\":2.5},\"text\",false,null,9007199254740993]"),
            JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        final long parent = writer.getNodeKey();
        final long[] keys = new long[8];
        for (int i = 0; i < 8; i++) {
          if (i == 4)
            assertTrue(writer.moveTo(parent));
          assertTrue(i == 0
              ? writer.moveToFirstChild()
              : writer.moveToRightSibling());
          keys[i] = writer.getNodeKey();
        }
        writer.commit();
        assertTrue(writer.moveTo(keys[0]));
        writer.setStringValue("changed");
        writer.commit();
        assertTrue(writer.moveTo(parent));
        writer.remove();
        writer.commit();
        try (var pin = session.beginStorageEngineReader(3)) {
          final var reader = new PreparedScalarReader(pin);
          try (reader) {
            assertThrows(IllegalStateException.class, reader::value);
            for (int r : new int[] {2, 1, 3, 1, 2}) {
              assertFalse(reader.tryRead(0, r));
              assertFalse(reader.tryRead(parent, r));
              final Object[] expected = {r == 2
                  ? "changed"
                  : "λ", true, null, 2.5, "text", false, null, 9007199254740993L};
              for (int i = 0; i < keys.length; i++) {
                if (i < 4 && r == 3) {
                  assertFalse(reader.tryRead(keys[i], r));
                  assertThrows(IllegalStateException.class, reader::value);
                } else {
                  assertTrue(reader.tryRead(keys[i], r));
                  if (i == 3)
                    assertEquals(2.5, ((Number) reader.value()).doubleValue());
                  else
                    assertEquals(expected[i], reader.value());
                }
              }
              assertFalse(reader.tryRead(1L << 40, r));
              assertThrows(IllegalStateException.class, reader::value);
            }
            assertThrows(IllegalArgumentException.class, () -> reader.tryRead(-1, 1));
            assertThrows(IllegalArgumentException.class, () -> reader.tryRead(1, 4));
            assertTrue(reader.tryRead(keys[2], 1));
            assertNull(reader.value());
          }
          assertFalse(pin.isClosed());
          assertThrows(IllegalStateException.class, reader::value);
          assertThrows(IllegalStateException.class, () -> reader.tryRead(1, 1));
          reader.close();
        }
      }
    }
  }

  @Test
  void rechecksAccessOnReuseAndReleasesOnlyOwnedReaders() {
    assertThrows(IllegalArgumentException.class, () -> new PreparedScalarReader(mock(StorageEngineWriter.class)));
    var pin = mock(StorageEngineReader.class);
    when(pin.hasTrxIntentLog()).thenReturn(true, false);
    assertThrows(IllegalArgumentException.class, () -> new PreparedScalarReader(pin));
    var session = mock(InternalResourceSession.class);
    var snapshot = mock(StorageEngineReader.class);
    doReturn(session).when(pin).getResourceSession();
    when(pin.getRevisionNumber()).thenReturn(3);
    when(session.beginStorageEngineReader(1)).thenReturn(snapshot);
    when(snapshot.getRevisionNumber()).thenReturn(1);
    final var second = mock(StorageEngineReader.class);
    try (var reader = new PreparedScalarReader(pin)) {
      assertFalse(reader.tryRead(0, 1));
      assertFalse(reader.tryRead(1, 1));
      verify(session).beginStorageEngineReader(1);
      doThrow(new SirixRevisionPrunedException(1, Instant.EPOCH)).when(session).assertAccess(1);
      assertThrows(SirixRevisionPrunedException.class, () -> reader.tryRead(0, 1));
      when(session.beginStorageEngineReader(2)).thenReturn(second);
      assertFalse(reader.tryRead(0, 2));
      verify(snapshot).close();
      when(pin.isClosed()).thenReturn(true);
      assertThrows(IllegalStateException.class, () -> reader.tryRead(0, 1));
    }
    verify(second).close();
  }
}
