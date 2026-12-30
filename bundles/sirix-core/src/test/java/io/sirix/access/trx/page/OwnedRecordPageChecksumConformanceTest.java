/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.format.StoreFrames;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.KeyValuePage;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A page that a transaction reads for itself, past the shared caches, is compared with the checksum
 * its reference carries (FMT-249), the newest fragment and the older ones alike.
 */
@Verifies("FMT-249")
final class OwnedRecordPageChecksumConformanceTest {

  private static final String RESOURCE = "r";
  private static final int REVISIONS = 3;

  /** Each revision changes the page that the empty revision 0 wrote. */
  private static final int FRAGMENTS = REVISIONS + 1;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest(name = "row pages: {0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("a changed byte in any fragment of a page is refused when the page is read past the caches")
  void aDamagedFragmentIsRefused(final boolean rows) {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final ForcedForms _ = rows
        ? ForcedForms.rows()
        : ForcedForms.slotted();
        final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .maxNumberOfRevisionsToRestore(FRAGMENTS)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        writer.insertStringValueAsFirstChild("revision 1");
        final long text = writer.getNodeKey();
        writer.commit();
        for (int revision = 2; revision <= REVISIONS; revision++) {
          writer.moveTo(text);
          writer.setStringValue("revision " + revision);
          writer.commit();
        }
      }
      final StoreFrames frames = new StoreFrames(path.resolve("resources").resolve(RESOURCE));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
        final NodeStorageEngineReader reader = (NodeStorageEngineReader) transaction.getStorageEngineReader();
        final PageReference reference = reader.getLeafPageReference(0, -1, IndexType.DOCUMENT);
        assertEquals(FRAGMENTS, 1 + reference.getPageFragments().size());
        assertEquals(FRAGMENTS, readAndClose(reader, reference));

        int refused = 0;
        for (final StoreFrames.Frame frame : frames.ofKind((rows
            ? PageKind.ROW_PAGE
            : PageKind.KEYVALUELEAFPAGE).getID())) {
          final int position = frame.image() + frame.length() - 2;
          frames.damage(position, (byte) (frames.image(frame)[frame.length() - 2] ^ 1));
          if (frame.offset() == reference.getKey()
              || reference.getPageFragments().stream().anyMatch(older -> older.key() == frame.offset())) {
            assertThrows(SirixCorruptionException.class, () -> readAndClose(reader, reference));
            refused++;
          }
        }
        frames.restore();
        assertEquals(FRAGMENTS, refused);
        assertEquals(FRAGMENTS, readAndClose(reader, reference));
        assertTrue(transaction.moveTo(2));
        assertEquals("revision " + REVISIONS, transaction.getValue());
      }
    }
  }

  private static int readAndClose(final NodeStorageEngineReader reader, final PageReference reference) {
    final List<KeyValuePage<DataRecord>> fragments = reader.getOwnedPageFragments(reference).pages();
    for (final KeyValuePage<DataRecord> page : fragments) {
      ((KeyValueLeafPage) page).close();
    }
    return fragments.size();
  }
}
