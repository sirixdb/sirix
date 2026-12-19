package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageConstants;
import io.sirix.page.StoreFeatures;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** VER-301. Count persisted records, independently of compression and filesystem block size. */
final class DifferentialPageHistoryTest {
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void sparseEditsUseOneStableBaseUntilTheNextFullDump(final StorageType storage, @TempDir final Path directory) {
    final Path path = directory.resolve("history");
    final long[] keys = new long[100];
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("items")
                                             .storageType(storage)
                                             .versioningApproach(VersioningType.DIFFERENTIAL)
                                             .maxNumberOfRevisionsToRestore(4)
                                             .build());
      try (var session = db.beginResourceSession("items"); var writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        final long array = writer.getNodeKey();
        for (int i = 0; i < keys.length; i++) {
          assertTrue(writer.moveTo(array));
          keys[i] = writer.insertStringValueAsFirstChild("original-" + i).getNodeKey();
        }
        writer.commit();
        for (int revision = 2; revision <= 9; revision++) {
          assertTrue(writer.moveTo(keys[revision]));
          writer.setStringValue("changed-" + revision);
          writer.commit();
        }
      }
    }

    Databases.clearGlobalCaches();
    try (var db = Databases.openJsonDatabase(path); var session = db.beginResourceSession("items")) {
      for (int revision = 1; revision <= 9; revision++) {
        try (var read = session.beginNodeReadOnlyTrx(revision)) {
          for (int i = 0; i < keys.length; i++) {
            assertTrue(read.moveTo(keys[i]));
            assertEquals(i >= 2 && i <= revision
                ? "changed-" + i
                : "original-" + i, read.getValue());
          }
          if (revision >= 4) {
            assertFragment(read, keys[0], revision);
          }
        }
      }
    }
  }

  @Test
  void cumulativeDeltaOnlyCarriesOverflowValuesChangedSinceTheBase(@TempDir final Path directory) {
    final Path path = directory.resolve("overflow");
    final String original = "a".repeat(PageConstants.MAX_RECORD_SIZE + 4096);
    final String replacement = "b".repeat(PageConstants.MAX_RECORD_SIZE + 4096);
    final long large;
    final long small;
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("items")
                                             .versioningApproach(VersioningType.DIFFERENTIAL)
                                             .maxNumberOfRevisionsToRestore(4)
                                             .build());
      try (var session = db.beginResourceSession("items"); var writer = session.beginNodeTrx()) {
        writer.insertArrayAsFirstChild();
        large = writer.insertStringValueAsFirstChild(original).getNodeKey();
        small = writer.insertStringValueAsRightSibling("1").getNodeKey();
        writer.commit();
        for (int revision = 2; revision <= 8; revision++) {
          if (revision == 6) {
            assertTrue(writer.moveTo(large));
            writer.setStringValue(replacement);
          } else {
            assertTrue(writer.moveTo(small));
            writer.setStringValue(Integer.toString(revision));
          }
          writer.commit();
        }
      }
    }

    Databases.clearGlobalCaches();
    try (var db = Databases.openJsonDatabase(path); var session = db.beginResourceSession("items")) {
      for (int revision = 4; revision <= 8; revision++) {
        try (var read = session.beginNodeReadOnlyTrx(revision)) {
          assertTrue(read.moveTo(large));
          assertEquals(revision < 6
              ? original
              : replacement, read.getValue());
          assertTrue(read.moveTo(small));
          assertEquals(revision == 6
              ? "5"
              : Integer.toString(revision), read.getValue());
          final var reader = (NodeStorageEngineReader) read.getStorageEngineReader();
          final long page = reader.pageKey(large, IndexType.DOCUMENT);
          final var reference = reader.getLeafPageReference(page, 0, IndexType.DOCUMENT);
          assertNotNull(reference);
          final var fragments = reader.getPageFragments(reference).pages();
          try {
            final var newest = (KeyValueLeafPage) fragments.getFirst();
            if (revision == 5) {
              assertNull(newest.getPageReference(large), "unchanged overflow stays in the base");
            } else {
              assertNotNull(newest.getPageReference(large), "changed overflow survives later edits and full dumps");
            }
          } finally {
            for (final var fragment : fragments) {
              ((KeyValueLeafPage) fragment).releaseGuard();
            }
          }
        }
      }
    }
  }

  private static void assertFragment(final JsonNodeReadOnlyTrx read, final long key, final int revision) {
    final var reader = (NodeStorageEngineReader) read.getStorageEngineReader();
    assertEquals(StoreFeatures.NONE, reader.getUberPage().getFeatures(),
        "differential edits must leave the store feature requirements unchanged");
    final long page = reader.pageKey(key, IndexType.DOCUMENT);
    final var reference = reader.getLeafPageReference(page, 0, IndexType.DOCUMENT);
    assertNotNull(reference);
    final int changes = revision % 4;
    final var fragments = reader.getPageFragments(reference).pages();
    try {
      final var newest = (KeyValueLeafPage) fragments.getFirst();
      if (changes == 0) {
        assertTrue(newest.populatedSlotCount() >= 100);
        assertTrue(reference.getPageFragments().isEmpty(), "a full dump must stand alone");
      } else {
        assertEquals(changes, newest.populatedSlotCount(), "cumulative changed slots at revision " + revision);
        assertEquals(2, fragments.size());
        assertEquals(revision - changes, fragments.getLast().getRevision());
      }
    } finally {
      for (final var fragment : fragments) {
        ((KeyValueLeafPage) fragment).releaseGuard();
      }
    }
  }
}
