package io.sirix.index.changelog;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-237: what a read of the change log loads when nothing is cached. */
@Verifies("FMT-237")
final class ChangeLogSlotReadTest {
  private static final int REVISIONS = 20;

  /**
   * The slabs of all revisions share one leaf, whose newest fragment holds the slab of its revision.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aSlabIsReadFromTheFragmentOfItsRevision(final VersioningType versioning, @TempDir final Path directory) {
    final Path path = directory.resolve("log");
    final List<ChangeLogSlab> slabs = write(path, versioning);
    for (final ChangeLogSlab slab : slabs) {
      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          JsonResourceSession session = database.beginResourceSession("data");
          StorageEngineReader storage = session.beginStorageEngineReader(slab.revision())) {
        final long before = olderFragments();
        final byte[] identity = Objects.requireNonNull(ChangeLogStorage.identity(storage, 0, slab.revision()));
        assertEquals(0, olderFragments() - before, "older fragments for the identity of " + slab.revision());
        final ChangeLogSlab read = ChangeLogStorage.read(storage, 0, slab.revision());
        assertEquals(0, olderFragments() - before, "older fragments for the slab of " + slab.revision());
        assertArrayEquals(slab.encode(), read.encode());
        assertEquals(16, identity.length);
      }
    }
  }

  /** The slab of the revision before is one fragment further back, and a missing one is not found. */
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = {"INCREMENTAL", "SLIDING_SNAPSHOT"})
  void anOlderSlotCostsTheFragmentsUpToIt(final VersioningType versioning, @TempDir final Path directory) {
    final Path path = directory.resolve("log");
    write(path, versioning);
    int farther = 0;
    for (int revision = 3; revision <= REVISIONS; revision++) {
      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          JsonResourceSession session = database.beginResourceSession("data");
          StorageEngineReader storage = session.beginStorageEngineReader(revision)) {
        final long before = olderFragments();
        assertEquals(16, Objects.requireNonNull(ChangeLogStorage.identity(storage, 0, revision - 1)).length);
        final long walked = olderFragments() - before;
        assertTrue(walked <= 1, walked + " older fragments for revision " + (revision - 1) + " at " + revision);
        farther += (int) walked;
        assertNull(ChangeLogStorage.identity(storage, 0, revision + 1));
      }
    }
    assertTrue(farther > 0, "no slot was in an older fragment");
  }

  private static long olderFragments() {
    return VersioningType.fragmentsWalked() + VersioningType.pointFragmentsWalked();
  }

  private static List<ChangeLogSlab> write(final Path path, final VersioningType versioning) {
    final Random random = new Random(7);
    final byte[] kinds = {ChangeLogSlab.LONG, ChangeLogSlab.STRING};
    final List<ChangeLogSlab> slabs = new ArrayList<>();
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("data")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("data");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertObjectAsFirstChild();
        for (int revision = 1; revision <= REVISIONS; revision++) {
          final ChangeLogSlab slab = ChangeLogTestData.slab(random, 0, revision, kinds, 3);
          slabs.add(slab);
          try (ChangeLogStorage log = new ChangeLogStorage(writer.getStorageEngineWriter(), 0)) {
            log.write(slab);
          }
          writer.commit();
        }
      }
    }
    return slabs;
  }
}
