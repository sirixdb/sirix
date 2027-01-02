/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import io.sirix.access.ResourceConfiguration;
import io.sirix.api.ResourceSession;
import io.sirix.api.NodeTrx;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * What a storage remembers of a revision does not outlive the revision (TXN-404): a reader of the
 * same process, asked for a removed revision, answers as one without a memory does.
 */
@Verifies("TXN-404")
final class RevisionMetadataAfterTruncationTest {

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void aReaderKnowsNoCommitTimeOfARemovedRevision(final StorageType type, @TempDir final Path root) throws Exception {
    final Path store = root.toRealPath().resolve("db");
    FaultedStore.create(store, Flavor.JSON, type);
    try (final var database = FaultedStore.open(store, Flavor.JSON);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx writer = session.beginNodeTrx()) {
      for (int value = 0; value < 3; value++) {
        FaultedStore.insert(writer, value);
        writer.commit();
      }
      final ResourceConfiguration configuration = session.getResourceConfig();
      final IOStorage storage = type.getInstance(configuration);
      try (final Reader reader = storage.createReader()) {
        final Instant kept = reader.readRevisionRootPageCommitTimestamp(2);
        final Instant removed = reader.readRevisionRootPageCommitTimestamp(4);
        assertEquals(5, storage.getRevisionIndexHolder().get().size());
        writer.truncateTo(2);
        assertEquals(3, storage.getRevisionIndexHolder().get().size(), "the times of revision 0 to 2");
        assertEquals(kept, reader.readRevisionRootPageCommitTimestamp(2));
        for (int revision = 3; revision <= 4; revision++) {
          final int gone = revision;
          assertThrows(RuntimeException.class, () -> reader.readRevisionRootPageCommitTimestamp(gone),
              () -> "revision " + gone + " of " + removed);
        }
      }
    }
  }
}
