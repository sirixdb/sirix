/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.interval;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.index.hot.HOTIndexReader;
import io.sirix.index.hot.HOTIndexWriter;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Work budget of a scan over stored valid-time leaves, in key words that are compared. */
@Isolated
final class ValidTimeScanWorkTest {

  @TempDir
  Path directory;

  @AfterEach
  void closeDatabases() {
    Databases.clearGlobalCaches();
  }

  /**
   * A slot is compared once, with the group in front of it, and the word that holds the fork decides.
   * The bounds of a whole scan differ from every key in the prefix the leaf holds once. The slot a
   * group starts with is not compared with the key that was copied from it.
   */
  @Test
  @Verifies("FMT-236")
  void aScanComparesASlotOnce() {
    assumeTrue(VersioningType.hotMergeDiagEnabled(), "suffix probes are counted with sirix.hot.mergeDiag");
    final int count = 300;
    final Path file = directory.resolve("scan");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(file)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").storeDiffs(false).build());
      try (JsonResourceSession session = database.beginResourceSession("resource");
          JsonNodeTrx trx = session.beginNodeTrx()) {
        final HOTIndexWriter<ValidTimeKey> writer = HOTIndexWriter.create(trx.getStorageEngineWriter(),
            ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, 0);
        for (int i = 0; i < count; i++) {
          writer.indexNodeKey(new ValidTimeKey(ValidTimeKey.STORE_LOWER, i, 7L * i), i);
        }
        trx.commit();
      }
      // Read the stored leaves, not the slots that the transaction left in the cache.
      Databases.clearGlobalCaches();
      try (JsonResourceSession session = database.beginResourceSession("resource");
          JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx()) {
        final StorageEngineReader engine = trx.getStorageEngineReader();
        final HotOrderedStore store = new HotOrderedStore(ValidTimeKey.STORE_LOWER, null,
            HOTIndexReader.create(engine, ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, 0));
        final long[] seen = new long[2];
        final long before = HOTLeafPage.suffixProbeReads() + HOTLeafPage.packedComparisonReads();
        store.forEachRef(key -> {
          seen[0]++;
          seen[1] += key;
        });
        final long words = HOTLeafPage.suffixProbeReads() + HOTLeafPage.packedComparisonReads() - before;
        assertEquals(count, seen[0]);
        assertEquals(count * (count - 1L) / 2, seen[1]);
        assertTrue(words > count / 2 && words <= count + count / 10, words + " words for " + count + " keys");
      }
    }
  }
}
