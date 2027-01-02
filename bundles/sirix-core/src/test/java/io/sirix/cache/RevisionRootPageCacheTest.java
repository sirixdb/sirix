/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.JsonTestHelper;
import io.sirix.JsonTestHelper.PATHS;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.page.NamePage;
import io.sirix.page.PageReference;
import io.sirix.page.PathPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.ValuePage;
import io.sirix.page.interfaces.Page;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/** A cached revision root must not keep pages of tries alive that nothing counts (FMT-275). */
@Verifies("FMT-275")
final class RevisionRootPageCacheTest {

  @BeforeEach
  @AfterEach
  void deleteStores() {
    JsonTestHelper.deleteEverything();
  }

  @Test
  @DisplayName("a root that is cached lets go of the pages below its name page and its value page")
  void aCachedRootHoldsNoPageOfATrie() {
    try (final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
        final var session = database.beginResourceSession(JsonTestHelper.RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertObjectAsFirstChild();
        ValuePage.addSymbolTable(new byte[] {1}, writer.getStorageEngineWriter());
        ValuePage.reserveProjectionValueKeys(1, writer.getStorageEngineWriter());
        writer.commit();
      }
      try (final StorageEngineReader reader = session.beginStorageEngineReader(1)) {
        final RevisionRootPageCacheKey key =
            new RevisionRootPageCacheKey(reader.getDatabaseId(), reader.getResourceId(), 1);
        for (final boolean many : new boolean[] {false, true}) {
          final RevisionRootPage root = new RevisionRootPage(reader.getActualRevisionRootPage(), 1);
          final ValuePage values = new ValuePage(reader.getValuePage(root));
          final NamePage names = new NamePage(reader.getNamePage(root));
          final PageReference valueReference = root.getValuePageReference();
          assertNotNull(valueReference);
          valueReference.setPage(values);
          root.getNamePageReference().setPage(names);
          hold(values);
          hold(names);
          final RevisionRootPageCache cache = new RevisionRootPageCache(4);
          if (many) {
            cache.putAll(Map.of(key, root));
          } else {
            cache.put(key, root);
          }
          assertHoldsNothing(values);
          assertHoldsNothing(names);
          assertEquals(root.getRevision(), cache.get(key).getRevision());
        }
      }
    }
  }

  private static void hold(final Page page) {
    assertFalse(page.getReferences().isEmpty());
    for (final PageReference reference : page.getReferences()) {
      reference.setPage(new PathPage());
    }
  }

  private static void assertHoldsNothing(final Page page) {
    for (final PageReference reference : page.getReferences()) {
      assertNull(reference.getPage());
    }
  }
}
