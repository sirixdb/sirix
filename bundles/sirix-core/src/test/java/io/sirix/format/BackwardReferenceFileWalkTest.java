package io.sirix.format;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.format.ParentPageStores.Transactions;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Walks the data file of a store and compares every key a page stores for a child with the offset
 * of the page that stores it (invariant I3 of the reference layout).
 */
@Verifies("TXN-617")
final class BackwardReferenceFileWalkTest {

  /** Enough numbers for a CAS index of more than one leaf, so the store holds HOT indirect pages. */
  private static final int OBJECTS = 8_000;

  @TempDir
  Path directory;

  @AfterEach
  void closeStores() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyStoredKeyIsBelowThePageThatStoresIt(final VersioningType versioning) throws IOException {
    final Path databasePath = directory.resolve("store");
    ParentPageStores.create(databasePath, versioning, 3, OBJECTS);
    // More than one write transaction, a revert, and a store that was closed in between.
    ParentPageStores.run(databasePath, OBJECTS, 14, Transactions.ONE_PER_COMMIT, 9, 6);

    final ResourceConfiguration configuration = ParentPageStores.configuration(databasePath);
    final List<StoredPage> pages = ParentPageStores.pages(databasePath);
    final LongOpenHashSet frames = new LongOpenHashSet(pages.size());
    for (final StoredPage page : pages) {
      frames.add(page.offset());
    }

    long keys = 0;
    long fragmentKeys = 0;
    int parents = 0;
    boolean sawHotParent = false;
    for (final StoredPage page : pages) {
      final List<PageReference> children = ParentPageStores.children(configuration, page);
      if (ParentPageStores.holdsChildReferences(page.kind())) {
        parents++;
        sawHotParent |= page.kind() == PageKind.HOT_INDIRECT_PAGE;
      }
      for (final PageReference child : children) {
        final String where = page.kind() + " at " + page.offset() + " of revision " + page.revision();
        final long head = child.getKey();
        if (head == Constants.NULL_ID_LONG) {
          assertTrue(child.getPageFragments().isEmpty(), where + ": fragments without a head");
          continue;
        }
        keys++;
        assertTrue(child.hasHash(), where + ": the key " + head + " has no checksum");
        assertTrue(head < page.offset(), where + " stores the key " + head);
        assertTrue(frames.contains(head), where + ": the key " + head + " is no frame");
        long previous = head;
        for (final PageFragmentKey fragment : child.getPageFragments()) {
          fragmentKeys++;
          assertTrue(fragment.hasHash(), where + ": the fragment key " + fragment.key() + " has no checksum");
          assertTrue(fragment.key() < previous, where + ": fragment key " + fragment.key() + " behind " + previous);
          assertTrue(frames.contains(fragment.key()), where + ": the fragment key " + fragment.key() + " is no frame");
          previous = fragment.key();
        }
      }
    }
    // The walk saw what it claims to cover.
    assertTrue(parents > 30, "parents: " + parents);
    assertTrue(keys > 100, "keys: " + keys);
    assertTrue(sawHotParent, "no HOT indirect page in the store");
    if (versioning != VersioningType.FULL) {
      assertTrue(fragmentKeys > 0, "no fragment key in the store");
    }
  }
}
