/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.NodeStorageEngineReader.PageFragmentsResult;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.format.ParentPageStores;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.format.ParentPageStores.Transactions;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.ForcedForms;
import io.sirix.page.FragmentForms;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.KeyValuePage;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.ToIntFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A page whose checksum list is not the one its reference needs is refused as corruption by every
 * read of a chain, and the refusal says whether the list is missing, too short or too long. Each
 * page here has its correct checksum: the reference and the list alone disagree, as they do when a
 * parent or a page was replaced by a valid one of another time.
 */
@Verifies("FMT-249")
final class OlderFragmentChecksumsReadTest {

  private static final int OBJECTS = 40;
  private static final int WINDOW = 4;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @CsvSource({"DIFFERENTIAL, true", "INCREMENTAL, true", "SLIDING_SNAPSHOT, true", "DIFFERENTIAL, false",
      "INCREMENTAL, false", "SLIDING_SNAPSHOT, false"})
  void aListOfAnotherLengthThanTheReferenceIsRefusedByName(final VersioningType versioning, final boolean verify)
      throws IOException {
    for (final FragmentForms forms : List.of(FragmentForms.SLOTTED, FragmentForms.ROWS)) {
      requireRefusals(versioning, verify, forms);
    }
  }

  private void requireRefusals(final VersioningType versioning, final boolean verify, final FragmentForms forms)
      throws IOException {
    final Path path = directory.resolve("store-" + forms);
    try (final ForcedForms _ = forms.force()) {
      ParentPageStores.create(path, versioning, WINDOW, OBJECTS, verify);
      ParentPageStores.run(path, OBJECTS, 7, Transactions.ONE_PER_COMMIT, 0, 0);
    }
    final Map<PageKind, PageReference> chains = new EnumMap<>(PageKind.class);
    final Map<PageKind, PageReference> wholes = new EnumMap<>(PageKind.class);
    findReferences(path, chains, wholes);

    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession(ParentPageStores.RESOURCE);
        JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      assertEquals(verify, session.getResourceConfig().verifyChecksumsOnRead);
      final NodeStorageEngineReader reader = (NodeStorageEngineReader) transaction.getStorageEngineReader();
      for (final PageKind kind : List.of(forms.kinds().iterator().next(), PageKind.NODE_HISTORY_PAGE)) {
        assertChecked(chains.get(kind), wholes.get(kind),
            reference -> records(reader.getPageFragments(reference), false));
        assertChecked(chains.get(kind), wholes.get(kind),
            reference -> records(reader.getOwnedPageFragments(reference), true));
      }
      final PageReference index = chains.get(PageKind.HOT_LEAF_PAGE);
      assertChecked(index, wholes.get(PageKind.HOT_LEAF_PAGE), reference -> {
        final List<HOTLeafPage> window = reader.loadHOTLeafFragments(reference);
        reader.releaseHOTLeafFragments(window, null);
        window.getFirst().close();
        return window.size();
      });
      assertChecked(index, wholes.get(PageKind.HOT_LEAF_PAGE), reference -> {
        final HOTLeafPage complete = (HOTLeafPage) reader.loadHOTPageAndGuard(reference);
        complete.releaseGuard();
        return 1 + reference.getPageFragments().size();
      });
    }
  }

  /**
   * Read {@code chain} as it is stored, and with a list of older fragments of other lengths.
   *
   * @param withoutOlder a reference to a page that has no older fragments
   */
  private static void assertChecked(final PageReference chain, final PageReference withoutOlder,
      final ToIntFunction<PageReference> read) {
    final List<PageFragmentKey> older = chain.getPageFragments();
    final int count = older.size();
    assertEquals(1 + count, readWithEmptyCaches(read, copy(chain, chain.getKey(), older)));

    for (int kept = 0; kept < count; kept++) {
      final PageReference shorter = copy(chain, chain.getKey(), older.subList(0, kept));
      assertRefused("too long: " + count + " checksums for " + kept, read, shorter);
    }
    final List<PageFragmentKey> more = new ArrayList<>(older);
    more.add(older.getLast());
    assertRefused("too short: " + count + " checksums for " + (count + 1), read, copy(chain, chain.getKey(), more));

    final PageReference whole = copy(withoutOlder, withoutOlder.getKey(), List.of(older.getLast()));
    assertRefused("missing: 0 checksums for 1", read, whole);
  }

  private static void assertRefused(final String reason, final ToIntFunction<PageReference> read,
      final PageReference reference) {
    final SirixCorruptionException refusal =
        assertThrows(SirixCorruptionException.class, () -> readWithEmptyCaches(read, reference));
    assertTrue(refusal.getMessage().contains("checksums of its older fragments is " + reason), refusal.getMessage());
    assertEquals(reference.getKey(), refusal.getPageKey());
  }

  private static int readWithEmptyCaches(final ToIntFunction<PageReference> read, final PageReference reference) {
    Databases.clearGlobalCaches();
    return read.applyAsInt(reference);
  }

  private static PageReference copy(final PageReference chain, final long key, final List<PageFragmentKey> older) {
    final PageReference copy = new PageReference().setKey(key);
    copy.setHash(chain.getHashAsLong());
    copy.setPageFragments(new ArrayList<>(older));
    return copy;
  }

  private static int records(final PageFragmentsResult fragments, final boolean owned) {
    for (final KeyValuePage<?> page : fragments.pages()) {
      if (owned) {
        ((KeyValueLeafPage) page).close();
      } else {
        ((KeyValueLeafPage) page).releaseGuard();
      }
    }
    return fragments.pages().size();
  }

  /**
   * Find for each page kind the last stored reference with the longest list of older fragments, and
   * one without any.
   */
  private static void findReferences(final Path database, final Map<PageKind, PageReference> chains,
      final Map<PageKind, PageReference> wholes) throws IOException {
    final ResourceConfiguration configuration = ParentPageStores.configuration(database);
    final Map<Long, PageKind> kinds = new HashMap<>();
    for (final StoredPage page : ParentPageStores.pages(database)) {
      kinds.put(page.offset(), page.kind());
      // A child stands in front of its parent.
      for (final PageReference child : ParentPageStores.children(configuration, page)) {
        if (child.getKey() == Constants.NULL_ID_LONG) {
          continue;
        }
        final PageKind kind = kinds.get(child.getKey());
        final int older = child.getPageFragments().size();
        final PageReference longest = chains.get(kind);
        if (older == 0) {
          wholes.put(kind, child);
        } else if (longest == null || longest.getPageFragments().size() <= older) {
          chains.put(kind, child);
        }
      }
    }
  }
}
