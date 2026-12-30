/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.format.ParentPageStores.Transactions;
import io.sirix.page.ForcedForms;
import io.sirix.page.FragmentForms;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.openhft.hashing.LongHashFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The checksum lists of whole stores. The test reads the lists from the bytes of the data file and
 * computes every checksum itself, so it shares nothing with the writer but the frame layout.
 */
@Verifies("FMT-249")
final class OlderFragmentChecksumsConformanceTest {

  /** Envelope of a page: kind, version, flags. */
  private static final int FLAGS = 2;
  private static final int BEHIND_THE_FLAGS = 3;
  private static final int LIST_FLAG = 0x40;
  private static final int EXTENSION_FLAG = 0x80;

  private static final Set<PageKind> KINDS_WITH_FRAGMENTS =
      EnumSet.of(PageKind.KEYVALUELEAFPAGE, PageKind.HOT_LEAF_PAGE, PageKind.NODE_HISTORY_PAGE, PageKind.ROW_PAGE);

  private static final int OBJECTS = 40;
  private static final int REVISIONS = 14;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /**
   * Every reference of every revision: the list of its head has the checksums of exactly the older
   * fragments the reference names, in its order. A page that no reference names with older fragments
   * has no list. The stores have a revert, a reopening and one transaction for each commit or for
   * all.
   */
  @ParameterizedTest
  @CsvSource({"FULL, 1", "FULL, 3", "DIFFERENTIAL, 1", "DIFFERENTIAL, 2", "DIFFERENTIAL, 3", "DIFFERENTIAL, 8",
      "INCREMENTAL, 1", "INCREMENTAL, 2", "INCREMENTAL, 3", "INCREMENTAL, 8", "SLIDING_SNAPSHOT, 1",
      "SLIDING_SNAPSHOT, 2", "SLIDING_SNAPSHOT, 3", "SLIDING_SNAPSHOT, 8"})
  void everyHeadListsTheChecksumsOfTheFragmentsThatItsReferencesName(final VersioningType versioning, final int window)
      throws IOException {
    for (final Transactions transactions : Transactions.values()) {
      for (final FragmentForms forms : FragmentForms.values()) {
        requireLists(versioning, window, transactions, forms);
      }
    }
  }

  private void requireLists(final VersioningType versioning, final int window, final Transactions transactions,
      final FragmentForms forms) throws IOException {
    final Path database = directory.resolve("store-" + transactions + "-" + forms);
    try (final ForcedForms _ = forms.force()) {
      ParentPageStores.create(database, versioning, window, OBJECTS);
      ParentPageStores.run(database, OBJECTS, REVISIONS, transactions, 9, 6);
    }

    final ResourceConfiguration configuration = ParentPageStores.configuration(database);
    final List<StoredPage> pages = ParentPageStores.pages(database);
    final Map<Long, StoredPage> byKey = new HashMap<>();
    for (final StoredPage page : pages) {
      byKey.put(page.offset(), page);
    }

    final Set<PageKind> listed = EnumSet.noneOf(PageKind.class);
    int longest = 0;
    for (final StoredPage parent : pages) {
      for (final PageReference child : ParentPageStores.children(configuration, parent)) {
        if (child.getKey() == Constants.NULL_ID_LONG) {
          continue;
        }
        final StoredPage head = byKey.get(child.getKey());
        final String where = head.kind() + " at " + head.offset() + ", named by " + parent.kind() + " of revision "
            + parent.revision();
        assertTrue(child.hasHash(), where);
        assertEquals(checksum(head), child.getHashAsLong(), where);

        final List<PageFragmentKey> older = child.getPageFragments();
        final long[] expected = new long[older.size()];
        for (int i = 0; i < expected.length; i++) {
          expected[i] = checksum(byKey.get(older.get(i).key()));
        }
        assertArrayEquals(expected, listOf(head), where);
        assertEquals(expected.length > 0, (head.image()[FLAGS] & LIST_FLAG) != 0, where);
        if (expected.length > 0) {
          listed.add(head.kind());
          longest = Math.max(longest, expected.length);
        }
      }
    }

    if (versioning == VersioningType.FULL || window == 1) {
      assertEquals(EnumSet.noneOf(PageKind.class), listed);
    } else {
      assertTrue(listed.containsAll(EnumSet.of(PageKind.HOT_LEAF_PAGE, PageKind.NODE_HISTORY_PAGE)), listed.toString());
      // A window of 2 can give the heads with older fragments one form and the others the other one.
      final Set<PageKind> documents = forms.kinds();
      documents.retainAll(listed);
      assertTrue(!documents.isEmpty(), "no chain of " + forms.kinds() + ": " + listed);
      if (forms.kinds().size() == 1) {
        assertEquals(forms.kinds(), documents);
      }
      assertEquals(versioning == VersioningType.DIFFERENTIAL
          ? 1
          : window - 1, longest, "the longest chain the window permits");
    }
    for (final StoredPage page : pages) {
      if (!KINDS_WITH_FRAGMENTS.contains(page.kind())) {
        assertEquals(0, page.image()[FLAGS] & LIST_FLAG, page.kind() + " has no fragments");
      }
    }
  }

  static long checksum(final StoredPage page) {
    return LongHashFunction.xx3().hashBytes(page.image());
  }

  /**
   * The list as FMT-249 describes it: a count and that many checksums, most significant byte first.
   */
  static long[] listOf(final StoredPage page) {
    final int flags = page.image()[FLAGS] & 0xFF;
    assertEquals(0, flags & EXTENSION_FLAG, "1.0 writes no extension block into these kinds");
    if (!KINDS_WITH_FRAGMENTS.contains(page.kind()) || (flags & LIST_FLAG) == 0) {
      return new long[0];
    }
    final ByteBuffer image = ByteBuffer.wrap(page.image()).order(ByteOrder.BIG_ENDIAN).position(BEHIND_THE_FLAGS);
    final long[] checksums = new long[image.get() & 0xFF];
    for (int i = 0; i < checksums.length; i++) {
      checksums[i] = image.getLong();
    }
    return checksums;
  }
}
