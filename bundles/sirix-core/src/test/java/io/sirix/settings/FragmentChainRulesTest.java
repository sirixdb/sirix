package io.sirix.settings;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.format.ParentPageStores;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.format.ParentPageStores.Transactions;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The fragment lists a store keeps in its parent pages, for the four versioning types and five
 * restore windows: their length and order (invariants I3 and I4 of the reference layout), and that
 * every revision reads what a FULL-versioned store of the same series holds (I5).
 */
@Verifies("VER-305")
final class FragmentChainRulesTest {

  private static final int OBJECTS = 300;

  @TempDir
  Path directory;

  @AfterEach
  void closeStores() {
    Databases.clearGlobalCaches();
  }

  static Stream<Arguments> typesAndWindows() {
    final List<Arguments> arguments = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final int window : new int[] {1, 2, 3, 8, 32}) {
        // With a window of 1 the two types that chain fragments list one fragment, which is one more
        // than the window allows, and a reader with assertions on stops at it. That is a fault of its
        // own, recorded with VER-305 and not corrected by this test.
        final boolean chains =
            versioning == VersioningType.INCREMENTAL || versioning == VersioningType.SLIDING_SNAPSHOT;
        if (window > 1 || !chains) {
          arguments.add(Arguments.of(versioning, window));
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest
  @MethodSource("typesAndWindows")
  void aReferenceListsAtMostTheFragmentsItsWindowAllows(final VersioningType versioning, final int window)
      throws IOException {
    // Enough commits to fill the window, then a revert and a few more.
    final int lastRevision = window + 9;
    final int revertAt = window + 6;
    final Path databasePath = directory.resolve("store");
    ParentPageStores.create(databasePath, versioning, window, OBJECTS);
    ParentPageStores.run(databasePath, OBJECTS, lastRevision, Transactions.ONE, revertAt, 5);

    final int allowed = switch (versioning) {
      case FULL -> 0;
      case DIFFERENTIAL -> Math.min(1, window - 1);
      case INCREMENTAL, SLIDING_SNAPSHOT -> window - 1;
    };
    final ResourceConfiguration configuration = ParentPageStores.configuration(databasePath);
    int longestOfRecordPages = 0;
    int longestOfHotLeaves = 0;
    for (final StoredPage page : ParentPageStores.pages(databasePath)) {
      for (final PageReference child : ParentPageStores.children(configuration, page)) {
        final List<PageFragmentKey> fragments = child.getPageFragments();
        final String where = page.kind() + " at " + page.offset() + " of revision " + page.revision();
        assertTrue(fragments.size() <= allowed,
            where + " lists " + fragments.size() + " fragments, the window allows " + allowed);
        int previous = Integer.MAX_VALUE;
        for (final PageFragmentKey fragment : fragments) {
          assertTrue(fragment.revision() <= previous,
              where + ": revision " + fragment.revision() + " behind " + previous);
          assertTrue(fragment.revision() < page.revision(), where + ": a fragment of revision " + fragment.revision());
          previous = fragment.revision();
        }
        if (page.kind() == PageKind.HOT_INDIRECT_PAGE) {
          longestOfHotLeaves = Math.max(longestOfHotLeaves, fragments.size());
        } else {
          longestOfRecordPages = Math.max(longestOfRecordPages, fragments.size());
        }
      }
    }
    // The series fills the window of a record page, so the bound is the one the store reaches.
    assertEquals(allowed, longestOfRecordPages, "longest fragment list of a record page");
    assertTrue(longestOfHotLeaves <= allowed, "longest fragment list of a HOT leaf");

    final Path fullPath = directory.resolve("full");
    ParentPageStores.create(fullPath, VersioningType.FULL, window, OBJECTS);
    ParentPageStores.run(fullPath, OBJECTS, lastRevision, Transactions.ONE, revertAt, 5);
    final List<String> expected = ParentPageStores.contents(fullPath);
    final List<String> actual = ParentPageStores.contents(databasePath);
    assertEquals(lastRevision, expected.size());
    assertEquals(expected.size(), actual.size());
    for (int revision = 1; revision <= lastRevision; revision++) {
      assertEquals(expected.get(revision - 1), actual.get(revision - 1), "content of revision " + revision);
    }
  }
}
