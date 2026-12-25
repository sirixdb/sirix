package io.sirix.budget;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.format.ParentPageStores;
import io.sirix.format.ParentPageStores.StoredPage;
import io.sirix.format.ParentPageStores.Transactions;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.ReferenceBlockImages;
import io.sirix.settings.VersioningType;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Counts the bytes of parent pages per commit and of the largest parent, in the compact reference
 * block and in the fixed-width form it replaces, and appends the rows to the file named by
 * {@code -Dsirix.parentBytes.report}. A recorded measurement, not a check: it runs only when that
 * property is set. One figure of a page is its stored size; the other is computed from its decoded
 * children, because everything else of the page is the same in both forms: 18 bytes per child with
 * a hash, 10 without, 9 for a HOT child and 12 per older fragment in the fixed-width form, the
 * bytes of a second encoder in the compact one. {@code -Dsirix.parentBytes.stored=fixed} says that
 * the build under test stores the fixed-width form; the test uses nothing the two builds do not
 * share, so the same source run on either build gives both columns, each once stored and once
 * computed.
 *
 * <p>
 * {@code -Dsirix.parentBytes.wide} is the number of objects of the wide tree; 360,000 give more
 * than 1,024 leaf pages and so one parent with every slot in use, in the document index and in the
 * record-to-revisions index, whose leaf pages change with those of the document.
 * </p>
 */
@EnabledIfSystemProperty(named = "sirix.parentBytes.report", matches = ".+")
final class ParentPageBytesCountTest {

  @TempDir
  Path directory;

  @AfterEach
  void closeStores() {
    Databases.clearGlobalCaches();
  }

  @Test
  void countParentBytes() throws IOException {
    final Path report = Path.of(System.getProperty("sirix.parentBytes.report"));
    final int wide = Integer.getInteger("sirix.parentBytes.wide", 360_000);
    final boolean storedFixed = "fixed".equals(System.getProperty("sirix.parentBytes.stored", "compact"));
    final List<String> rows = new ArrayList<>();
    rows.add("| Tree and changes | Versioning, window | Parents per commit | Parent bytes per commit, fixed width"
        + " | compact | Share | Largest parent: children, longest list | its bytes, fixed width | compact | Share |"
        + " All bytes of the commit, as stored (" + (storedFixed
            ? "fixed width"
            : "compact")
        + ") |");
    rows.add("|---|---|---|---|---|---|---|---|---|---|---|");
    int store = 0;
    for (final String shape : new String[] {"small", "wide", "wide, every leaf"}) {
      for (final VersioningType versioning : new VersioningType[] {VersioningType.SLIDING_SNAPSHOT,
          VersioningType.INCREMENTAL}) {
        for (final int window : new int[] {3, 8, 32}) {
          final int objects = shape.equals("small")
              ? 600
              : wide;
          final int lastRevision = window + 6;
          final Path databasePath = directory.resolve("store" + store++);
          ParentPageStores.create(databasePath, versioning, window, objects);
          if (shape.endsWith("every leaf")) {
            ParentPageStores.runDense(databasePath, lastRevision, 100);
          } else {
            ParentPageStores.run(databasePath, objects, lastRevision, Transactions.ONE, 0, 0);
          }
          rows.add(
              row(shape + " (" + objects + " objects)", versioning, window, lastRevision, databasePath, storedFixed));
          Databases.clearGlobalCaches();
          deleteRecursively(databasePath);
          Files.write(report, rows, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        }
      }
    }
  }

  private static String row(final String shape, final VersioningType versioning, final int window,
      final int lastRevision, final Path databasePath, final boolean storedFixed) throws IOException {
    final ResourceConfiguration configuration = ParentPageStores.configuration(databasePath);
    final long[] compact = new long[lastRevision + 1];
    final long[] fixedWidth = new long[lastRevision + 1];
    final long[] all = new long[lastRevision + 1];
    final int[] parents = new int[lastRevision + 1];
    long largestCompact = 0;
    long largestFixedWidth = 0;
    int largestChildren = 0;
    int largestList = 0;
    for (final StoredPage page : ParentPageStores.pages(databasePath)) {
      assertTrue(page.revision() <= lastRevision);
      all[page.revision()] += page.image().length;
      final boolean hot = page.kind() == PageKind.HOT_INDIRECT_PAGE;
      if (page.kind() != PageKind.INDIRECTPAGE && !hot) {
        continue;
      }
      final List<@Nullable PageReference> children = new ArrayList<>(ParentPageStores.children(configuration, page));
      final long compactBlock = ReferenceBlockImages.block(children, !hot).length;
      final long fixedWidthBlock = ReferenceBlockImages.fixedWidthBytes(children, !hot);
      final long asCompact = storedFixed
          ? page.image().length - fixedWidthBlock + compactBlock
          : page.image().length;
      final long asFixedWidth = storedFixed
          ? page.image().length
          : page.image().length - compactBlock + fixedWidthBlock;
      parents[page.revision()]++;
      compact[page.revision()] += asCompact;
      fixedWidth[page.revision()] += asFixedWidth;
      // The largest parent of the last revision, by children and then by bytes.
      if (page.revision() == lastRevision
          && (children.size() > largestChildren || children.size() == largestChildren && asCompact > largestCompact)) {
        largestChildren = children.size();
        largestCompact = asCompact;
        largestFixedWidth = asFixedWidth;
        largestList = 0;
        for (final PageReference child : children) {
          largestList = Math.max(largestList, child.getPageFragments().size());
        }
      }
    }
    // The commits behind the filled window: the steady state of the series.
    final int from = window + 2;
    final long medianCompact = median(compact, from, lastRevision);
    final long medianFixedWidth = median(fixedWidth, from, lastRevision);
    return "| " + shape + " | " + versioning + ", " + window + " | " + median(parents, from, lastRevision) + " | "
        + medianFixedWidth + " | " + medianCompact + " | " + percent(medianCompact, medianFixedWidth) + " | "
        + largestChildren + ", " + largestList + " | " + largestFixedWidth + " | " + largestCompact + " | "
        + percent(largestCompact, largestFixedWidth) + " | " + median(all, from, lastRevision) + " |";
  }

  private static String percent(final long part, final long whole) {
    return whole == 0
        ? "-"
        : (part * 1000 / whole) / 10.0 + " %";
  }

  private static long median(final long[] values, final int from, final int to) {
    final long[] sorted = Arrays.copyOfRange(values, from, to + 1);
    Arrays.sort(sorted);
    return sorted[sorted.length / 2];
  }

  private static int median(final int[] values, final int from, final int to) {
    final int[] sorted = Arrays.copyOfRange(values, from, to + 1);
    Arrays.sort(sorted);
    return sorted[sorted.length / 2];
  }

  private static void deleteRecursively(final Path root) throws IOException {
    try (var paths = Files.walk(root)) {
      for (final Path path : paths.sorted((left, right) -> right.compareTo(left)).toList()) {
        Files.delete(path);
      }
    }
  }
}
