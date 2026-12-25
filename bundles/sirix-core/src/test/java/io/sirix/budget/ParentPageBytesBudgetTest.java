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
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Counts the bytes of the parent pages a series of commits stores. Every indirect page and every
 * HOT indirect page holds exactly the reference block of its children, the block stays inside the
 * bound of FMT-230 and below the fixed-width form, and a commit writes no indirect page twice.
 * Bytes only: the figures are the same on every machine.
 */
@Verifies("FMT-230")
final class ParentPageBytesBudgetTest {

  /** About three leaf pages of the document. */
  private static final int SMALL = 600;

  /** About forty leaf pages of the document under one parent. */
  private static final int WIDE = 14_000;

  @TempDir
  Path directory;

  @AfterEach
  void closeStores() {
    Databases.clearGlobalCaches();
  }

  static Stream<Arguments> shapes() {
    final List<Arguments> arguments = new ArrayList<>();
    for (final int objects : new int[] {SMALL, WIDE}) {
      for (final VersioningType versioning : new VersioningType[] {VersioningType.SLIDING_SNAPSHOT,
          VersioningType.INCREMENTAL}) {
        for (final int window : new int[] {3, 8, 32}) {
          arguments.add(Arguments.of(objects, versioning, window));
        }
      }
    }
    return arguments.stream();
  }

  @ParameterizedTest
  @MethodSource("shapes")
  void aParentPageStoresTheBlockOfItsChildrenAndNothingElse(final int objects, final VersioningType versioning,
      final int window) throws IOException {
    final int lastRevision = window + 6;
    final Path databasePath = directory.resolve("store");
    ParentPageStores.create(databasePath, versioning, window, objects);
    ParentPageStores.run(databasePath, objects, lastRevision, Transactions.ONE, 0, 0);

    final ResourceConfiguration configuration = ParentPageStores.configuration(databasePath);
    final List<StoredPage> pages = ParentPageStores.pages(databasePath);
    final long[] blockBytesOfCommit = new long[lastRevision + 1];
    final long[] fixedWidthBytesOfCommit = new long[lastRevision + 1];
    final LongOpenHashSet[] referencedInCommit = new LongOpenHashSet[lastRevision + 1];
    int mostChildren = 0;
    int longestList = 0;
    for (final StoredPage page : pages) {
      assertTrue(page.revision() <= lastRevision, "a frame behind the last revision root");
      if (!ParentPageStores.holdsChildReferences(page.kind())) {
        continue;
      }
      final List<@Nullable PageReference> children = new ArrayList<>(ParentPageStores.children(configuration, page));
      if (referencedInCommit[page.revision()] == null) {
        referencedInCommit[page.revision()] = new LongOpenHashSet();
      }
      for (final PageReference child : children) {
        referencedInCommit[page.revision()].add(child.getKey());
      }
      final boolean hot = page.kind() == PageKind.HOT_INDIRECT_PAGE;
      if (page.kind() != PageKind.INDIRECTPAGE && !hot) {
        continue;
      }
      final String where = page.kind() + " at " + page.offset() + " of revision " + page.revision();
      final byte[] block = ReferenceBlockImages.block(children, !hot);
      final byte[] stored = hot
          ? Arrays.copyOfRange(page.image(), Math.max(0, page.image().length - block.length), page.image().length)
          : storedBlockOfIndirectPage(page.image());
      assertArrayEquals(block, stored, where + " does not hold the block of its children: "
          + HexFormat.of().formatHex(page.image(), 0, Math.min(page.image().length, 64)));

      for (final PageReference child : children) {
        assertTrue(ReferenceBlockImages.isRegular(child.getKey()) && child.getKey() < (1L << 35), where);
        longestList = Math.max(longestList, child.getPageFragments().size());
      }
      final long bound = ReferenceBlockImages.boundBytes(children);
      final long fixedWidth = ReferenceBlockImages.fixedWidthBytes(children, !hot);
      assertTrue(block.length <= bound, where + ": " + block.length + " bytes, bound " + bound);
      assertTrue(block.length <= fixedWidth, where + ": " + block.length + " bytes, fixed width " + fixedWidth);
      mostChildren = Math.max(mostChildren, children.size());
      blockBytesOfCommit[page.revision()] += block.length;
      fixedWidthBytesOfCommit[page.revision()] += fixedWidth;
    }

    // A commit writes an indirect page once: every one it wrote is named by a page of the same commit.
    for (final StoredPage page : pages) {
      if (page.kind() == PageKind.INDIRECTPAGE || page.kind() == PageKind.HOT_INDIRECT_PAGE) {
        assertTrue(referencedInCommit[page.revision()].contains(page.offset()), page.kind() + " at " + page.offset()
            + " of revision " + page.revision() + " is named by no page of its commit");
      }
    }

    // The fixture is what its name says.
    assertTrue(objects == SMALL
        ? mostChildren >= 3
        : mostChildren >= 36, "most children: " + mostChildren);
    assertEquals(window - 1, longestList, "longest fragment list");
    if (Boolean.getBoolean("sirix.workBudget.print")) {
      final StringBuilder table = new StringBuilder(256).append(objects)
                                                        .append(" objects, ")
                                                        .append(versioning)
                                                        .append(", window ")
                                                        .append(window)
                                                        .append(": reference-block bytes per commit")
                                                        .append(" (fixed width in brackets):");
      for (int commit = 1; commit <= lastRevision; commit++) {
        table.append(' ')
             .append(blockBytesOfCommit[commit])
             .append('(')
             .append(fixedWidthBytesOfCommit[commit])
             .append(')');
      }
      System.out.println(table);
    }
  }

  /**
   * The bytes between the presence part of an indirect page and its end, or its offsets. The envelope
   * and the presence part are not what this test is about; their layout is fixed (FMT-201).
   */
  private static byte[] storedBlockOfIndirectPage(final byte[] image) {
    // Kind, version, flags, delegate type.
    final int delegate = image[3];
    if (delegate == 0) {
      final int count = image[4];
      return Arrays.copyOfRange(image, 5, image.length - 2 * count);
    }
    final int presenceBytes = (image[4] & 0xFF) | (image[5] & 0xFF) << 8;
    return Arrays.copyOfRange(image, 6 + presenceBytes, image.length);
  }
}
