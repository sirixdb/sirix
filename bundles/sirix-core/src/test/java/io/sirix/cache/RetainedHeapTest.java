/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.page.CASPage;
import io.sirix.page.ChangeLogIndexPage;
import io.sirix.page.DeweyIDPage;
import io.sirix.page.IndirectPage;
import io.sirix.page.NamePage;
import io.sirix.page.PageReference;
import io.sirix.page.PathPage;
import io.sirix.page.PathSummaryPage;
import io.sirix.page.ProjectionIndexPage;
import io.sirix.page.TemporalAggregateIndexPage;
import io.sirix.page.ValidTimeIndexPage;
import io.sirix.page.VectorPage;
import io.sirix.page.interfaces.Page;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-303 item 1: what a page is charged covers what it retains, counted object by object, and does
 * not waste the budget on a page that is mostly references.
 */
final class RetainedHeapTest {

  @Property(tries = 60)
  @Verifies("MEM-303")
  void theChargeCoversAnIndirectPageAtEveryFillAndWindow(@ForAll @IntRange(min = 0, max = 1024) final int children,
      @ForAll @IntRange(min = 0, max = 31) final int fragments) {
    assertIndirectPageCovered(children, fragments);
  }

  /**
   * The same at both ends of every layout an indirect page has: up to 4 references, a bitmap, full.
   */
  @ParameterizedTest
  @ValueSource(ints = {1, 3, 8, 32})
  @Verifies("MEM-303")
  void theChargeCoversEveryLayoutOfAnIndirectPage(final int window) {
    for (final int children : new int[] {0, 1, 4, 5, 64, 512, Constants.INP_REFERENCE_COUNT - 2,
        Constants.INP_REFERENCE_COUNT - 1, Constants.INP_REFERENCE_COUNT}) {
      assertIndirectPageCovered(children, window - 1);
    }
  }

  private static void assertIndirectPageCovered(final int children, final int fragments) {
    final IndirectPage page = ParentPages.indirectPage(children, fragments);
    for (int i = 0; i < children; i++) {
      page.referenceAt(i); // builds what the page computes on its first read
    }
    assertCovered(page);
    // An array that grew as a list may be half empty: up to a second slot for each child.
    assertAtMost(RetainedHeapCounter.retainedByPageUncompressed(page) + 8L * children + 400, page);
  }

  @ParameterizedTest
  @ValueSource(ints = {3, 8, 32})
  @Verifies("MEM-303")
  void aFullPageIsNotChargedAThirdMoreThanItRetains(final int window) {
    final IndirectPage page = ParentPages.indirectPage(Constants.INP_REFERENCE_COUNT, window - 1);
    final long counted = RetainedHeapCounter.retainedByPage(page);
    assertTrue(page.retainedHeapBytes() < counted + counted / 3,
        () -> page.retainedHeapBytes() + " charged for " + counted);
  }

  static Stream<Page> indexRoots() {
    return Stream.of(new PathPage(), new CASPage(), new DeweyIDPage(), new VectorPage(), new PathSummaryPage(),
        new ProjectionIndexPage(), new ValidTimeIndexPage(), new TemporalAggregateIndexPage(),
        new ChangeLogIndexPage());
  }

  @ParameterizedTest
  @MethodSource("indexRoots")
  @Verifies("MEM-303")
  void theChargeCoversAnIndexRoot(final Page root) {
    assertCovered(root);
    for (int i = 0; i < 300; i++) {
      root.setOrCreateReference(i, new PageReference().setKey(i).addPageFragment(i, i));
      if (i % 50 == 0) {
        assertCovered(root);
      }
    }
    assertCovered(root);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 12, 13, 100, 1000})
  @Verifies("MEM-303")
  void theChargeCoversTheMapsOfAnIndexRoot(final int indexes) {
    final CASPage cas = new CASPage();
    final PathPage path = new PathPage();
    final PathSummaryPage summary = new PathSummaryPage();
    final VectorPage vector = new VectorPage();
    for (int i = 0; i < indexes; i++) {
      cas.incrementAndGetMaxHotPageKey(i);
      path.incrementAndGetMaxHotPageKey(i);
      summary.incrementAndGetMaxNodeKey(i);
      vector.incrementAndGetMaxNodeKey(i);
    }
    Stream.of(cas, path, summary, vector).forEach(RetainedHeapTest::assertCovered);
  }

  @Test
  @Verifies("MEM-303")
  void theChargeCoversAnIndirectPageOfAHotTrieAndWhatReadsAddToIt() {
    final HOTIndirectPage page = ParentPages.hotIndirectPage(32, 31);
    assertCovered(page);
    page.getDiscriminativeBits();
    assertCovered(page);
    long charged = page.retainedHeapBytes();
    for (int i = 0; i < page.getNumChildren(); i++) {
      final long grown = page.cacheChildFirstKey(i, new byte[1 + i * 40]);
      assertEquals(charged + grown, page.retainedHeapBytes(), "a read reports exactly what it added");
      charged += grown;
      assertCovered(page);
    }
    assertAtMost(RetainedHeapCounter.retainedByPageUncompressed(page) + 64, page);
  }

  /** A name page as storage hands it out carries a bitmap of the live names of each dictionary. */
  @Test
  @Verifies("MEM-303")
  void theChargeCoversTheNamePageOfACommittedRevision(@TempDir final Path directory) {
    final StringBuilder json = new StringBuilder("{\"name\":0");
    for (int i = 0; i < 5_000; i++) {
      json.append(",\"name").append(i).append("\":0");
    }
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("names").build());
      try (JsonResourceSession session = database.beginResourceSession("names");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append('}').toString()));
      }
      Databases.getGlobalBufferManager().clearAllCaches();
      try (JsonResourceSession session = database.beginResourceSession("names");
          StorageEngineReader reader = session.beginStorageEngineReader()) {
        assertCovered(reader.getNamePage(reader.getActualRevisionRootPage()));
      }
    }
  }

  private static void assertCovered(final Page page) {
    final long counted = RetainedHeapCounter.retainedByPageUncompressed(page);
    assertTrue(page.retainedHeapBytes() >= counted, () -> page.getClass().getSimpleName() + " is charged "
        + page.retainedHeapBytes() + " B and retains " + counted + " B without compressed references");
    // The capacity of lists, maps and bitmaps is not visible, so they may be charged up to double.
    assertAtMost(2 * counted + 320, page);
  }

  private static void assertAtMost(final long limit, final Page page) {
    assertTrue(page.retainedHeapBytes() <= limit, () -> page.getClass().getSimpleName() + " is charged "
        + page.retainedHeapBytes() + " B, more than " + limit + " B");
  }
}
