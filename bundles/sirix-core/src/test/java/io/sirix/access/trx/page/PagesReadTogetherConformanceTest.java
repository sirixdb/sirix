/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.budget.EngineWorkCounters;
import io.sirix.cache.Allocators;
import io.sirix.cache.BufferManager;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.io.StorageType;
import io.sirix.io.fault.PageReadCounts;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NamePage;
import io.sirix.page.PageReference;
import io.sirix.page.UberPage;
import io.sirix.page.interfaces.Page;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

/**
 * Pages that are read together, ahead of the reads that need them, have one owner each, whatever happens
 * in between: none stays guarded, none is lost to the allocator, and no answer changes (FMT-277,
 * FMT-605).
 *
 * <p>
 * Each store is read with empty caches. When everything is closed and the caches are empty again, the
 * frames in use have to be those from before.
 * </p>
 */
@Isolated
final class PagesReadTogetherConformanceTest {
  private static final int PARTS = 400;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  @Verifies("FMT-277")
  @DisplayName("pages are neighbours up to a distance of 4 KiB, to either side")
  void neighboursAreAtMostFourKibibytesApart() {
    final PageReference page = new PageReference().setKey(10_000);
    assertTrue(NodeStorageEngineReader.areNeighbours(page, new PageReference().setKey(14_096)));
    assertTrue(NodeStorageEngineReader.areNeighbours(page, new PageReference().setKey(5_904)));
    assertFalse(NodeStorageEngineReader.areNeighbours(page, new PageReference().setKey(14_097)));
    assertFalse(NodeStorageEngineReader.areNeighbours(page, new PageReference().setKey(5_903)));
  }

  @Test
  @Verifies("FMT-277")
  @DisplayName("names that are in memory are not fetched again")
  void thePathSummaryAndItsNamesAreFetchedOnce() {
    names((session, reader, counts) -> {
      // The two pages under the root, their newest fragments and the older ones.
      assertEquals(3, accesses(reader::readPathSummaryWithNames));
      assertNothingIsGuarded(reader);
      assertEquals(0, accesses(reader::readPathSummaryWithNames));
      assertNothingIsGuarded(reader);
      assertNames(reader);
    });
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  @Verifies("FMT-277")
  @DisplayName("another reader brings the same pages while the newest, or the older, fragments are read")
  void anotherReaderIsFasterWithTheNames(final int read) {
    names((session, reader, counts) -> {
      atRead(counts, read, _ -> {
        try (StorageEngineReader other = session.beginStorageEngineReader(3)) {
          other.readPathSummaryWithNames();
        }
      });
      reader.readPathSummaryWithNames();
      assertNothingIsGuarded(reader);
      assertNames(reader);
    });
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  @Verifies("FMT-277")
  @DisplayName("a page of names that is no record page is left to the read that needs it")
  void aPageOfAnotherKindAmongTheNames(final int read) {
    names((session, reader, counts) -> {
      atRead(counts, read, PagesReadTogetherConformanceTest::replaceTheFirst);
      reader.readPathSummaryWithNames();
      assertNothingIsGuarded(reader);
      assertNames(reader);
    });
  }

  @Test
  @Verifies("FMT-605")
  @DisplayName("two leaves with an older fragment each come with two reads")
  void twoLeavesComeTogether() {
    leaves((session, reader, counts) -> {
      final PageReference[] two = twoLeaves(reader, 2);
      assertEquals(2, accesses(() -> assertEquals(2, reader.loadHOTPagesTogether(two, 2))));
      assertNothingIsGuarded(reader);
      assertEquals(0, accesses(() -> assertLeaves(reader, two)));
    });
  }

  @Test
  @Verifies("FMT-605")
  @DisplayName("leaves in memory are not fetched again, under whichever reference")
  void leavesInMemoryAreNotFetched() {
    leaves((session, reader, counts) -> {
      reader.loadHOTPagesTogether(twoLeaves(reader, 2), 2);
      final PageReference[] again = twoLeaves(reader, 2);
      assertEquals(0, accesses(() -> assertEquals(0, reader.loadHOTPagesTogether(again, 2))));
      assertNothingIsGuarded(reader);
      try (StorageEngineReader older = session.beginStorageEngineReader(1)) {
        // What was an older fragment there is the whole leaf here.
        final PageReference[] whole = twoLeaves(older, 1);
        assertEquals(0, accesses(() -> assertEquals(0, older.loadHOTPagesTogether(whole, 2))));
        assertNothingIsGuarded(older);
        assertEquals(0, accesses(() -> assertLeaves(older, whole)));
      }
    });
  }

  @Test
  @Verifies("FMT-605")
  @DisplayName("only the fragments that are not in memory are fetched")
  void olderFragmentsInMemoryAreNotFetched() {
    leaves((session, reader, counts) -> {
      reader.loadHOTPagesTogether(twoLeaves(reader, 2), 2);
      try (StorageEngineReader newest = session.beginStorageEngineReader(3)) {
        final PageReference[] two = twoLeaves(newest, 3);
        counts.take();
        assertEquals(2, newest.loadHOTPagesTogether(two, 2));
        // The newest fragment of each, and the one of revision 2, which so far was only part of a whole leaf.
        assertTrue(counts.take().get("HOTLeafPage") <= 4);
        assertNothingIsGuarded(newest);
        assertLeaves(newest, two);
      }
    });
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  @Verifies("FMT-605")
  @DisplayName("another reader brings the same leaves while the newest, or the older, fragments are read")
  void anotherReaderIsFasterWithTheLeaves(final int read) {
    leaves((session, reader, counts) -> {
      final PageReference[] two = twoLeaves(reader, 2);
      atRead(counts, read, _ -> {
        try (StorageEngineReader other = session.beginStorageEngineReader(2)) {
          assertEquals(2, other.loadHOTPagesTogether(twoLeaves(other, 2), 2));
        }
      });
      assertEquals(2, reader.loadHOTPagesTogether(two, 2));
      assertNothingIsGuarded(reader);
      assertLeaves(reader, two);
    });
  }

  @Test
  @Verifies("FMT-605")
  @DisplayName("a page that is no leaf ends the common read, and the read that needs the page gets it")
  void aPageOfAnotherKindAmongTheLeaves() {
    leaves((session, reader, counts) -> {
      final PageReference[] two = twoLeaves(reader, 2);
      atRead(counts, 1, PagesReadTogetherConformanceTest::replaceTheFirst);
      assertThrows(RuntimeException.class, () -> reader.loadHOTPagesTogether(two, 2));
      assertNothingIsGuarded(reader);
      assertLeaves(reader, two);
    });
  }

  @Test
  @Verifies("FMT-605")
  @DisplayName("an older fragment that is no leaf is left to the read that needs it")
  void aPageOfAnotherKindAmongTheOlderFragments() {
    leaves((session, reader, counts) -> {
      final PageReference[] two = twoLeaves(reader, 2);
      atRead(counts, 2, PagesReadTogetherConformanceTest::replaceTheFirst);
      assertEquals(2, reader.loadHOTPagesTogether(two, 2));
      assertNothingIsGuarded(reader);
      assertLeaves(reader, two);
    });
  }

  @Test
  @Verifies("FMT-605")
  @DisplayName("an older fragment that cannot be kept ends the common read, and the others go back")
  void anOlderFragmentThatCannotBeKept() {
    leaves((session, reader, counts) -> {
      final PageReference[] two = twoLeaves(reader, 2);
      final Page broken = mock(Page.class);
      doThrow(new SirixIOException("cannot be closed")).when(broken).close();
      final List<Page> others = new ArrayList<>();
      atRead(counts, 2, pages -> {
        pages[0].close();
        pages[0] = broken;
        others.addAll(List.of(pages).subList(1, pages.length));
      });
      assertThrows(SirixIOException.class, () -> reader.loadHOTPagesTogether(two, 2));
      assertFalse(others.isEmpty());
      for (final Page other : others) {
        assertTrue(other.isClosed(), "a page that was read with it goes back");
      }
      assertNothingIsGuarded(reader);
      assertLeaves(reader, two);
    });
  }

  @Test
  @Verifies("FMT-605")
  @DisplayName("a leaf with another number of older fragments than its reference names is refused by name")
  void aLeafWithAnotherNumberOfOlderFragments() {
    leaves((session, reader, counts) -> {
      final PageReference[] two = twoLeaves(reader, 2);
      final List<PageFragmentKey> oneMore = new ArrayList<>(two[0].getPageFragments());
      oneMore.add(oneMore.getFirst());
      two[0].setPageFragments(oneMore);
      assertThrows(SirixCorruptionException.class, () -> reader.loadHOTPagesTogether(two, 2));
      assertNothingIsGuarded(reader);
      assertLeaves(reader, twoLeaves(reader, 2));
    });
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 1})
  @Verifies("FMT-277")
  @DisplayName("a page of names with another number of older fragments than its reference names is refused when it is read")
  void aPageOfNamesWithAnotherNumberOfOlderFragments(final int difference) {
    names((session, reader, counts) -> {
      final PageReference leaf = requireNonNull(reader.getLeafPageReference(0, 0, IndexType.PATH_SUMMARY));
      final List<PageFragmentKey> others = new ArrayList<>(leaf.getPageFragments());
      if (difference < 0) {
        others.removeLast();
      } else {
        others.add(others.getFirst());
      }
      leaf.setPageFragments(others);
      reader.readPathSummaryWithNames();
      assertNothingIsGuarded(reader);
      assertThrows(SirixCorruptionException.class, () -> assertNames(reader));
    });
  }

  @Test
  @Verifies("FMT-277")
  @DisplayName("a page that hangs on its reference is not fetched")
  void aPageOnItsReferenceIsNotFetched() {
    names((session, reader, counts) -> {
      final PageReference leaf = requireNonNull(
          reader.getLeafPageReference(0, NamePage.JSON_OBJECT_KEY_REFERENCE_OFFSET, IndexType.NAME));
      leaf.setPage(new UberPage());
      counts.take();
      reader.readPathSummaryWithNames();
      assertFalse(counts.take().containsKey("KeyValueLeafPage"));
      leaf.setPage(null);
      assertNames(reader);
    });
  }

  @Test
  @Verifies("FMT-605")
  @DisplayName("a leaf that is read alone is counted once")
  void aLeafReadAloneIsCounted() {
    leaves((session, reader, counts) -> {
      final PageReference[] two = twoLeaves(reader, 2);
      final long before = reader.hotPagesReadAlone();
      reader.loadHOTPage(two[0]);
      assertEquals(before + 1, reader.hotPagesReadAlone());
      reader.loadHOTPage(two[0]);
      assertEquals(before + 1, reader.hotPagesReadAlone());
    });
  }

  @Test
  @DisplayName("a closed reader fetches nothing ahead")
  void aClosedReaderRefuses() {
    leaves((session, reader, counts) -> {
      final StorageEngineReader closed = session.beginStorageEngineReader(2);
      final PageReference[] two = twoLeaves(closed, 2);
      closed.close();
      counts.take();
      assertThrows(AssertionError.class, () -> closed.loadHOTPagesTogether(two, 2));
      assertThrows(AssertionError.class, closed::readPathSummaryWithNames);
      assertEquals(0, counts.take().size());
    });
  }

  @FunctionalInterface
  private interface Reading {
    void of(JsonResourceSession session, StorageEngineReader reader, PageReadCounts counts);
  }

  private static void atRead(final PageReadCounts counts, final int read, final Consumer<Page[]> between) {
    for (int skipped = 1; skipped < read; skipped++) {
      counts.interceptNextBatch(_ -> {
      });
    }
    counts.interceptNextBatch(between);
  }

  private static void replaceTheFirst(final Page[] pages) {
    pages[0].close();
    pages[0] = new UberPage();
  }

  private static long accesses(final Runnable read) {
    final long before = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
    read.run();
    return EngineWorkCounters.SCRATCH_READ_BORROWS.read() - before;
  }

  private static void assertNothingIsGuarded(final StorageEngineReader reader) {
    final BufferManager buffers = reader.getBufferManager();
    final List<KeyValueLeafPage> records = new ArrayList<>(buffers.getRecordPageCache().asMap().values());
    records.addAll(buffers.getRecordPageFragmentCache().asMap().values());
    for (final KeyValueLeafPage page : records) {
      if (page.getIndexType() == IndexType.PATH_SUMMARY || page.getIndexType() == IndexType.NAME) {
        assertEquals(0, page.getGuardCount(), page::toString);
      }
    }
    final List<HOTLeafPage> leaves = new ArrayList<>(buffers.getHOTLeafPageCache().asMap().values());
    leaves.addAll(buffers.getHOTLeafFragmentCache().asMap().values());
    for (final HOTLeafPage page : leaves) {
      assertEquals(0, page.getGuardCount(), page::toString);
    }
  }

  private static void assertNames(final StorageEngineReader reader) {
    final PathSummaryReader summary = PathSummaryReader.getInstance(reader, reader.getResourceSession());
    final List<String> names = new ArrayList<>();
    assertTrue(summary.moveToFirstChild());
    assertTrue(summary.moveToFirstChild());
    do {
      names.add(summary.getName().getLocalName());
    } while (summary.moveToRightSibling());
    names.sort(null);
    assertEquals(List.of("first", "name1", "name2"), names);
  }

  /** Three revisions, each with a name of its own. */
  private void names(final Reading reading) {
    final Path path = directory.resolve("names");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(resource());
      try (JsonResourceSession session = database.beginResourceSession("resource");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"first\":1}]"), JsonNodeTrx.Commit.NO);
        writer.commit();
        for (int commit = 1; commit < 3; commit++) {
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"name" + commit + "\":1}"),
              JsonNodeTrx.Commit.NO);
          writer.commit();
        }
      }
    }
    read(path, 3, reading);
  }

  /** Three revisions of a tree of parts, each of which changes a part of every leaf. */
  private void leaves(final Reading reading) {
    final Path path = directory.resolve("leaves");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(resource());
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        for (int revision = 1; revision <= 3; revision++) {
          try (JsonNodeTrx writer = session.beginNodeTrx();
              TemporalAggregateStorage storage = new TemporalAggregateStorage(writer.getStorageEngineWriter(), 0)) {
            for (int part = revision == 1
                ? 1
                : 10 * revision; part <= PARTS; part += revision == 1
                    ? 1
                    : 20) {
              storage.putPart(part, part(part, revision));
            }
            writer.commit();
          }
        }
      }
    }
    read(path, 2, reading);
  }

  private static byte[] part(final int part, final int revision) {
    final byte[] bytes = new byte[100];
    Arrays.fill(bytes, (byte) (part + 31 * revision));
    return bytes;
  }

  private static ResourceConfiguration resource() {
    return ResourceConfiguration.newBuilder("resource")
                                .storageType(StorageType.FILE_CHANNEL)
                                .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                .maxNumberOfRevisionsToRestore(4)
                                .build();
  }

  private static void read(final Path path, final int revision, final Reading reading) {
    Databases.clearGlobalCaches();
    final FrameSlotAllocator allocator = assertInstanceOf(FrameSlotAllocator.class, Allocators.getInstance());
    final long framesBefore = allocator.getActiveMemoryBytes();
    try (PageReadCounts counts = PageReadCounts.install();
        Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("resource");
        StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      reading.of(session, reader, counts);
    }
    Databases.clearGlobalCaches();
    assertEquals(framesBefore, allocator.getActiveMemoryBytes(), "frames in use when nothing is open");
  }

  /** References of their own to the second and third leaf, which have a fragment in each revision. */
  private static PageReference[] twoLeaves(final StorageEngineReader reader, final int fragments) {
    final HOTIndirectPage root = assertInstanceOf(HOTIndirectPage.class, reader.loadHOTPage(requireNonNull(
        reader.getTemporalAggregateIndexPage(reader.getActualRevisionRootPage()).getIndexReference(0))));
    final PageReference[] references = new PageReference[2];
    for (int i = 0; i < references.length; i++) {
      references[i] = new PageReference(root.getChildReference(i + 1));
      references[i].setPage(null);
      assertEquals(fragments, 1 + references[i].getPageFragments().size());
    }
    return references;
  }

  private static void assertLeaves(final StorageEngineReader reader, final PageReference[] references) {
    final int revision = reader.getRevisionNumber();
    for (final PageReference reference : references) {
      final HOTLeafPage leaf = assertInstanceOf(HOTLeafPage.class, reader.loadHOTPage(reference));
      assertTrue(leaf.getEntryCount() > 0);
      for (int entry = 0; entry < leaf.getEntryCount(); entry++) {
        final byte[] key = leaf.getKey(entry);
        final int part = key[1] == 1
            ? key[2] & 0xFF
            : (key[2] & 0xFF) << 8 | key[3] & 0xFF;
        int last = 1;
        for (int changed = 2; changed <= revision; changed++) {
          if (part >= 10 * changed && (part - 10 * changed) % 20 == 0) {
            last = changed;
          }
        }
        assertArrayEquals(part(part, last), leaf.copyStoredValue(entry), "part " + part);
      }
    }
  }
}
