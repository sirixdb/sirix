/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.RevisionEpochTracker;
import io.sirix.access.trx.RevisionEpochTracker.Ticket;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.BufferManager;
import io.sirix.cache.EmptyCache;
import io.sirix.cache.IndexLogKey;
import io.sirix.cache.ShardedPageCache;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixIOException;
import io.sirix.format.ParentPageStores;
import io.sirix.format.ParentPageStores.Transactions;
import io.sirix.format.StoreFrames;
import io.sirix.format.StoreFrames.Frame;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.io.AbstractReader;
import io.sirix.io.Reader;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.ForcedForms;
import io.sirix.page.FragmentForms;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.UberPage;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.page.pax.RegionTable;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.FutureTask;
import java.util.function.ToIntFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A scan reads the columns of a page without its records. The columns of a chain are checked like
 * its records: the head against its reference, each older fragment against the list of the head.
 */
@Verifies("FMT-249")
final class OlderFragmentChecksumsColumnReadTest {

  private static final int OBJECTS = 40;
  private static final int STRINGS = RegionTable.maskOf(RegionTable.KIND_STRING);

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /** Every fragment of a chain: a changed byte, another fragment of the same page, another page. */
  @ParameterizedTest
  @CsvSource({"DIFFERENTIAL, SLOTTED", "INCREMENTAL, SLOTTED", "SLIDING_SNAPSHOT, SLOTTED",
      "DIFFERENTIAL, ROWS_ON_LATER_SLOTS", "INCREMENTAL, ROWS_ON_SLOTS", "SLIDING_SNAPSHOT, ROWS_ON_SLOTS"})
  void columnsOfADamagedOrExchangedFragmentAreRefused(final VersioningType versioning, final FragmentForms forms) {
    final Path path = directory.resolve("store");
    try (final ForcedForms _ = forms.force()) {
      ParentPageStores.create(path, versioning, 4, OBJECTS, true);
      // With rows as long as the end of the chain is a slotted page with most of the records.
      ParentPageStores.run(path, OBJECTS, switch (forms) {
        case SLOTTED -> 7;
        case ROWS_ON_LATER_SLOTS -> 6;
        default -> 3;
      }, Transactions.ONE_PER_COMMIT, 0, 0);
    }
    final PageReference head = longestChain(path, 4);
    final StoreFrames frames = new StoreFrames(path.resolve("resources").resolve(ParentPageStores.RESOURCE));
    final List<Frame> pages = new ArrayList<>();
    for (final PageKind kind : forms.kinds()) {
      pages.addAll(frames.ofKind(kind.getID()));
    }
    final List<Frame> chain = new ArrayList<>();
    chain.add(frameAt(pages, head.getKey()));
    for (final PageFragmentKey older : head.getPageFragments()) {
      chain.add(frameAt(pages, older.key()));
    }
    assertEquals(chain.size(), columns(forms, path, head));

    int exchanged = 0;
    for (final Frame fragment : chain) {
      final byte[] image = frames.image(fragment);
      for (final int at : new int[] {0, image.length / 3, image.length / 2, image.length - 1}) {
        frames.damage(fragment.image() + at, (byte) (image[at] ^ 4));
        assertThrows(SirixCorruptionException.class, () -> columns(forms, path, head), "byte " + at);
      }
      for (final Frame other : pages) {
        if (other.length() <= fragment.length() && !Arrays.equals(image, frames.image(other))) {
          frames.damage(fragment.offset(), framed(frames.image(other)));
          assertThrows(SirixCorruptionException.class, () -> columns(forms, path, head), "the page at " + other.offset());
          exchanged++;
        }
      }
    }
    assertTrue(exchanged >= chain.size(), "no page fits into the place of another");
    frames.restore();
    assertEquals(chain.size(), columns(forms, path, head));
  }

  /**
   * Who can only read columns gets none if the oldest fragment is one of rows, which is read behind the head that has its checksum.
   */
  @ParameterizedTest
  @CsvSource({"INCREMENTAL", "SLIDING_SNAPSHOT"})
  void aReadOfColumnsAloneRefusesADamagedFragmentOfRows(final VersioningType versioning) {
    final Path path = directory.resolve("store");
    try (final ForcedForms _ = FragmentForms.SLOTS_ON_ROWS.force()) {
      ParentPageStores.create(path, versioning, 6, OBJECTS, true);
      ParentPageStores.run(path, OBJECTS, 4, Transactions.ONE_PER_COMMIT, 0, 0);
    }
    final PageReference head = longestChain(path, 6);
    assertTrue(head.getPageFragments().size() >= 2);
    final ToIntFunction<NodeStorageEngineReader> columnsAlone = reader -> {
      assertNull(reader.getRecordPageFragmentRegions(key(reader), STRINGS));
      return 0;
    };
    read(path, head, columnsAlone);

    final StoreFrames frames = new StoreFrames(path.resolve("resources").resolve(ParentPageStores.RESOURCE));
    final Frame first = frameAt(frames.ofKind(PageKind.KEYVALUELEAFPAGE.getID()), head.getKey());
    final Frame oldest =
        frameAt(frames.ofKind(PageKind.ROW_PAGE.getID()), head.getPageFragments().getLast().key());
    for (final Frame fragment : List.of(first, oldest)) {
      final byte[] image = frames.image(fragment);
      final int at = image.length / 2;
      frames.damage(fragment.image() + at, (byte) (image[at] ^ 4));
      assertThrows(SirixCorruptionException.class, () -> read(path, head, columnsAlone));
      frames.restore();
    }
    read(path, head, columnsAlone);
  }

  /** A chain that begins with another page than the one that is asked for has the columns of other records. */
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = {"DIFFERENTIAL", "INCREMENTAL", "SLIDING_SNAPSHOT"})
  void columnsOfAnotherPageAreRefused(final VersioningType versioning) {
    final Path path = directory.resolve("store");
    final int objects = 20 * OBJECTS;
    try (final ForcedForms _ = FragmentForms.SLOTTED.force()) {
      ParentPageStores.create(path, versioning, 4, objects, true);
      ParentPageStores.run(path, objects, 7, Transactions.ONE_PER_COMMIT, 0, 0);
    }
    final PageReference head = longestChain(path, 4);
    read(path, head, reader -> {
      final PageReference next = reader.getLeafPageReference(1, 0, IndexType.DOCUMENT);
      next.setKey(head.getKey());
      next.copyHashFrom(head);
      next.setPageFragments(new ArrayList<>(head.getPageFragments()));
      final IndexLogKey nextPage = new IndexLogKey(IndexType.DOCUMENT, 1, 0, reader.getRevisionNumber());
      final SirixIOException refusal =
          assertThrows(SirixIOException.class, () -> reader.getRecordPageFragmentRegions(nextPage, STRINGS));
      assertTrue(refusal.getMessage().contains("Expected record page 1 "), refusal.getMessage());
      assertTrue(refusal.getMessage().contains("found record page 0 "), refusal.getMessage());
      return 0;
    });
  }

  /**
   * The number of checksums is compared also where nothing is verified and a part of the page is
   * read.
   */
  @ParameterizedTest
  @CsvSource({"INCREMENTAL, true, SLOTTED", "SLIDING_SNAPSHOT, true, SLOTTED", "INCREMENTAL, false, SLOTTED",
      "SLIDING_SNAPSHOT, false, SLOTTED", "INCREMENTAL, true, ROWS_ON_SLOTS", "SLIDING_SNAPSHOT, true, ROWS_ON_SLOTS",
      "INCREMENTAL, false, ROWS_ON_SLOTS", "SLIDING_SNAPSHOT, false, ROWS_ON_SLOTS"})
  void columnsOfAHeadWithAListOfAnotherLengthAreRefusedByName(final VersioningType versioning, final boolean verify,
      final FragmentForms forms) {
    final Path path = directory.resolve("store");
    try (final ForcedForms _ = forms.force()) {
      ParentPageStores.create(path, versioning, 6, OBJECTS, verify);
      ParentPageStores.run(path, OBJECTS, 4, Transactions.ONE_PER_COMMIT, 0, 0);
    }
    final PageReference head = longestChain(path, 6);
    final List<PageFragmentKey> older = head.getPageFragments();
    final int count = older.size();
    assertTrue(count >= 2);
    assertEquals(1 + count, columns(forms, path, head));

    for (int kept = 1; kept < count; kept++) {
      final PageReference shorter = withOlder(head, older.subList(0, kept));
      assertNamed("too long: " + count + " checksums for " + kept, () -> columns(forms, path, shorter));
    }
    final List<PageFragmentKey> more = new ArrayList<>(older);
    more.add(older.getLast());
    assertNamed("too short: " + count + " checksums for " + (count + 1), () -> columns(forms, path, withOlder(head, more)));
    if (forms == FragmentForms.SLOTTED) {
      assertNamed("too long: " + count + " checksums for 0",
          () -> columnsOfOnePage(path, withOlder(head, List.of())));
    }
  }

  /**
   * A page of a store with whole pages has no list, so a reference with older fragments is damaged.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aWholePageIsNotTheHeadOfAChain(final boolean verify) {
    final Path path = directory.resolve("store");
    ParentPageStores.create(path, VersioningType.FULL, 3, OBJECTS, verify);
    ParentPageStores.run(path, OBJECTS, 3, Transactions.ONE_PER_COMMIT, 0, 0);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession(ParentPageStores.RESOURCE);
        JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      final NodeStorageEngineReader reader = (NodeStorageEngineReader) transaction.getStorageEngineReader();
      final PageReference stored = reader.getLeafPageReference(0, 0, IndexType.DOCUMENT);
      assertTrue(stored.getPageFragments().isEmpty());
      final PageReference chain = withOlder(stored, List.of(new PageFragmentKeyImpl(1, stored.getKey())));
      Databases.clearGlobalCaches();
      assertNamed("missing: 0 checksums for 1", () -> reader.getPageFragments(chain));
    }
  }

  /** The same for a leaf of an index. The leaf that was read for nothing gives its memory back. */
  @Test
  void aWholeIndexLeafIsNotTheHeadOfAChain() {
    final Reader disk = mock(Reader.class);
    final BufferManager buffers = mock(BufferManager.class);
    when(buffers.getHOTLeafPageCache()).thenReturn(new EmptyCache<>());
    when(buffers.getHOTLeafFragmentCache()).thenReturn(new EmptyCache<>());
    final HOTLeafPage leaf = new HOTLeafPage(7, 2, IndexType.CAS);
    when(disk.read(any(PageReference.class), any(ResourceConfiguration.class))).thenReturn(leaf);
    try (NodeStorageEngineReader reader = reader(VersioningType.FULL, disk, buffers)) {
      final PageReference chain =
          withOlder(new PageReference().setKey(8_192), List.of(new PageFragmentKeyImpl(1, 4_096)));

      assertNamed("missing: 0 checksums for 1", () -> reader.loadHOTPageAndGuard(chain));
    }
    assertTrue(leaf.isClosed());
  }

  /**
   * A record page that a reference names as whole has no list. For one record and for all of them the
   * page is refused, and the page that was read for nothing gives its memory back.
   */
  @ParameterizedTest
  @CsvSource({"FULL, true", "FULL, false", "SLIDING_SNAPSHOT, true", "SLIDING_SNAPSHOT, false"})
  void theHeadOfAChainIsNotAWholePage(final VersioningType versioning, final boolean oneRecord) {
    final BufferManager buffers = mock(BufferManager.class);
    when(buffers.getRecordPageCache()).thenReturn(new ShardedPageCache<>(1 << 20));
    final ResourceConfiguration configuration =
        ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build();
    final KeyValueLeafPage head = new KeyValueLeafPage(2, IndexType.DOCUMENT, configuration, 1, null, null, false);
    head.setOlderFragmentChecksums(new long[] {5, 7});
    final Reader disk = mock(Reader.class);
    when(disk.read(any(PageReference.class), any(ResourceConfiguration.class))).thenReturn(head);
    when(disk.readRecordPageLazily(any(PageReference.class), any(ResourceConfiguration.class))).thenReturn(head);
    final NodeStorageEngineReader reader = spy(reader(versioning, disk, buffers));
    doReturn(null).when(reader).getValuePage(any());
    doReturn(new PageReference().setKey(8_192)).when(reader).getLeafPageReference(2, 0, IndexType.DOCUMENT);

    assertNamed("too long: 2 checksums for 0",
        () -> reader.getRecordPage(new IndexLogKey(IndexType.DOCUMENT, 2, 0, 1), oneRecord));

    assertTrue(head.isClosed());
  }

  /** The columns of a page lie in native memory, so a head that is refused gives them back. */
  @Test
  void aRefusedHeadReleasesItsColumns() {
    final BufferManager buffers = mock(BufferManager.class);
    when(buffers.getRecordPageCache()).thenReturn(new EmptyCache<>());
    final RegionTable columns = mock(RegionTable.class);
    final Reader disk = mock(Reader.class);
    when(disk.readRegionsOnly(any(PageReference.class), any(ResourceConfiguration.class), anyInt(),
        anyInt(), any())).thenReturn(new RegionsOnlyPage(2, 1, 0, 0L, columns));
    final PageReference chain =
        withOlder(new PageReference().setKey(8_192), List.of(new PageFragmentKeyImpl(1, 4_096)));
    final NodeStorageEngineReader reader = spy(reader(VersioningType.SLIDING_SNAPSHOT, disk, buffers));
    doReturn(chain).when(reader).getLeafPageReference(2, 0, IndexType.DOCUMENT);

    assertNamed("missing: 0 checksums for 1",
        () -> reader.getRecordPageFragmentRegions(new IndexLogKey(IndexType.DOCUMENT, 2, 0, 1), STRINGS));

    verify(columns).close();
  }

  /**
   * Where nothing is verified, a scan reads the front of a page and its column table, and not its
   * records. A long list in front of the page does not change that. The workers of a scan are new
   * threads.
   */
  @Test
  void aLongListDoesNotMakeAScanReadTheRecords() throws Exception {
    final Path path = directory.resolve("store");
    try (final ForcedForms _ = FragmentForms.SLOTTED.force()) {
      ParentPageStores.create(path, VersioningType.SLIDING_SNAPSHOT, 32, OBJECTS, false);
      ParentPageStores.run(path, OBJECTS, 34, Transactions.ONE, 0, 0);
    }
    final PageReference head = longestChain(path, 32);
    assertEquals(31, head.getPageFragments().size());

    final long bounded = AbstractReader.regionChunkHits();
    final long whole = AbstractReader.regionChunkFallbacks();
    final FutureTask<Integer> scan = new FutureTask<>(() -> columns(FragmentForms.SLOTTED, path, head));
    final Thread worker = new Thread(scan, "scan");
    worker.start();
    assertEquals(32, scan.get());
    worker.join();

    assertEquals(0, AbstractReader.regionChunkFallbacks() - whole, "pages read as a whole");
    assertEquals(32, AbstractReader.regionChunkHits() - bounded);
  }

  static NodeStorageEngineReader reader(final VersioningType versioning, final Reader disk,
      final BufferManager buffers) {
    final InternalResourceSession<?, ?> session = mock(InternalResourceSession.class);
    final RevisionEpochTracker tracker = mock(RevisionEpochTracker.class);
    final Ticket ticket = mock(Ticket.class);
    when(tracker.register(anyInt())).thenReturn(ticket);
    when(session.getRevisionEpochTracker()).thenReturn(tracker);
    when(session.getResourceConfig()).thenReturn(
        ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
    final RevisionRootPageReader roots = mock(RevisionRootPageReader.class);
    when(roots.loadRevisionRootPage(any(), anyInt())).thenReturn(new RevisionRootPage());
    return new NodeStorageEngineReader(1, session, new UberPage(), 1, disk, buffers, roots, null);
  }

  /**
   * The stored reference of document page 0 with the most older fragments that a scan reads as a
   * chain.
   */
  private static PageReference longestChain(final Path path, final int window) {
    Databases.clearGlobalCaches();
    PageReference longest = null;
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession(ParentPageStores.RESOURCE)) {
      for (int revision = 2; revision <= session.getMostRecentRevisionNumber(); revision++) {
        try (JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx(revision)) {
          final PageReference head =
              ((NodeStorageEngineReader) transaction.getStorageEngineReader()).getLeafPageReference(0, 0,
                  IndexType.DOCUMENT);
          final int older = head.getPageFragments().size();
          if (older > 0 && older < window && (longest == null || older >= longest.getPageFragments().size())) {
            longest = withOlder(head, head.getPageFragments());
          }
        }
      }
    }
    assertNotNull(longest, "no chain");
    return longest;
  }

  /** Read the string column of the chain at {@code head} from the file. @return its fragments */
  private static int columns(final FragmentForms forms, final Path path, final PageReference head) {
    return read(path, head, reader -> {
      final RegionsOnlyPage[] fragments =
          reader.getRecordPageFragmentRegions(key(reader), STRINGS, forms != FragmentForms.SLOTTED);
      assertNotNull(fragments, "the columns are not served");
      for (final RegionsOnlyPage fragment : fragments) {
        fragment.close();
      }
      return fragments.length;
    });
  }

  private static int columnsOfOnePage(final Path path, final PageReference head) {
    return read(path, head, reader -> {
      final RegionsOnlyPage page = reader.getRecordPageRegionsOnly(key(reader), STRINGS, 0);
      assertNotNull(page, "the columns are not served");
      page.close();
      return 1;
    });
  }

  /**
   * Read through a storage reader alone: a node transaction reads the records of document page 0 when
   * it opens.
   */
  private static int read(final Path path, final PageReference head,
      final ToIntFunction<NodeStorageEngineReader> read) {
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession(ParentPageStores.RESOURCE)) {
      for (int revision = session.getMostRecentRevisionNumber();; revision--) {
        try (StorageEngineReader opened = session.beginStorageEngineReader(revision)) {
          final NodeStorageEngineReader reader = (NodeStorageEngineReader) opened;
          final PageReference stored = reader.getLeafPageReference(0, 0, IndexType.DOCUMENT);
          if (stored.getKey() == head.getKey()) {
            // The caches are empty, so this is the reference of a page that only this reader has.
            stored.setPageFragments(new ArrayList<>(head.getPageFragments()));
            assertEquals(head.getPageFragments(),
                reader.getLeafPageReference(0, 0, IndexType.DOCUMENT).getPageFragments());
            return read.applyAsInt(reader);
          }
        }
      }
    }
  }

  private static IndexLogKey key(final NodeStorageEngineReader reader) {
    return new IndexLogKey(IndexType.DOCUMENT, 0, 0, reader.getRevisionNumber());
  }

  private static PageReference withOlder(final PageReference head, final List<PageFragmentKey> older) {
    final PageReference copy = new PageReference().setKey(head.getKey());
    copy.copyHashFrom(head);
    copy.setPageFragments(new ArrayList<>(older));
    return copy;
  }

  private static void assertNamed(final String reason, final Executable read) {
    final SirixCorruptionException refusal = assertThrows(SirixCorruptionException.class, read);
    assertTrue(refusal.getMessage().contains("checksums of its older fragments is " + reason), refusal.getMessage());
  }

  private static Frame frameAt(final List<Frame> pages, final long key) {
    return pages.stream().filter(page -> page.offset() == key).findFirst().orElseThrow();
  }

  /** A page with its own length in front, as it stands in the file. */
  private static byte[] framed(final byte[] image) {
    final byte[] frame = new byte[Integer.BYTES + image.length];
    for (int i = 0; i < Integer.BYTES; i++) {
      frame[i] = (byte) (image.length >>> Byte.SIZE * i);
    }
    System.arraycopy(image, 0, frame, Integer.BYTES, image.length);
    return frame;
  }
}
