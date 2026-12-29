/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.OverflowPage;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.KeyValuePage;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.SplittableRandom;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-241 and FMT-243 in a store: under every versioning strategy, each revision's node-history
 * index says what a plain map of lists says that was written beside it, in the writer, in an open
 * resource and after a cold reopen, across updates, deletions, reverts, a rollback and entries that
 * live in overflow pages.
 */
@Verifies("FMT-241")
@Verifies("FMT-243")
@Isolated
final class NodeHistoryRunsStoreConformanceTest {

  private static final String RESOURCE = "resource";

  private static final long OBJECT = 1;

  /** Three index pages, the last one partly filled. */
  private static final int MEMBERS = 2_300;

  private static final int REVISIONS = 24;

  /** Not a list and not absent: the writer removed the index entry. */
  private static final int[] REMOVED_ENTRY = {};

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  private static int[] append(final int[] list, final int revision) {
    final int[] longer = Arrays.copyOf(list, list.length + 1);
    longer[list.length] = revision;
    return longer;
  }

  /** The store and, beside it, what every published revision must say. */
  private final class Script {
    private final JsonNodeTrx writer;
    private final List<Map<Long, int[]>> published;
    private Map<Long, int[]> histories = new HashMap<>();
    private int revision = 1;

    private Script(final JsonNodeTrx writer, final List<Map<Long, int[]>> published) {
      this.writer = writer;
      this.published = published;
    }

    private void insert(final int members) {
      for (int i = 0; i < members; i++) {
        assertTrue(writer.moveTo(OBJECT));
        writer.insertObjectRecordAsFirstChild("m" + revision + "_" + i, new StringValue("0"));
        histories.put(writer.getNodeKey(), new int[] {revision});
      }
    }

    private void touch(final long from, final long to, final long step) {
      for (long key = from; key < to; key += step) {
        if (writer.moveTo(key)) {
          writer.setStringValue("r" + revision);
          final int[] list = histories.get(key);
          if (list[list.length - 1] != revision) {
            histories.put(key, append(list, revision));
          }
        }
      }
    }

    private void remove(final long key) {
      assertTrue(writer.moveTo(key));
      writer.remove();
      histories.put(key, append(histories.get(key), revision));
    }

    private void store(final long key, final int[] list) {
      writer.getStorageEngineWriter()
            .persistRecord(new RevisionReferencesNode(key, list), IndexType.RECORD_TO_REVISIONS, 0);
      histories.put(key, list);
    }

    private void removeEntry(final long key) {
      writer.getStorageEngineWriter().removeRecord(key, IndexType.RECORD_TO_REVISIONS, 0);
      histories.put(key, REMOVED_ENTRY);
    }

    private void commit() {
      assertHistories(histories, writer.getStorageEngineWriter(), "the writer in revision " + revision);
      writer.commit();
      assertEquals(revision, published.size());
      published.add(new HashMap<>(histories));
      revision++;
    }

    private void rollback() {
      writer.rollback();
      histories = new HashMap<>(published.getLast());
    }

    private void revertTo(final int target) {
      writer.revertTo(target);
      histories = new HashMap<>(published.get(target));
    }
  }

  private static void assertHistories(final Map<Long, int[]> expected, final StorageEngineReader reader,
      final String where) {
    for (long key = 1; key < 4 * Constants.NDP_NODE_COUNT; key++) {
      final DataRecord said = reader.getRecord(key, IndexType.RECORD_TO_REVISIONS, 0);
      final int[] list = expected.get(key);
      if (list == null || list == REMOVED_ENTRY) {
        assertNull(said, where + ", key " + key);
      } else {
        assertArrayEquals(list,
            assertInstanceOf(RevisionReferencesNode.class, said, where + ", key " + key).getRevisions(),
            where + ", key " + key);
        assertEquals(key, said.getNodeKey());
        assertEquals(NodeKind.REVISION_REFERENCES_NODE, said.getKind());
      }
    }
  }

  /**
   * 500 gaps of up to 21 bits that follow no rule: no packed form of them fits the 1,023 bytes of a
   * slot.
   */
  private static int[] listForAnOverflowPage(final int seed) {
    final SplittableRandom gaps = new SplittableRandom(seed);
    final int[] list = new int[500];
    list[0] = seed;
    for (int i = 1; i < list.length; i++) {
      list[i] = list[i - 1] + 1 + gaps.nextInt(1 << 21);
    }
    return list;
  }

  /** The history pages that keep an entry in an overflow page. */
  private static List<Integer> pagesWithOverflow(final StorageEngineReader reader, final int revision) {
    final List<Integer> pages = new ArrayList<>();
    for (int page = 0; page < 4; page++) {
      final var found = reader.getRecordPage(new IndexLogKey(IndexType.RECORD_TO_REVISIONS, page, 0, revision));
      if (found != null && found.page() instanceof final KeyValueLeafPage history
          && !history.getReferencesMap().isEmpty()) {
        pages.add(page);
      }
    }
    return pages;
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyRevisionSaysWhatWasWritten(final VersioningType versioning) {
    final Path path = directory.resolve(versioning.name());
    final List<Map<Long, int[]>> published = new ArrayList<>();
    published.add(new HashMap<>());
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                              .storageType(StorageType.FILE_CHANNEL)
                                                              .versioningApproach(versioning)
                                                              .storeNodeHistory(true)
                                                              .build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        final Script script = new Script(writer, published);
        writer.insertObjectAsFirstChild();
        script.histories.put(OBJECT, new int[] {1});
        script.insert(MEMBERS);
        script.commit(); // 1
        // One member changes in every revision: its list passes the short limit of ten.
        while (script.revision < REVISIONS) {
          final int revision = script.revision;
          script.touch(700, 701, 1);
          switch (revision % 6) {
            case 0 -> script.touch(1_000, 1_100, 1); // across a page border
            case 1 -> script.touch(3 + revision, 2_200, 7);
            case 2 -> script.remove(40L + revision);
            case 3 -> script.insert(5);
            case 4 -> {
              script.store(800L + revision, listForAnOverflowPage(revision));
              script.store(2_000L + revision, listForAnOverflowPage(revision + 1));
            }
            default -> script.removeEntry(1_500L + revision);
          }
          if (revision == 9) {
            script.rollback();
            script.touch(700, 760, 1);
          }
          if (revision == 13) {
            script.rollback();
            script.revertTo(6);
            script.touch(1_020, 1_030, 1);
          }
          script.commit();
        }
        // An entry in an overflow page becomes a short one again, and a removed one comes back.
        script.store(2_004, new int[] {4, REVISIONS});
        script.store(1_505, new int[] {1, 5, REVISIONS});
        script.commit();

        for (int revision = 1; revision <= REVISIONS; revision++) {
          assertRevision(published, session, revision, "open");
        }
      }
    }
    assertTrue(published.get(12).get(700L).length > 10, "fixture: a list beyond the short limit");
    assertFalse(published.get(REVISIONS).isEmpty());

    for (int revision = REVISIONS; revision >= 1; revision--) {
      Databases.clearGlobalCaches();
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
          assertEquals(revision < 4
              ? List.of()
              : List.of(0, 1), pagesWithOverflow(reader, revision), "fixture: pages with an entry in an overflow page");
        }
        assertRevision(published, session, revision, "reopened");
      }
    }
  }

  /**
   * FMT-244: members join a group at different times and change together from then on, single ones
   * miss a change or have one of their own, among deletions, a rollback and a revert.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-244")
  void nodesThatChangeTogetherKeepTheirOwnHistories(final VersioningType versioning) {
    final int members = 600;
    final int group = 3;
    final int revisions = 90;
    final Path path = directory.resolve("group-" + versioning.name());
    final List<Map<Long, int[]>> published = new ArrayList<>();
    published.add(new HashMap<>());
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                              .storageType(StorageType.FILE_CHANNEL)
                                                              .versioningApproach(versioning)
                                                              .storeNodeHistory(true)
                                                              .build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        final Script script = new Script(writer, published);
        writer.insertObjectAsFirstChild();
        script.histories.put(OBJECT, new int[] {1});
        script.insert(members);
        final long first = script.histories.keySet().stream().filter(key -> key != OBJECT).min(Long::compare).get();
        final long last = script.histories.keySet().stream().max(Long::compare).get();
        script.commit();
        final Random random = new Random(7);
        while (script.revision < revisions) {
          final int revision = script.revision;
          if (random.nextInt(3) > 0) {
            final long missing = first + random.nextInt(members);
            for (long key = first; key <= last; key += group) {
              if (key * 37 % 30 <= revision && key != missing) {
                script.touch(key, key + 1, 1);
              }
            }
          } else {
            script.touch(first + random.nextInt(members), last, members);
          }
          if (revision % 20 == 0) {
            script.remove(first + 7L * revision);
          }
          if (revision == 40) {
            script.rollback();
            script.touch(first, first + 1, 1);
          }
          if (revision == 60) {
            script.rollback();
            script.revertTo(50);
            script.touch(first, first + 3, 1);
          }
          script.commit();
        }
        try (final StorageEngineReader reader = session.beginStorageEngineReader(revisions - 1)) {
          final KeyValueLeafPage page = (KeyValueLeafPage) reader.getRecordPage(
              new IndexLogKey(IndexType.RECORD_TO_REVISIONS, 0, 0, revisions - 1)).page();
          assertTrue(page.getSlotMemoryByteSize() < 5_000,
              "fixture: 200 lists of some 40 revisions are joined, the page has " + page.getSlotMemoryByteSize());
        }
        if (versioning == VersioningType.FULL) {
          // The one strategy whose page under modification holds the entries that nobody changed.
          script.touch(first, first + 1, 1);
          assertCommonListsAreKept(script);
          script.rollback();
        }
        for (int revision = 1; revision < revisions; revision++) {
          assertRevision(published, session, revision, "open");
        }
      }
    }
    for (int revision = revisions - 1; revision >= 1; revision -= 7) {
      Databases.clearGlobalCaches();
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertRevision(published, session, revision, "reopened");
      }
    }
  }

  /**
   * The lookups of the transaction leave the decoded common lists in the page under modification,
   * once.
   */
  private static void assertCommonListsAreKept(final Script script) {
    final StorageEngineWriter engine = script.writer.getStorageEngineWriter();
    final KeyValueLeafPage page = engine.getModifiedPageForRead(0, IndexType.RECORD_TO_REVISIONS, 0);
    assertNotNull(page, "fixture: the first history page is under modification");
    final long before = page.nonFrameRetainedBytes();
    assertHistories(script.histories, engine, "the writer in a page under modification");
    final long kept = page.nonFrameRetainedBytes();
    assertTrue(kept > before, "a decoded common list stays with the page: " + before + " bytes, then " + kept);
    assertHistories(script.histories, engine, "the writer again");
    assertEquals(kept, page.nonFrameRetainedBytes(), "nothing is added for lists the page has");
  }

  /**
   * A large insert writes history pages out before its commit. The writer reads them back out of the
   * file, changes some of them again, and both the writer and later readers see every entry.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void pagesWrittenOutBeforeTheCommitAreReadAndChangedAgain(final VersioningType versioning) {
    final Path path = directory.resolve("epochs-" + versioning.name());
    final List<Map<Long, int[]>> published = new ArrayList<>();
    published.add(new HashMap<>());
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                              .storageType(StorageType.FILE_CHANNEL)
                                                              .versioningApproach(versioning)
                                                              .storeNodeHistory(true)
                                                              .build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx(512, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        final Script script = new Script(writer, published);
        writer.insertObjectAsFirstChild();
        script.histories.put(OBJECT, new int[] {1});
        script.insert(4 * Constants.NDP_NODE_COUNT - 100);
        assertTrue(StorageEpochTestSupport.rotatedEpochs(writer) >= 4, "fixture: pages were written out");
        assertHistories(script.histories, writer.getStorageEngineWriter(), "the writer during the insert");
        script.store(1_100, listForAnOverflowPage(3));
        script.store(2_100, new int[] {0, 1});
        script.commit(); // 1
        script.touch(1_020, 1_030, 1);
        script.commit(); // 2
        for (int revision = 1; revision <= 2; revision++) {
          assertRevision(published, session, revision, "open");
        }
      }
    }
    for (int revision = 1; revision <= 2; revision++) {
      Databases.clearGlobalCaches();
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertRevision(published, session, revision, "reopened");
      }
    }
  }

  /**
   * An overflow page holds a history in the plain or the packed form. Any other content is refused
   * with the node's key, also the joined form, which only a page in memory has (FMT-244), and a
   * length that its bytes do not hold.
   */
  @Test
  @Verifies("FMT-244")
  void anOverflowPageWithoutAStoredFormIsRefused() {
    final Path path = directory.resolve("refused");
    final long key = 800;
    final int[] list = listForAnOverflowPage(1);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                              .storageType(StorageType.FILE_CHANNEL)
                                                              .versioningApproach(VersioningType.FULL)
                                                              .storeNodeHistory(true)
                                                              .build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        final Script script = new Script(writer, new ArrayList<>(List.of(new HashMap<>())));
        writer.insertObjectAsFirstChild();
        script.histories.put(OBJECT, new int[] {1});
        script.insert(1_000);
        script.store(key, list);
        script.commit();
        try (final StorageEngineReader reader = session.beginStorageEngineReader(1)) {
          final KeyValueLeafPage page =
              (KeyValueLeafPage) reader.getRecordPage(new IndexLogKey(IndexType.RECORD_TO_REVISIONS, 0, 0, 1)).page();
          final PageReference overflow = page.getPageReference(key);
          final byte kind = NodeKind.REVISION_REFERENCES_NODE.getId();
          for (final byte[] bytes : List.of(new byte[] {kind}, // cut off behind its kind
              new byte[] {kind, 2, 0, 0, 0, 4, 0, 1, 1, 1}, // joined
              new byte[] {kind, 3, 0, 0, 0, 1, 1}, // unknown
              lengthed(kind, 0, Integer.MAX_VALUE, 8), lengthed(kind, 0, -1, 8), lengthed(kind, 0, 0, 8),
              lengthed(kind, 0, 3, 11), lengthed(kind, 1, 0, 8), lengthed(kind, 1, Integer.MAX_VALUE, 8),
              lengthed(kind, 1, -1, 8), lengthed(kind, 1, 9, 8))) {
            overflow.setPage(new OverflowPage(bytes));
            final IllegalStateException refused = assertThrows(IllegalStateException.class,
                () -> reader.getValue(page, key), () -> "bytes " + Arrays.toString(bytes));
            assertTrue(refused.getMessage().contains("node " + key), refused.getMessage());
          }
          // The bytes of a plain list that its length counts exactly.
          overflow.setPage(new OverflowPage(lengthed(kind, 0, 2, 8)));
          assertEquals(2,
              assertInstanceOf(RevisionReferencesNode.class, reader.getValue(page, key)).getRevisions().length);
          overflow.setPage(null);
          assertArrayEquals(list,
              assertInstanceOf(RevisionReferencesNode.class, reader.getValue(page, key)).getRevisions());
        }
      }
    }
  }

  /** A record of a history: its kind, a form, a length and so many zeros behind them. */
  private static byte[] lengthed(final byte kind, final int form, final int length, final int behind) {
    return ByteBuffer.allocate(6 + behind)
                     .order(ByteOrder.LITTLE_ENDIAN)
                     .put(kind)
                     .put((byte) form)
                     .putInt(length)
                     .array();
  }

  /** A caller that holds the page reads the same entries out of it. */
  private static void assertPageSaysTheSame(final Map<Long, int[]> expected, final StorageEngineReader reader,
      final int revision) {
    final KeyValuePage<?> page =
        (KeyValuePage<?>) reader.getRecordPage(new IndexLogKey(IndexType.RECORD_TO_REVISIONS, 0, 0, revision)).page();
    for (long key = 1; key < Constants.NDP_NODE_COUNT; key++) {
      final int[] list = expected.get(key);
      final DataRecord said = reader.getValue(page, key);
      if (list == null || list == REMOVED_ENTRY) {
        assertTrue(said == null || said.getKind() == NodeKind.DELETE, "key " + key);
      } else {
        assertArrayEquals(list, assertInstanceOf(RevisionReferencesNode.class, said, "key " + key).getRevisions());
      }
    }
  }

  private static void assertRevision(final List<Map<Long, int[]>> published, final JsonResourceSession session,
      final int revision, final String where) {
    try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      assertHistories(published.get(revision), reader, where + " resource, revision " + revision);
      assertPageSaysTheSame(published.get(revision), reader, revision);
    }
  }
}
