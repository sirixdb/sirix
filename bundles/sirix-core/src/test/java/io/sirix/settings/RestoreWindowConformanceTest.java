/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.settings;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.PageContainer;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.node.json.BooleanNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.PageReference;
import io.sirix.page.UberPage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * VER-302: the restore window controls how many page fragments a read combines and never which
 * records a revision holds. Every accepted window is tried, the smallest one first.
 */
@Verifies("VER-302")
final class RestoreWindowConformanceTest {

  private static final String RESOURCE = "resource";

  /** Enough records for a page that no single commit rewrites. */
  private static final int VALUES = 20;

  /** More commits than the largest window, so its oldest fragment leaves it. */
  private static final int COMMITS = 12;

  @TempDir
  private Path directory;

  @ParameterizedTest
  @CsvSource({"FULL,1", "DIFFERENTIAL,1", "INCREMENTAL,1", "SLIDING_SNAPSHOT,1", "INCREMENTAL,2", "SLIDING_SNAPSHOT,2",
      "DIFFERENTIAL,3", "INCREMENTAL,3", "SLIDING_SNAPSHOT,3", "DIFFERENTIAL,8", "INCREMENTAL,8", "SLIDING_SNAPSHOT,8"})
  void everyRevisionKeepsEveryValue(final VersioningType versioning, final int window) {
    final List<String> state = new ArrayList<>();
    final StringBuilder document = new StringBuilder("[");
    for (int i = 0; i < VALUES; i++) {
      state.add("value " + i);
      document.append(i == 0
          ? "\""
          : ",\"").append(state.get(i)).append('"');
    }
    final List<List<String>> revisions = new ArrayList<>();
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(window)
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(valueIndex()), writer);
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        writer.commit();
        revisions.add(List.copyOf(state));
        for (int commit = 1; commit < COMMITS; commit++) {
          state.set(commit, "changed " + commit);
          assertTrue(writer.moveTo(2 + commit));
          writer.setStringValue(state.get(commit));
          writer.commit();
          revisions.add(List.copyOf(state));
        }
        assertRevisions(session, revisions);
      }
    }
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertRevisions(session, revisions);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, -1})
  void aWindowThatIsNotPositiveIsRejected(final int window) {
    final ResourceConfiguration.Builder builder = ResourceConfiguration.newBuilder(RESOURCE);
    assertThrows(IllegalArgumentException.class, () -> builder.maxNumberOfRevisionsToRestore(window));
  }

  /**
   * A store written before the window of one was honoured names an older fragment behind the newest.
   * The next modification has to write the records of both, because it drops the chain.
   */
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = {"INCREMENTAL", "SLIDING_SNAPSHOT"})
  void aWindowOfOneWritesTheRecordsOfEveryFragmentItStopsNaming(final VersioningType versioning) {
    final ResourceConfiguration config = new ResourceConfiguration.Builder(RESOURCE).build();
    final KeyValueLeafPage newer = page(config, 3, 5);
    final KeyValueLeafPage older = page(config, 2, 5, 9);
    @SuppressWarnings("rawtypes")
    final ResourceSession session = mock(ResourceSession.class);
    when(session.getResourceConfig()).thenReturn(config);
    final StorageEngineReader reader = mock(StorageEngineReader.class);
    when(reader.getResourceSession()).thenReturn(session);
    when(reader.getUberPage()).thenReturn(new UberPage(4));
    final PageReference reference = new PageReference().setKey(99L);
    reference.setPageFragments(new ArrayList<>(List.of(new PageFragmentKeyImpl(2, 42L, 0, 0))));
    final PageContainer container = versioning.combineRecordPagesForModification(List.of(newer, older), 1, reader,
        reference, mock(TransactionIntentLog.class));
    try {
      assertEquals(List.of(), reference.getPageFragments());
      final KeyValueLeafPage written = (KeyValueLeafPage) container.getModified();
      written.addReferences(config);
      assertArrayEquals(new int[] {5, 9}, written.populatedSlots());
      assertArrayEquals(new int[] {5, 9}, ((KeyValueLeafPage) container.getComplete()).populatedSlots());
    } finally {
      container.getModified().close();
      container.getComplete().close();
      older.close();
      newer.close();
    }
  }

  private static KeyValueLeafPage page(final ResourceConfiguration config, final int revision, final int... slots) {
    final KeyValueLeafPage page = new KeyValueLeafPage(0L, IndexType.DOCUMENT, config, revision, null, null, false);
    final MemorySegment scratch = MemorySegment.ofArray(new byte[128]);
    for (final int slot : slots) {
      final int length = BooleanNode.writeNewRecord(scratch, 0L, new int[6], slot, 0L, 0L, 0L, 0, 0, true);
      page.setSlotWithNodeKind(scratch.asSlice(0L, length), slot, NodeKind.BOOLEAN_VALUE.getId());
    }
    return page;
  }

  private static void assertRevisions(final JsonResourceSession session, final List<List<String>> revisions) {
    for (int i = 0; i < revisions.size(); i++) {
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(i + 1)) {
        final List<String> values = new ArrayList<>();
        reader.moveToDocumentRoot();
        reader.moveToFirstChild();
        for (boolean more = reader.moveToFirstChild(); more; more = reader.moveToRightSibling()) {
          values.add(reader.getValue());
        }
        assertEquals(revisions.get(i), values, "revision " + (i + 1));
        assertEquals(Set.copyOf(values), indexedValues(session, reader), "index of revision " + (i + 1));
      }
    }
  }

  private static IndexDef valueIndex() {
    return IndexDefs.createCASIdxDef(false, Type.STR, Set.of(parse("/[]", PathParser.Type.JSON)), 0,
        IndexDef.DbType.JSON);
  }

  /** The values of the nodes the index names; index pages are versioned with the same window. */
  private static Set<String> indexedValues(final JsonResourceSession session, final JsonNodeReadOnlyTrx reader) {
    final JsonIndexController controller = session.getRtxIndexController(reader.getRevisionNumber());
    final Iterator<NodeReferences> index =
        controller.openCASIndex(reader.getStorageEngineReader(), controller.getIndexes().getIndexDef(0, IndexType.CAS),
            controller.createCASFilter(Set.of(), null, SearchMode.EQUAL, new JsonPCRCollector(reader)));
    final Set<String> values = new HashSet<>();
    while (index.hasNext()) {
      final var keys = index.next().getNodeKeys().getLongIterator();
      while (keys.hasNext()) {
        final long key = keys.next();
        assertTrue(reader.moveTo(key), "node " + key);
        assertTrue(values.add(reader.getValue()), "node " + key + " is indexed twice");
      }
    }
    return values;
  }
}
