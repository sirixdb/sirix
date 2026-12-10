package io.sirix.index.hot;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.hot.page.HOTLeafBody;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.interval.ValidTimeKey;
import io.sirix.index.interval.ValidTimeKeySerializer;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.page.HOTLeafPackingPolicy;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Posting deltas survive mode-zero commits (FMT-217) and reconstruction from explicitly packed
 * posting inputs (FMT-214). Packing preserves ordinary chunk length and chronological delta
 * results.
 */
final class HOTPackedPostingDeltaTest {

  private static final String RESOURCE = "packed-posting-delta";
  private static final int INDEX_NUMBER = 0;
  /** An ordinary chunk of 2 + 8n bytes is hot from 32 postings; its frame needs only 5 + (n - 1). */
  private static final int HOT_CHUNK_BYTES = 256;
  private static final int FOLD_BOUND = 64;
  private static final int POSTINGS = 40;
  private static final ValidTimeKey KEY = new ValidTimeKey((byte) 0, 1_704_067_200_001L, 1_709_396_983_808L);

  @TempDir
  Path temporaryDirectory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void postingsAddedAsDeltasStayRemovableAfterAModeZeroCommit(final VersioningType versioningType) {
    final Path databasePath = temporaryDirectory.resolve("db");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(databasePath)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath)) {
      assertTrue(database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioningType).storeDiffs(false).build()));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        try (JsonNodeTrx wtx = session.beginNodeTrx()) {
          final HOTIndexWriter<ValidTimeKey> writer = writer(wtx);
          for (long nodeKey = 1; nodeKey <= POSTINGS; nodeKey++) {
            writer.indexNodeKey(KEY, nodeKey);
          }
          wtx.commit();
        }
        try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
          final HOTLeafPage committed = rtx.getStorageEngineReader().getHOTLeafPage(IndexType.VALIDTIME, INDEX_NUMBER);
          assertNotNull(committed);
          assertFalse(committed.hasPackedBody());
        }
        try (JsonNodeTrx wtx = session.beginNodeTrx()) {
          assertTrue(writer(wtx).remove(KEY, POSTINGS), "the last posting, added after the chunk turned hot");
          wtx.commit();
        }
        try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
          final HOTLeafPage committed = rtx.getStorageEngineReader().getHOTLeafPage(IndexType.VALIDTIME, INDEX_NUMBER);
          assertNotNull(committed);
          assertFalse(committed.hasPackedBody());
          final NodeReferences postings = HOTIndexReader.create(rtx.getStorageEngineReader(),
              ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME, INDEX_NUMBER).get(KEY, SearchMode.EQUAL);
          assertNotNull(postings);
          assertArrayEquals(LongStream.rangeClosed(1, POSTINGS - 1).toArray(), postings.toSortedArray());
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = {"DIFFERENTIAL", "INCREMENTAL", "SLIDING_SNAPSHOT"})
  void packedPostingBasesReconstructWithOrdinaryAddAndRemoveDeltas(final VersioningType versioningType)
      throws Exception {
    final ResourceConfiguration config = ResourceConfiguration.newBuilder(RESOURCE).build();
    final byte[] baseKey = new byte[ValidTimeKeySerializer.KEY_BYTES + Integer.BYTES];
    ValidTimeKeySerializer.INSTANCE.serialize(KEY, baseKey, 0);
    final byte[] addKey = Arrays.copyOf(baseKey, baseKey.length + PostingDeltas.SUFFIX_BYTES);
    final byte[] removeKey = addKey.clone();
    HOTKeySerializer.writeChunkIdxBE(addKey, baseKey.length, PostingDeltas.suffix(0, false));
    HOTKeySerializer.writeChunkIdxBE(removeKey, baseKey.length, PostingDeltas.suffix(1, true));
    for (final IndexType index : new IndexType[] {IndexType.CAS, IndexType.VALIDTIME}) {
      try (HOTLeafPage base = new HOTLeafPage(7, 1, index); HOTLeafPage deltas = new HOTLeafPage(7, 2, index)) {
        final NodeReferences postings = new NodeReferences();
        for (long nodeKey = 1; nodeKey <= POSTINGS; nodeKey++) {
          postings.getNodeKeys().addLong(nodeKey);
        }
        assertTrue(base.put(baseKey, NodeReferencesSerializer.serialize(postings)));
        base.setCompleteDump(true);
        final NodeReferences added = new NodeReferences();
        added.getNodeKeys().addLong(POSTINGS + 1);
        final NodeReferences removed = new NodeReferences();
        removed.getNodeKeys().addLong(POSTINGS);
        assertTrue(deltas.put(addKey, NodeReferencesSerializer.serialize(added)));
        assertTrue(deltas.put(removeKey, NodeReferencesSerializer.serialize(removed)));
        final byte[] packedFrame = HOTLeafPackingPolicy.serialize(config, base, HOTLeafBody.POSTING_FRAMES);
        final byte[] ordinaryFrame = HOTLeafPackingPolicy.serialize(config, deltas, 0);
        assertEquals(0x0c, packedFrame[2]);
        assertEquals(0x10, packedFrame[3]);
        assertEquals(0x04, ordinaryFrame[2]);
        try (HOTLeafPage packed = read(config, packedFrame); HOTLeafPage ordinary = read(config, ordinaryFrame)) {
          assertTrue(packed.hasPackedBody());
          assertFalse(ordinary.hasPackedBody());
          final long ref = packed.valueRef(packed.findEntry(baseKey));
          assertTrue(packed.isPostingFrame(ref));
          assertTrue(HOTLeafPage.refLength(ref) < HOT_CHUNK_BYTES);
          assertEquals(2 + Long.BYTES * POSTINGS, packed.ordinaryValueLength(ref));
          assertTrue(packed.ordinaryValueLength(ref) >= HOT_CHUNK_BYTES);
          assertPostingDeltaResult(packed, ordinary, baseKey, addKey, removeKey);
          try (HOTLeafPage reconstructed = versioningType.combineHOTLeafPages(List.of(ordinary, packed), 3, null)) {
            assertEquals(3, reconstructed.getEntryCount());
            assertArrayEquals(NodeReferencesSerializer.serialize(postings),
                reconstructed.getValue(reconstructed.findEntry(baseKey)));
            assertPostingDeltaResult(reconstructed, reconstructed, baseKey, addKey, removeKey);
          }
        }
      }
    }
  }

  /** FMT-214: singleton frames are legal deltas; a multi-ordinal value is not a delta. */
  @Test
  void packedSingletonDeltasPreserveTheOrdinalAndRejectMultipleOrdinals() throws Exception {
    final ResourceConfiguration config = ResourceConfiguration.newBuilder(RESOURCE).build();
    for (final IndexType index : new IndexType[] {IndexType.CAS, IndexType.VALIDTIME}) {
      try (HOTLeafPage source = new HOTLeafPage(7, 1, index)) {
        final NodeReferences singleton = new NodeReferences();
        singleton.getNodeKeys().addLong(65_535);
        final NodeReferences multiple = new NodeReferences();
        multiple.getNodeKeys().addLong(256);
        multiple.getNodeKeys().addLong(512);
        assertTrue(source.put(new byte[] {1}, NodeReferencesSerializer.serialize(singleton)));
        assertTrue(source.put(new byte[] {2}, NodeReferencesSerializer.serialize(multiple)));
        final byte[] frame = HOTLeafPackingPolicy.serialize(config, source, HOTLeafBody.POSTING_FRAMES);
        assertEquals(0x10, frame[3]);
        try (HOTLeafPage packed = read(config, frame)) {
          assertTrue(packed.isPostingFrame(packed.valueRef(0)));
          assertTrue(packed.isPostingFrame(packed.valueRef(1)));
          final NodeReferencesSerializer.ChunkAccumulator accumulator = new NodeReferencesSerializer.ChunkAccumulator();
          assertTrue(accumulator.applyDelta(packed, packed.valueRef(0), 3, PostingDeltas.suffix(0, false), null));
          assertArrayEquals(new long[] {(3L << 16) | 65_535}, accumulator.toNodeReferencesAndReset().toSortedArray());
          assertThrows(IllegalArgumentException.class,
              () -> accumulator.applyDelta(packed, packed.valueRef(1), 3, PostingDeltas.suffix(1, false), null));
        }
      }
    }
  }

  private static void assertPostingDeltaResult(final HOTLeafPage base, final HOTLeafPage deltas, final byte[] baseKey,
      final byte[] addKey, final byte[] removeKey) {
    final NodeReferencesSerializer.ChunkAccumulator accumulator = new NodeReferencesSerializer.ChunkAccumulator();
    accumulator.addChunk(base, base.valueRef(base.findEntry(baseKey)), 0);
    assertTrue(accumulator.applyDelta(deltas, deltas.valueRef(deltas.findEntry(addKey)), 0,
        PostingDeltas.suffix(0, false), null));
    assertTrue(accumulator.applyDelta(deltas, deltas.valueRef(deltas.findEntry(removeKey)), 0,
        PostingDeltas.suffix(1, true), null));
    final NodeReferences result = accumulator.toNodeReferencesAndReset();
    assertNotNull(result);
    final long[] expected = LongStream.rangeClosed(1, POSTINGS).toArray();
    expected[POSTINGS - 1] = POSTINGS + 1;
    assertArrayEquals(expected, result.toSortedArray());
  }

  private static HOTLeafPage read(final ResourceConfiguration config, final byte[] frame) throws Exception {
    return (HOTLeafPage) new PagePersister().deserializePage(config, new ByteArrayBytesIn(frame),
        SerializationType.DATA);
  }

  private static HOTIndexWriter<ValidTimeKey> writer(final JsonNodeTrx wtx) {
    return HOTIndexWriter.create(wtx.getStorageEngineWriter(), ValidTimeKeySerializer.INSTANCE, IndexType.VALIDTIME,
        INDEX_NUMBER, HOT_CHUNK_BYTES, FOLD_BOUND);
  }
}
