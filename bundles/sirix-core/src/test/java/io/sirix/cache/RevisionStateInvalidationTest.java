package io.sirix.cache;

import io.sirix.index.name.Names;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.StructNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

/**
 * Names, path summaries, verdicts, dictionary records and warm markers are kept by revision number,
 * which a truncation frees for other content (TXN-404), and by ids, which a new resource can take
 * over. Clearing a resource or a database drops all of them for it, and none of anybody else's.
 */
@ExtendWith(PoolReliefRestored.class)
final class RevisionStateInvalidationTest {

  private static final int REVISION = 3;
  private static final List<Owner> OWNERS = List.of(new Owner(1, 1), new Owner(1, 2), new Owner(2, 1));

  private BufferManagerImpl buffers;

  private record Owner(long databaseId, long resourceId) {
  }

  @BeforeEach
  void fill() {
    buffers = new BufferManagerImpl(1L << 20, 1L << 28, 1L << 20, 16, 16, 16);
    for (final Owner owner : OWNERS) {
      final long database = owner.databaseId;
      final long resource = owner.resourceId;
      buffers.getNamesCache().put(new NamesCacheKey(database, resource, REVISION, 0), Names.getInstance(0));
      buffers.getPathSummaryCache()
             .put(new PathSummaryCacheKey(database, resource, REVISION),
                 new PathSummaryData(null, new StructNode[0], Map.of(), null));
      buffers.getGlobalVerdictCache().put(verdict(owner), new long[1]);
      buffers.getSegmentVerdictCache().put(verdict(owner), new byte[1]);
      buffers.getGlobalDictionaryRecordCache().put(dictionary(owner), mock(DataRecord.class));
      buffers.getGlobalDictionaryWarmMarkers().put(dictionary(owner), Boolean.TRUE);
    }
    assertKept(OWNERS);
  }

  @AfterEach
  void close() {
    buffers.close();
  }

  @Test
  void clearingAResourceDropsItsStateOnly() {
    buffers.clearCachesForResource(1, 1);

    assertKept(List.of(new Owner(1, 2), new Owner(2, 1)));
  }

  @Test
  void clearingADatabaseDropsTheStateOfItsResourcesOnly() {
    buffers.clearCachesForDatabase(1);

    assertKept(List.of(new Owner(2, 1)));
  }

  private void assertKept(final List<Owner> expected) {
    final List<Owner> names = new ArrayList<>();
    final List<Owner> paths = new ArrayList<>();
    final List<Owner> verdicts = new ArrayList<>();
    final List<Owner> segments = new ArrayList<>();
    final List<Owner> records = new ArrayList<>();
    final List<Owner> markers = new ArrayList<>();
    for (final Owner owner : OWNERS) {
      final long database = owner.databaseId;
      final long resource = owner.resourceId;
      addIfPresent(names, owner, buffers.getNamesCache().get(new NamesCacheKey(database, resource, REVISION, 0)));
      addIfPresent(paths, owner,
          buffers.getPathSummaryCache().get(new PathSummaryCacheKey(database, resource, REVISION)));
      addIfPresent(verdicts, owner, buffers.getGlobalVerdictCache().get(verdict(owner)));
      addIfPresent(segments, owner, buffers.getSegmentVerdictCache().get(verdict(owner)));
      addIfPresent(records, owner, buffers.getGlobalDictionaryRecordCache().get(dictionary(owner)));
      addIfPresent(markers, owner, buffers.getGlobalDictionaryWarmMarkers().get(dictionary(owner)));
    }
    assertEquals(expected, names, "names");
    assertEquals(expected, paths, "path summaries");
    assertEquals(expected, verdicts, "verdicts");
    assertEquals(expected, segments, "segment verdicts");
    assertEquals(expected, records, "dictionary records");
    assertEquals(expected, markers, "warm markers");
  }

  private static void addIfPresent(final List<Owner> kept, final Owner owner, final Object value) {
    if (value != null) {
      kept.add(owner);
    }
  }

  private static GlobalDictionaryRecordCacheKey dictionary(final Owner owner) {
    return new GlobalDictionaryRecordCacheKey(owner.databaseId, owner.resourceId, REVISION, 7);
  }

  private static GlobalVerdictCacheKey verdict(final Owner owner) {
    return new GlobalVerdictCacheKey(owner.databaseId, owner.resourceId, REVISION, 7, 1, "EQ", "61");
  }
}
