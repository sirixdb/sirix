package io.sirix.access.trx.page;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.Int32;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.ClosingExtension;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.ShardedPageCache;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.page.HOTLeafFrames;
import io.sirix.page.HOTLeafFrames.Reader;
import io.sirix.page.HOTLeafReferenceCodec;
import io.sirix.page.HOTLeafReferenceCodec.Entry;
import io.sirix.page.HOTLeafReferenceCodec.KeyForm;
import io.sirix.page.PageReference;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** FMT-236: a leaf that one stored image describes is cached and read as it is stored. */
final class HOTLeafCacheAdmissionTest {

  @RegisterExtension
  static final ClosingExtension OWNED = new ClosingExtension();
  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  @BeforeAll
  static void allocator() {
    Allocators.getInstance().init(1L << 30);
  }

  @Test
  @Verifies("FMT-236")
  void theCacheAdmitsTheStoredLeafItself() throws Exception {
    final List<Entry> entries = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      final byte[] posting = new byte[10];
      posting[1] = 1;
      posting[9] = (byte) (3 * i);
      entries.add(new Entry(new byte[] {4, (byte) (i >>> 4), 5, (byte) i, 9}, posting));
    }
    final byte[] image =
        HOTLeafReferenceCodec.encode(IndexType.CAS, 7, 3, 1, entries, true, new long[0], KeyForm.CHOSEN);
    final HOTLeafPage stored = OWNED.own(Reader.HEAP.read(image));
    final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1L << 20);
    final PageReference key = new PageReference().setKey(4711).setDatabaseId(1).setResourceId(2);

    final HOTLeafPage admitted =
        NodeStorageEngineReader.adoptCanonicalHOTLeaf(cache, key, new PageReference(), stored, false);

    assertSame(stored, admitted);
    assertTrue(admitted.hasPackedBody());
    HOTLeafFrames.assertReads(admitted, entries, "cached");
    try (HOTLeafPage changed = admitted.copy()) {
      assertNotSame(admitted, changed);
      assertTrue(changed.updateValue(3, new byte[] {(byte) 0xfe}));
      assertTrue(changed.put(new byte[] {4, 0}, new byte[] {(byte) 0xff, 1}));
      HOTLeafFrames.assertReads(admitted, entries, "cached, after a change of its copy");
    }
    cache.remove(key);
  }

  /** The reader path of a cold store: every cached leaf still has the stored form. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-236")
  void aColdReadLeavesTheStoredLeavesInTheCache(final VersioningType versioning) {
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(directory)));
    final IndexDef definition = IndexDefs.createCASIdxDef(false, Type.INR, Set.of(parse("/[]/n", PathParser.Type.JSON)),
        0, IndexDef.DbType.JSON);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).buildPathSummary(true).build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        final StringBuilder text = new StringBuilder("[{\"n\":0}");
        for (int i = 1; i < 2000; i++) {
          text.append(",{\"n\":").append(i).append('}');
        }
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(definition), writer);
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      final JsonIndexController controller = session.getRtxIndexController(1);
      for (int i = 0; i < 2000; i += 7) {
        final var found = controller.openCASIndex(reader.getStorageEngineReader(),
            controller.getIndexes().getIndexDef(0, IndexType.CAS),
            controller.createCASFilter(Set.of("/[]/n"), new Int32(i), SearchMode.EQUAL, new JsonPCRCollector(reader)));
        assertTrue(found.hasNext(), "value " + i);
        assertEquals(1, found.next().getNodeKeys().getLongCardinality());
      }
      int leaves = 0;
      for (final HOTLeafPage leaf : Databases.getGlobalBufferManager().getHOTLeafPageCache().asMap().values()) {
        if (leaf.getIndexType() == IndexType.CAS) {
          leaves++;
          assertTrue(leaf.hasPackedBody(), "leaf " + leaf.getPageKey() + " was expanded");
        }
      }
      assertTrue(leaves > 1, "the index has several leaves in the cache");
    } finally {
      Databases.clearGlobalCaches();
    }
  }
}
