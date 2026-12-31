package io.sirix.diff.importing;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.IndexController;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.diff.algorithm.fmse.FMSE;
import io.sirix.diff.algorithm.fmse.json.JsonFMSE;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.SearchMode;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.name.NameFilter;
import io.sirix.index.path.PCRCollector;
import io.sirix.index.path.PathFilter;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.path.xml.XmlPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * JAPI-310: the NAME, PATH and CAS index that imports maintained hold the same entries, one by one,
 * as indexes that are built from the last document.
 */
@Verifies("JAPI-310")
@Verifies("JAPI-313")
final class ImportIndexPropertyTest {

  private static final String TARGET = "target";
  private static final int MAINTAINED = 0;
  private static final int BUILT = 1;

  @Property(tries = 150)
  void theIndexesOfAnXmlResourceHoldWhatABuildFinds(@ForAll final long seed, @ForAll final VersioningType versioning,
      @ForAll final boolean withIds, @ForAll @IntRange(max = 24) final int size) throws IOException {
    final Random random = new Random(seed);
    final Path directory = Files.createTempDirectory("import-index");
    final Path path = directory.resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      XmlModel document = XmlModel.random(random, size);
      database.createResource(configuration(TARGET, versioning));
      try (final var target = database.beginResourceSession(TARGET)) {
        try (final XmlNodeTrx writer = target.beginNodeTrx()) {
          target.getWtxIndexController(writer.getRevisionNumber())
                .createIndexes(definitions(MAINTAINED, IndexDef.DbType.XML), writer);
          document.write(writer);
        }
        for (int i = 0; i < 3; i++) {
          document = random.nextInt(4) == 0
              ? XmlModel.random(random, size)
              : document.edited(random, 1 + random.nextInt(4));
          database.createResource(configuration("new" + i, VersioningType.FULL));
          try (final var source = database.beginResourceSession("new" + i)) {
            try (final XmlNodeTrx writer = source.beginNodeTrx()) {
              document.write(writer);
            }
            try (final var reader = source.beginNodeReadOnlyTrx();
                final XmlNodeTrx writer = target.beginNodeTrx();
                final FMSE fmse = withIds
                    ? FMSE.createWithIdentifier(new QNm("id"))
                    : FMSE.createInstance()) {
              fmse.diff(writer, reader);
            }
          }
          try (final XmlNodeTrx writer = target.beginNodeTrx()) {
            final var controller = target.getWtxIndexController(writer.getRevisionNumber());
            controller.createIndexes(definitions(BUILT, IndexDef.DbType.XML), writer);
            assertSameEntries(controller, writer, new XmlPCRCollector(writer), IndexDef.DbType.XML);
            writer.rollback();
          }
        }
      }
    } finally {
      remove(path, directory);
    }
  }

  @Property(tries = 150)
  void theIndexesOfAJsonResourceHoldWhatABuildFinds(@ForAll final long seed, @ForAll final VersioningType versioning,
      @ForAll @IntRange(max = 24) final int size) throws IOException {
    final Random random = new Random(seed);
    final Path directory = Files.createTempDirectory("import-index");
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      JsonModel document = JsonModel.random(random, size);
      database.createResource(configuration(TARGET, versioning));
      try (final var target = database.beginResourceSession(TARGET)) {
        try (final JsonNodeTrx writer = target.beginNodeTrx()) {
          target.getWtxIndexController(writer.getRevisionNumber())
                .createIndexes(definitions(MAINTAINED, IndexDef.DbType.JSON), writer);
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.toString()));
        }
        for (int i = 0; i < 3; i++) {
          document = random.nextInt(4) == 0
              ? JsonModel.random(random, size)
              : document.edited(random, 1 + random.nextInt(4));
          database.createResource(configuration("new" + i, VersioningType.FULL));
          try (final var source = database.beginResourceSession("new" + i)) {
            try (final JsonNodeTrx writer = source.beginNodeTrx()) {
              writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.toString()));
            }
            try (final var reader = source.beginNodeReadOnlyTrx();
                final JsonNodeTrx writer = target.beginNodeTrx();
                final JsonFMSE fmse = JsonFMSE.createInstance()) {
              fmse.diff(writer, reader);
            }
          }
          try (final JsonNodeTrx writer = target.beginNodeTrx()) {
            final var controller = target.getWtxIndexController(writer.getRevisionNumber());
            controller.createIndexes(definitions(BUILT, IndexDef.DbType.JSON), writer);
            assertSameEntries(controller, writer, new JsonPCRCollector(writer), IndexDef.DbType.JSON);
            writer.rollback();
          }
        }
      }
    } finally {
      remove(path, directory);
    }
  }

  private static void assertSameEntries(final IndexController<?, ?> controller, final NodeReadOnlyTrx writer,
      final PCRCollector collector, final IndexDef.DbType kind) {
    final var storage = writer.getStorageEngineReader();
    assertEquals(entries(controller.openNameIndex(storage, name(BUILT, kind), new NameFilter(Set.of(), Set.of()))),
        entries(controller.openNameIndex(storage, name(MAINTAINED, kind), new NameFilter(Set.of(), Set.of()))), "NAME");
    assertEquals(entries(controller.openPathIndex(storage, path(BUILT, kind), new PathFilter(Set.of(), collector))),
        entries(controller.openPathIndex(storage, path(MAINTAINED, kind), new PathFilter(Set.of(), collector))),
        "PATH");
    assertEquals(entries(controller.openCASIndex(storage, cas(BUILT, kind), everyValue(collector))),
        entries(controller.openCASIndex(storage, cas(MAINTAINED, kind), everyValue(collector))), "CAS");
  }

  @SuppressWarnings("NullAway")
  private static CASFilter everyValue(final PCRCollector collector) {
    // Without a value the filter accepts every entry.
    return new CASFilter(Set.of(), null, SearchMode.EQUAL, collector);
  }

  /** The nodes of each entry, sorted, because the two builds may give their paths other keys. */
  private static List<String> entries(final Iterator<NodeReferences> references) {
    final List<String> entries = new ArrayList<>();
    while (references.hasNext()) {
      entries.add(Arrays.toString(references.next().getNodeKeys().toArray()));
    }
    entries.sort(null);
    return entries;
  }

  private static Set<IndexDef> definitions(final int id, final IndexDef.DbType kind) {
    return Set.of(name(id, kind), path(id, kind), cas(id, kind));
  }

  private static IndexDef name(final int id, final IndexDef.DbType kind) {
    return IndexDefs.createNameIdxDef(id, kind);
  }

  private static IndexDef path(final int id, final IndexDef.DbType kind) {
    return IndexDefs.createPathIdxDef(Set.of(), id, kind);
  }

  private static IndexDef cas(final int id, final IndexDef.DbType kind) {
    return IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), id, kind);
  }

  private static void remove(final Path path, final Path directory) throws IOException {
    Databases.removeDatabase(path);
    Files.deleteIfExists(directory);
  }

  private static ResourceConfiguration configuration(final String resource, final VersioningType versioning) {
    return ResourceConfiguration.newBuilder(resource).versioningApproach(versioning).buildPathSummary(true).build();
  }
}
