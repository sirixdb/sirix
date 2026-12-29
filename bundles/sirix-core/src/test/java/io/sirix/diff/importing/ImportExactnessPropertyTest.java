package io.sirix.diff.importing;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.algorithm.fmse.DefaultNodeComparisonFactory;
import io.sirix.diff.algorithm.fmse.FMSE;
import io.sirix.diff.algorithm.fmse.json.JsonFMSE;
import io.sirix.index.IndexType;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static io.sirix.access.trx.node.RollingHashOracle.assertStoredHashesEqualFullRehash;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * JAPI-308: every import ends, its revision holds exactly the imported document, and every older
 * revision is unchanged. Random histories against a plain model.
 */
@Verifies("JAPI-308")
final class ImportExactnessPropertyTest {

  /** Far above what an import of these documents takes; only an endless one gets here. */
  private static final Duration LIMIT = Duration.ofMinutes(1);

  private static final String TARGET = "target";

  @Property(tries = 120)
  void anXmlImportHoldsExactlyTheNewDocument(@ForAll final long seed, @ForAll final VersioningType versioning,
      @ForAll final boolean withIds, @ForAll final boolean deweyIds, @ForAll @IntRange(max = 24) final int size) {
    final Random random = new Random(seed);
    final List<XmlModel> documents = new ArrayList<>();
    documents.add(XmlModel.random(random, size));
    for (int i = 0; i < 3; i++) {
      documents.add(random.nextInt(4) == 0
          ? XmlModel.random(random, size)
          : documents.getLast().edited(random, 1 + random.nextInt(4)));
    }
    assertTimeoutPreemptively(LIMIT, () -> importXml(documents, versioning, withIds, deweyIds));
  }

  private static void importXml(final List<XmlModel> documents, final VersioningType versioning, final boolean withIds,
      final boolean deweyIds) throws IOException {
    final Path directory = Files.createTempDirectory("import-exactness").resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    try {
      try (final var database = Databases.openXmlDatabase(directory)) {
        database.createResource(configuration(TARGET, versioning, deweyIds));
        for (int i = 0; i < documents.size(); i++) {
          database.createResource(configuration("new" + i, VersioningType.FULL, false));
          try (final XmlResourceSession session = database.beginResourceSession("new" + i);
              final XmlNodeTrx writer = session.beginNodeTrx()) {
            documents.get(i).write(writer);
          }
        }
        try (final XmlResourceSession target = database.beginResourceSession(TARGET)) {
          try (final XmlNodeTrx writer = target.beginNodeTrx()) {
            documents.getFirst().write(writer);
          }
          for (int i = 1; i < documents.size(); i++) {
            try (final XmlResourceSession source = database.beginResourceSession("new" + i);
                final XmlNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx();
                final XmlNodeTrx writer = target.beginNodeTrx();
                final FMSE fmse = withIds
                    ? FMSE.createWithIdentifier(new QNm("id"), new DefaultNodeComparisonFactory())
                    : FMSE.createInstance(new DefaultNodeComparisonFactory())) {
              fmse.diff(writer, reader);
            }
            assertXmlRevisions(target, documents.subList(0, i + 1));
          }
        }
      }
      Databases.clearGlobalCaches();
      try (final var database = Databases.openXmlDatabase(directory);
          final XmlResourceSession target = database.beginResourceSession(TARGET)) {
        assertXmlRevisions(target, documents);
      }
    } finally {
      Databases.removeDatabase(directory);
      Files.deleteIfExists(directory.getParent());
    }
  }

  private static void assertXmlRevisions(final XmlResourceSession session, final List<XmlModel> documents) {
    assertEquals(documents.size(), session.getMostRecentRevisionNumber());
    for (int i = 0; i < documents.size(); i++) {
      try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(i + 1)) {
        assertEquals(documents.get(i).toString(), XmlModel.describe(reader), "revision " + (i + 1));
        assertHashes(reader);
      }
    }
  }

  @Property(tries = 120)
  void aJsonImportHoldsExactlyTheNewDocument(@ForAll final long seed, @ForAll final VersioningType versioning,
      @ForAll final boolean deweyIds, @ForAll @IntRange(max = 24) final int size) {
    final Random random = new Random(seed);
    final List<JsonModel> documents = new ArrayList<>();
    documents.add(JsonModel.random(random, size));
    for (int i = 0; i < 3; i++) {
      documents.add(random.nextInt(4) == 0
          ? JsonModel.random(random, size)
          : documents.getLast().edited(random, 1 + random.nextInt(4)));
    }
    assertTimeoutPreemptively(LIMIT, () -> importJson(documents, versioning, deweyIds));
  }

  private static void importJson(final List<JsonModel> documents, final VersioningType versioning,
      final boolean deweyIds) throws IOException {
    final Path directory = Files.createTempDirectory("import-exactness").resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try {
      try (final var database = Databases.openJsonDatabase(directory)) {
        database.createResource(configuration(TARGET, versioning, deweyIds));
        for (int i = 0; i < documents.size(); i++) {
          database.createResource(configuration("new" + i, VersioningType.FULL, false));
          try (final JsonResourceSession session = database.beginResourceSession("new" + i);
              final JsonNodeTrx writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(documents.get(i).toString()));
          }
        }
        try (final JsonResourceSession target = database.beginResourceSession(TARGET)) {
          try (final JsonNodeTrx writer = target.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(documents.getFirst().toString()));
          }
          for (int i = 1; i < documents.size(); i++) {
            try (final JsonResourceSession source = database.beginResourceSession("new" + i);
                final JsonNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx();
                final JsonNodeTrx writer = target.beginNodeTrx();
                final JsonFMSE fmse = JsonFMSE.createInstance()) {
              fmse.diff(writer, reader);
            }
            assertJsonRevisions(target, documents.subList(0, i + 1));
          }
        }
      }
      Databases.clearGlobalCaches();
      try (final var database = Databases.openJsonDatabase(directory);
          final JsonResourceSession target = database.beginResourceSession(TARGET)) {
        assertJsonRevisions(target, documents);
      }
    } finally {
      Databases.removeDatabase(directory);
      Files.deleteIfExists(directory.getParent());
    }
  }

  private static void assertJsonRevisions(final JsonResourceSession session, final List<JsonModel> documents) {
    assertEquals(documents.size(), session.getMostRecentRevisionNumber());
    for (int i = 0; i < documents.size(); i++) {
      final StringWriter out = new StringWriter();
      new JsonSerializer.Builder(session, out, i + 1).build().call();
      assertEquals(documents.get(i).toString(), out.toString(), "revision " + (i + 1));
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(i + 1)) {
        assertHashes(reader);
      }
    }
  }

  private static void assertHashes(final NodeReadOnlyTrx reader) {
    assertStoredHashesEqualFullRehash(key -> reader.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1),
        "after the import");
  }

  private static ResourceConfiguration configuration(final String resource, final VersioningType versioning,
      final boolean deweyIds) {
    return ResourceConfiguration.newBuilder(resource)
                                .versioningApproach(versioning)
                                .hashType(HashType.ROLLING)
                                .useDeweyIDs(deweyIds)
                                .buildPathSummary(true)
                                .build();
  }
}
