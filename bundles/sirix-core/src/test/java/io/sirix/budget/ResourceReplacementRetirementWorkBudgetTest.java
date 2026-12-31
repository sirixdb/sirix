package io.sirix.budget;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.Database;
import io.sirix.api.ResourceReplacement;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.cache.RevisionRootPageCacheKey;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-405 retirement owns no cache entries under a discarded staging name and no recovery owner for
 * erased content. The zero-retention oracle follows terminal resource ownership and BufferManager's
 * resource-cache retirement contract. Positive controls warm real pages and register a real
 * failed-commit owner; omitting retirement must leave measurable owned state.
 */
@Isolated
final class ResourceReplacementRetirementWorkBudgetTest {
  @TempDir
  Path directory;

  static Stream<Arguments> cases() {
    final List<Arguments> cases = new ArrayList<>(8);
    for (final StorageType storage : new StorageType[] {StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED}) {
      for (final boolean xml : new boolean[] {false, true}) {
        for (final boolean publish : new boolean[] {false, true}) {
          cases.add(Arguments.of(storage, xml, publish));
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest
  @MethodSource("cases")
  void terminalReplacementReleasesRetiredCaches(final StorageType storage, final boolean xml, final boolean publish)
      throws Exception {
    try (final Database<? extends ResourceSession<?, ?>> database = createDatabase(xml)) {
      write(database, storage, "doc", "old");
      write(database, storage, "keep", "unrelated");
      final RevisionRootPageCacheKey oldKey = warm(database, "doc");
      final RevisionRootPageCacheKey keepKey = warm(database, "keep");
      final String staged;
      final RevisionRootPageCacheKey stagedKey;
      final Path stagedMetadata;
      try (final ResourceReplacement replacement = database.beginResourceReplacement("doc")) {
        staged = replacement.stagedResourceName();
        write(database, storage, staged, "new");
        stagedKey = warm(database, staged);
        stagedMetadata = database.getDatabaseConfig()
                                 .getDatabaseFile()
                                 .resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                                 .resolve(staged)
                                 .resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                                 .resolve(IOStorage.FILENAME);
        assertTrue(StorageType.REVISION_INDEX_REPOSITORY.containsKey(stagedMetadata),
            "positive control: warm metadata");
        if (publish) {
          replacement.publish();
        }
      }
      final var roots = Databases.getGlobalBufferManager().getRevisionRootPageCache();
      assertNull(roots.get(publish
          ? oldKey
          : stagedKey), "zero cached roots belonging to erased content");
      assertNotNull(roots.get(keepKey), "retirement must preserve an unrelated warm resource");
      assertEquals(0, StorageType.REVISION_INDEX_REPOSITORY.containsKey(stagedMetadata)
          ? 1
          : 0, "zero metadata owners under the retired internal staging path");
      assertEquals(List.of("doc", "keep"),
          database.listResources().stream().map(path -> path.getFileName().toString()).sorted().toList());
    }
  }

  @ParameterizedTest
  @MethodSource("cases")
  void terminalReplacementReleasesRecoveryOwners(final StorageType storage, final boolean xml, final boolean publish) {
    try (final Database<? extends ResourceSession<?, ?>> database = createDatabase(xml)) {
      write(database, storage, "doc", "old");
      final int baseline = AbstractResourceSession.retainedCommitRecoveryOwners();
      try (final ResourceReplacement replacement = database.beginResourceReplacement("doc")) {
        write(database, storage, replacement.stagedResourceName(), "new");
        try (final ResourceSession<?, ?> session = database.beginResourceSession(publish
            ? "doc"
            : replacement.stagedResourceName())) {
          ((InternalResourceSession<?, ?>) session).requireCommitRecovery();
          assertEquals(baseline + 1, AbstractResourceSession.retainedCommitRecoveryOwners(),
              "positive control: one failed commit owner");
        }
        if (publish) {
          replacement.publish();
        }
      }
      assertEquals(baseline, AbstractResourceSession.retainedCommitRecoveryOwners(),
          "terminal retirement must retain zero additional recovery owners");
    }
  }

  private Database<? extends ResourceSession<?, ?>> createDatabase(final boolean xml) {
    final Path path = directory.resolve("db");
    final DatabaseConfiguration config = new DatabaseConfiguration(path);
    if (xml) {
      Databases.createXmlDatabase(config);
      return Databases.openXmlDatabase(path);
    }
    Databases.createJsonDatabase(config);
    return Databases.openJsonDatabase(path);
  }

  private static void write(final Database<? extends ResourceSession<?, ?>> database, final StorageType storage,
      final String name, final String value) {
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(name).storageType(storage).build()));
    try (final ResourceSession<?, ?> session = database.beginResourceSession(name)) {
      if (session instanceof JsonResourceSession json) {
        try (final var writer = json.beginNodeTrx()) {
          writer.insertStringValueAsFirstChild(value);
          writer.commit();
        }
      } else {
        try (final var writer = ((XmlResourceSession) session).beginNodeTrx()) {
          writer.insertElementAsFirstChild(new QNm(value));
          writer.commit();
        }
      }
    }
  }

  private static RevisionRootPageCacheKey warm(final Database<? extends ResourceSession<?, ?>> database,
      final String name) throws Exception {
    try (final ResourceSession<?, ?> session = database.beginResourceSession(name);
        final var reader = session.beginNodeReadOnlyTrx(1)) {
      assertTrue(reader.moveToFirstChild());
      final var config = session.getResourceConfig();
      final RevisionRootPageCacheKey key =
          new RevisionRootPageCacheKey(config.getDatabaseId(), config.getCacheIdentity(), 1);
      assertNotNull(Databases.getGlobalBufferManager().getRevisionRootPageCache().get(key),
          "positive control: a warm root");
      return key;
    }
  }
}
