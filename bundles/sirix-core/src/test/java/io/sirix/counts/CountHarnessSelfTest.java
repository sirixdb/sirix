/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.counts.CountReference.Position;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.StructNode;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs today: checks the descendant-count test harness itself against what this baseline already
 * does, so a planned test that fails later fails on the engine, not on its oracle. At this baseline
 * a resource with {@code hashKind} ROLLING stores and maintains descendant counts (CONF-110's gap
 * note), so the TXN-901 oracle must agree with them, and the one-at-a-time reference must allocate
 * the same keys and counts as a streaming import of the same content. Hashes are not compared:
 * TXN-903's gap note records that today's import and per-operation paths can store different
 * hashes.
 */
final class CountHarnessSelfTest {

  @TempDir
  Path temporary;

  static final String JSON = "{\"a\":[1,{\"b\":null,\"s\":\"x\"},[]],\"e\":{},\"n\":2,\"t\":true}";

  static final String XML = "<r xmlns:p=\"urn:p\" a=\"1\"><p:c b=\"2\">t<!--k--><?pi d?><e/></p:c>u</r>";

  private Path rolling(final CountModel model, final String name) throws Exception {
    final Path database = Files.createDirectories(temporary.resolve(name)).resolve("db");
    final DatabaseConfiguration configuration = new DatabaseConfiguration(database);
    assertTrue(model == CountModel.JSON
        ? Databases.createJsonDatabase(configuration)
        : Databases.createXmlDatabase(configuration));
    try (final Database<?> db = model.open(database)) {
      assertTrue(db.createResource(ResourceConfiguration.newBuilder(CountModel.RESOURCE)
                                                        .hashKind(HashType.ROLLING)
                                                        .storageType(StorageType.FILE_CHANNEL)
                                                        .useDeweyIDs(false)
                                                        .build()));
    }
    return database;
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @DisplayName("Harness: the TXN-901 oracle agrees with the counts today's ROLLING resources store")
  void oracleAgreesWithTodaysRollingCounts(final CountModel model) throws Exception {
    final Path database = rolling(model, "oracle-" + model);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? JSON
            : XML);
        writer.commit();
      }
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        model.assertExact(reader, "today's ROLLING counts");
        assertEquals(model == CountModel.JSON
            ? 10
            : 7, model.recordsInRevision(reader),
            "the oracle counts fused members once and skips attributes and namespaces");
      }
    }
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @DisplayName("Harness: the oracle fails on a wrong count (it is not vacuous)")
  void oracleRejectsAWrongCount(final CountModel model) throws Exception {
    final Path database = rolling(model, "wrong-" + model);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      model.importAsFirstChild(writer, model == CountModel.JSON
          ? JSON
          : XML);
      CountModel.moveToTopLevel(writer);
      final long root = writer.getNodeKey();
      final DataRecord record =
          writer.getStorageEngineWriter().prepareRecordForModification(root, IndexType.DOCUMENT, -1);
      ((StructNode) record).setDescendantCount(((StructNode) record).getDescendantCount() + 1);
      assertThrows(AssertionError.class, () -> model.assertExact(writer, "a corrupted count"));
      writer.rollback();
    }
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @DisplayName("Harness: the one-at-a-time reference allocates the import's keys and counts")
  void referenceMatchesAStreamingImportKeyForKey(final CountModel model) throws Exception {
    final Path corpus = rolling(model, "corpus-" + model);
    final Path imported = rolling(model, "imported-" + model);
    final Path replayed = rolling(model, "replayed-" + model);
    final String document = model == CountModel.JSON
        ? JSON
        : XML;
    for (final Path database : new Path[] {corpus, imported, replayed}) {
      try (final Database<?> db = model.open(database);
          final ResourceSession<?, ?> session = model.session(db);
          final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, database == corpus
            ? document
            : CountReference.host(model));
        writer.commit();
      }
    }
    try (final Database<?> db = model.open(imported);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      CountReference.moveToHostAnchor(writer);
      model.importAsFirstChild(writer, document);
      writer.commit();
    }
    try (final Database<?> sourceDb = model.open(corpus);
        final ResourceSession<?, ?> sourceSession = model.session(sourceDb);
        final NodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx();
        final Database<?> db = model.open(replayed);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      ((NodeCursor) source).moveToDocumentRoot();
      assertTrue(((NodeCursor) source).moveToFirstChild());
      final LongArrayList roots = new LongArrayList();
      roots.add(source.getNodeKey());
      CountReference.moveToHostAnchor(writer);
      CountReference.replay(model, writer, source, roots, Position.FIRST_CHILD);
      writer.commit();
    }
    try (final Database<?> a = model.open(imported);
        final ResourceSession<?, ?> as = model.session(a);
        final NodeReadOnlyTrx actual = as.beginNodeReadOnlyTrx();
        final Database<?> r = model.open(replayed);
        final ResourceSession<?, ?> rs = model.session(r);
        final NodeReadOnlyTrx reference = rs.beginNodeReadOnlyTrx()) {
      CountReference.assertSameCountsAndHashes(model, actual, reference, false, "harness reference");
      model.assertExact(reference, "the reference's counts");
    }
  }
}
