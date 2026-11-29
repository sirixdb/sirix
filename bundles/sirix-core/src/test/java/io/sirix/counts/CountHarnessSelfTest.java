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
import io.sirix.api.json.JsonResourceSession;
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
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import io.sirix.counts.StreamingImportEquivalenceConformanceTest.Input;
import io.sirix.service.json.serialize.JsonSerializer;
import com.google.gson.JsonParser;

import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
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

  static Stream<Arguments> streamInputs() {
    final List<Arguments> cases = new ArrayList<>();
    for (final Input input : Input.values()) {
      for (final Position position : Position.values()) {
        if (input != Input.LDJSON || position == Position.FIRST_CHILD || position == Position.LAST_CHILD) {
          cases.add(Arguments.of(input, position));
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("streamInputs")
  @DisplayName("Harness: streaming entry-point fixtures preserve their content and requested insertion position")
  void streamingFixturesReachEveryEntryPoint(final Input input, final Position position) throws Exception {
    final Path database = rolling(CountModel.JSON, "input-" + input + position);
    final String document = input == Input.LDJSON
        ? CountCorpora.LDJSON_WRAPPED
        : CountCorpora.ENTRY_POINT_JSON;
    final String middle = switch (position) {
      case FIRST_CHILD -> "[" + document + ",\"x\"]";
      case LAST_CHILD -> "[\"x\"," + document + "]";
      case LEFT_SIBLING -> document + ",[\"x\"]";
      case RIGHT_SIBLING -> "[\"x\"]," + document;
    };
    try (final Database<?> db = CountModel.JSON.open(database);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        CountModel.JSON.importAsFirstChild(writer, CountReference.host(CountModel.JSON));
        writer.commit();
        CountReference.moveToHostAnchor(writer);
        StreamingImportEquivalenceConformanceTest.streamInput(input, CountModel.JSON, writer, document, position,
            false);
        writer.commit();
      }
      final StringWriter serialized = new StringWriter();
      JsonSerializer.newBuilder((JsonResourceSession) session, serialized).build().call();
      assertEquals(JsonParser.parseString("[[\"L\"," + middle + ",\"R\"]]"),
          JsonParser.parseString(serialized.toString()));
    }
  }

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @DisplayName("Harness: recovery chains parse at multiple depths and contain every nested level")
  void recoveryChainsAreValidAtEveryDepth(final CountModel model) throws Exception {
    final Path database = rolling(model, "chain-" + model);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      for (final int depth : new int[] {2, 12}) {
        model.importAsFirstChild(writer, CountCorpora.chain(model, depth, 3));
        assertEquals(depth * 5L + 1, model.recordsInRevision(writer));
        writer.rollback();
      }
    }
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
