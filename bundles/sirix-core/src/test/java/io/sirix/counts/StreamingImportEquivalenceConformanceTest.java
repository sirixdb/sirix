/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.counts;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.BulkJsonTreeAssembler;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.counts.CountReference.Position;
import io.sirix.counts.CountCorpora.Streaming;
import io.brackit.query.jdm.Item;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-903 (close-time computation during streaming imports): every streaming path must leave, at
 * each import boundary, exactly what TXN-902 produces when the same records are inserted one at a
 * time in document order: identical counts on every container and, with ROLLING, identical hashes.
 * The reference is {@link CountReference}; the counts are also checked against the TXN-901 oracle.
 *
 * <p>
 * Covered: the four corpora of the Verify entry through {@code insertSubtreeAs*} in every supported
 * position under a non-root anchor at depth 3; child-mode imports into an existing empty container;
 * skipped-root forests, automatic and explicit, with scalar, container and empty roots; frontier
 * cases before and after existing boundary siblings, with interposed storage epochs and a full and
 * a tiny pin reservation; XML attribute and namespace contributions; one combined ancestor update
 * per import boundary; a non-streamed edit in bulk mode between two imports; the bulk page
 * assembler and the parallel importer (1 and 4 workers) on a resource with counts on and hashing
 * off; and a parse error part-way. The TXN-904 C/D fixture lives in
 * {@link ImportPinRegionConformanceTest}. The REST streaming shredder
 * ({@code KotlinJsonStreamingShredder}) is covered by RestStreamingImportEquivalenceConformanceTest
 * in sirix-rest-api.
 *
 * <p>
 * Written from {@code spec/TXN-transactions-durability.md} alone, before the implementation
 * (CONV-103); planned at descendant-count step 3 ({@link CountSteps#STREAMING}).
 */
@Isolated
final class StreamingImportEquivalenceConformanceTest {

  @TempDir
  Path temporary;

  @AfterEach
  void restore() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
  }

  // ---------------------------------------------------------------------------------------------
  // Corpora and hosts
  // ---------------------------------------------------------------------------------------------

  enum Input {
    GSON, JACKSON, ITEM, LDJSON
  }

  static void streamInput(final Input input, final CountModel model, final NodeTrx writer, final String document,
      final Position position, final boolean skipRoot) throws Exception {
    if (input == Input.GSON) {
      streamAt(model, writer, document, position, skipRoot);
      return;
    }
    final JsonNodeTrx json = (JsonNodeTrx) writer;
    final JsonNodeTrx.SkipRootToken skip = skipRoot
        ? JsonNodeTrx.SkipRootToken.YES
        : JsonNodeTrx.SkipRootToken.NO;
    if (input == Input.ITEM) {
      final Item item = CountCorpora.jsonItem(document);
      switch (position) {
        case FIRST_CHILD ->
          json.insertSubtreeAsFirstChild(item, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, skip);
        case LAST_CHILD ->
          json.insertSubtreeAsLastChild(item, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, skip);
        case LEFT_SIBLING ->
          json.insertSubtreeAsLeftSibling(item, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, skip);
        case RIGHT_SIBLING ->
          json.insertSubtreeAsRightSibling(item, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, skip);
      }
      return;
    }
    final String text = input == Input.LDJSON
        ? CountCorpora.LDJSON
        : document;
    try (final var parser = JacksonJsonShredder.createStringParser(text)) {
      if (input == Input.LDJSON) {
        final JsonNodeTrx.LdjsonResult result = switch (position) {
          case FIRST_CHILD -> json.insertLdjsonAsFirstChild(parser, JsonNodeTrx.Commit.NO);
          case LAST_CHILD -> json.insertLdjsonAsLastChild(parser, JsonNodeTrx.Commit.NO);
          default -> throw new IllegalArgumentException("LDJSON has no " + position + " entry point");
        };
        assertEquals(3, result.documentCount());
        return;
      }
      switch (position) {
        case FIRST_CHILD ->
          json.insertSubtreeAsFirstChild(parser, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, skip);
        case LAST_CHILD ->
          json.insertSubtreeAsLastChild(parser, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, skip);
        case LEFT_SIBLING ->
          json.insertSubtreeAsLeftSibling(parser, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, skip);
        case RIGHT_SIBLING ->
          json.insertSubtreeAsRightSibling(parser, JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, skip);
      }
    }
  }

  static Position[] positions(final CountModel model) {
    return model == CountModel.JSON
        ? Position.values()
        : new Position[] {Position.FIRST_CHILD, Position.LEFT_SIBLING, Position.RIGHT_SIBLING};
  }

  /** Streams {@code document} at {@code position} of the writer's cursor. */
  static void streamAt(final CountModel model, final NodeTrx writer, final String document, final Position position,
      final boolean skipRoot) {
    if (model == CountModel.JSON) {
      final JsonNodeTrx json = (JsonNodeTrx) writer;
      final JsonNodeTrx.SkipRootToken skip = skipRoot
          ? JsonNodeTrx.SkipRootToken.YES
          : JsonNodeTrx.SkipRootToken.NO;
      switch (position) {
        case FIRST_CHILD -> json.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document),
            JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, skip);
        case LAST_CHILD -> json.insertSubtreeAsLastChild(JsonShredder.createStringReader(document),
            JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, skip);
        case LEFT_SIBLING -> json.insertSubtreeAsLeftSibling(JsonShredder.createStringReader(document),
            JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, skip);
        case RIGHT_SIBLING -> json.insertSubtreeAsRightSibling(JsonShredder.createStringReader(document),
            JsonNodeTrx.Commit.NO, JsonNodeTrx.CheckParentNode.YES, skip);
      }
      return;
    }
    final XmlNodeTrx xml = (XmlNodeTrx) writer;
    switch (position) {
      case FIRST_CHILD -> xml.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
      case LEFT_SIBLING ->
        xml.insertSubtreeAsLeftSibling(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
      case RIGHT_SIBLING ->
        xml.insertSubtreeAsRightSibling(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
      default -> throw new IllegalArgumentException("XML has no " + position + " subtree insertion");
    }
  }

  /** A resource holding {@code document} as its top-level record: the reference's source. */
  Path corpusResource(final CountModel model, final String document, final String name) throws Exception {
    final Path database =
        model.create(Files.createDirectories(temporary.resolve("corpus-" + name)), CountModel.Settings.COUNTS_NONE);
    try (final Database<?> db = model.open(database);
        final ResourceSession<?, ?> session = model.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      model.importAsFirstChild(writer, document);
      writer.commit();
    }
    return database;
  }

  /** The source keys of the imported roots: the top-level record, or its children when skipped. */
  static LongArrayList sourceRoots(final NodeReadOnlyTrx source, final boolean skipRoot) {
    final NodeCursor cursor = (NodeCursor) source;
    cursor.moveToDocumentRoot();
    assertTrue(cursor.moveToFirstChild());
    final LongArrayList roots = new LongArrayList();
    if (!skipRoot) {
      roots.add(cursor.getNodeKey());
      return roots;
    }
    if (cursor.moveToFirstChild()) {
      do {
        roots.add(cursor.getNodeKey());
      } while (cursor.moveToRightSibling());
    }
    return roots;
  }

  /**
   * Imports {@code document} into a host resource at {@code position}, builds the one-at-a-time
   * reference in a second host resource, and compares both in the writer's view, after commit and
   * after cold reopen. Returns the import's pre-existing container modifications.
   */
  private void assertEquivalent(final Input input, final CountModel model, final CountModel.Settings settings,
      final String document, final Position position, final boolean skipRoot, final String name, final int epochBound)
      throws Exception {
    final Path corpus = corpusResource(model, document, name);
    final Path actual = model.create(Files.createDirectories(temporary.resolve("actual-" + name)), settings);
    final Path reference = model.create(Files.createDirectories(temporary.resolve("reference-" + name)), settings);
    for (final Path database : List.of(actual, reference)) {
      try (final Database<?> db = model.open(database);
          final ResourceSession<?, ?> session = model.session(db);
          final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, CountReference.host(model));
        writer.commit();
      }
    }
    final boolean hashes = settings.hashKind == HashType.ROLLING;
    if (epochBound > 0) {
      StorageEpochTestSupport.setPlainTransactionBound(epochBound);
    }
    try (final Database<?> corpusDb = model.open(corpus);
        final ResourceSession<?, ?> corpusSession = model.session(corpusDb);
        final NodeReadOnlyTrx source = corpusSession.beginNodeReadOnlyTrx();
        final Database<?> actualDb = model.open(actual);
        final ResourceSession<?, ?> actualSession = model.session(actualDb);
        final Database<?> referenceDb = model.open(reference);
        final ResourceSession<?, ?> referenceSession = model.session(referenceDb)) {
      try (final NodeTrx imported = actualSession.beginNodeTrx();
          final NodeTrx replayed = referenceSession.beginNodeTrx()) {
        final Long2LongOpenHashMap before = model.expectedCounts(imported);
        CountReference.moveToHostAnchor(replayed);
        CountReference.replay(model, replayed, source, sourceRoots(source, skipRoot), position);

        CountReference.moveToHostAnchor(imported);
        CountSeam.resetDiagnostics();
        streamInput(input, model, imported, document, position, skipRoot);
        model.assertExact(imported, name + ": the import's writer view");
        CountReference.assertSameCountsAndHashes(model, imported, replayed, hashes, name + " in the writer view");
        imported.commit();
        assertOneCombinedUpdatePerBoundary(model, imported, before, CountSeam.containerCountModifiedKeys(), name);
        replayed.commit();
      }
    }
    StorageEpochTestSupport.setPlainTransactionBound(0);
    Databases.clearGlobalCaches();
    try (final Database<?> actualDb = model.open(actual);
        final ResourceSession<?, ?> actualSession = model.session(actualDb);
        final NodeReadOnlyTrx imported = actualSession.beginNodeReadOnlyTrx();
        final Database<?> referenceDb = model.open(reference);
        final ResourceSession<?, ?> referenceSession = model.session(referenceDb);
        final NodeReadOnlyTrx replayed = referenceSession.beginNodeReadOnlyTrx()) {
      CountReference.assertSameCountsAndHashes(model, imported, replayed, hashes, name + " after cold reopen");
    }
    model.assertEveryRevisionExactAfterColdReopen(actual, name);
  }

  /** Pre-existing containers modified for counts: exactly those whose count changed, once each. */
  static void assertOneCombinedUpdatePerBoundary(final CountModel model, final NodeReadOnlyTrx imported,
      final Long2LongOpenHashMap before, final long[] modified, final String name) {
    assertEquals(modified.length, new LongOpenHashSet(modified).size(),
        name + ": at most one count modification per container, including imported records");
    final Long2LongOpenHashMap after = model.expectedCounts(imported);
    final LongOpenHashSet expected = new LongOpenHashSet();
    for (final long key : before.keySet()) {
      if (after.containsKey(key) && after.get(key) != before.get(key)) {
        expected.add(key);
      }
    }
    final LongArrayList preExisting = new LongArrayList();
    for (final long key : modified) {
      if (before.containsKey(key)) {
        preExisting.add(key);
      }
    }
    assertEquals(expected.size(), preExisting.size(),
        name + ": one combined count update per container of the affected chain, not one per root: " + preExisting);
    assertEquals(expected, new LongOpenHashSet(preExisting),
        name + ": exactly the chain from the insertion parent through the document root, where the count changed");
  }

  // ---------------------------------------------------------------------------------------------
  // Corpora through insertSubtreeAs* in every position under a depth-3 anchor
  // ---------------------------------------------------------------------------------------------

  static Stream<Arguments> corpusCases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final Streaming corpus : Streaming.values()) {
      for (final Position position : positions(corpus.model)) {
        for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
          cases.add(Arguments.of(corpus, position, settings));
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("corpusCases")
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-903", "TXN-901"})
  @DisplayName("TXN-903: each corpus imported in each position equals one-at-a-time insertion, counts and hashes")
  void corpusImportEqualsOneAtATimeInsertion(final Streaming corpus, final Position position,
      final CountModel.Settings settings) throws Exception {
    CountSeam.requireDiagnostics("TXN-903");
    assertEquivalent(Input.GSON, corpus.model, settings, corpus.text(), position, false,
        corpus + "-" + position + "-" + settings, 0);
  }

  static Stream<Arguments> additionalInputs() {
    final List<Arguments> cases = new ArrayList<>();
    for (final Input input : new Input[] {Input.JACKSON, Input.ITEM, Input.LDJSON}) {
      for (final Position position : Position.values()) {
        if (input == Input.LDJSON && position != Position.FIRST_CHILD && position != Position.LAST_CHILD)
          continue;
        for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
          for (final boolean skip : input == Input.LDJSON
              ? new boolean[] {false}
              : new boolean[] {false, true}) {
            cases.add(Arguments.of(input, position, settings, skip));
          }
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2} skip={3}")
  @MethodSource("additionalInputs")
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-903", "TXN-901"})
  @DisplayName("TXN-903: Jackson, Item and LDJSON entry points equal one-at-a-time insertion")
  void additionalStreamingInputsEqualTheReference(final Input input, final Position position,
      final CountModel.Settings settings, final boolean skip) throws Exception {
    CountSeam.requireDiagnostics("TXN-903");
    final String document = input == Input.LDJSON
        ? CountCorpora.LDJSON_WRAPPED
        : CountCorpora.ENTRY_POINT_JSON;
    assertEquivalent(input, CountModel.JSON, settings, document, position, skip,
        input + "-" + position + "-" + settings + "-" + skip, 0);
  }

  // ---------------------------------------------------------------------------------------------
  // Child modes into an existing empty container
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.STREAMING, value = "TXN-903")
  @DisplayName("TXN-903: importing [1] into an empty JSON array adds 2; <x/> into an empty XML element adds 1")
  void childModeIntoAnEmptyContainer(final CountModel model) throws Exception {
    for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
      final Path database =
          model.create(Files.createDirectories(temporary.resolve("empty-" + model + settings)), settings);
      try (final Database<?> db = model.open(database);
          final ResourceSession<?, ?> session = model.session(db);
          final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? "[[]]"
            : "<a><p/></a>");
        writer.commit();
        CountModel.moveToTopLevel(writer);
        assertTrue(((NodeCursor) writer).moveToFirstChild());
        final long p = writer.getNodeKey();
        final long before = writer.getDescendantCount();
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? "[1]"
            : "<x/>");
        assertTrue(writer.moveTo(p));
        assertEquals(before + (model == CountModel.JSON
            ? 2
            : 1), writer.getDescendantCount());
        model.assertExact(writer, "child mode into an empty container");
        writer.commit();
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Skipped-root forests
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(value = CountModel.Settings.class, names = {"COUNTS_NONE", "COUNTS_ROLLING"})
  @CountPlanned(step = CountSteps.STREAMING, value = "TXN-903")
  @DisplayName("TXN-903: {\"a\":1,\"b\":2} into an existing object skips the root automatically and adds 2")
  void automaticRootSkippingIntoAnObject(final CountModel.Settings settings) throws Exception {
    final Path database = CountModel.JSON.create(temporary, settings);
    try (final Database<?> db = CountModel.JSON.open(database);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db);
        final NodeTrx writer = session.beginNodeTrx()) {
      CountModel.JSON.importAsFirstChild(writer, "{\"p\":{\"q\":0}}");
      writer.commit();
      CountModel.moveToTopLevel(writer);
      assertTrue(((NodeCursor) writer).moveToFirstChild());
      final long p = writer.getNodeKey();
      CountModel.JSON.importAsFirstChild(writer, "{\"a\":1,\"b\":2}");
      assertTrue(writer.moveTo(p));
      assertEquals(3, writer.getDescendantCount(), "q plus a and b, with no imported wrapper");
      CountModel.JSON.assertExact(writer, "automatic root skipping");
    }
  }

  static Stream<Arguments> forestCases() {
    final List<Arguments> cases = new ArrayList<>();
    final String[] forests = {"[1,2,3]", "[1,{\"a\":[2]},\"s\",[],{}]", "[{},[]]", "[]", "[[1,[2]],3]"};
    for (final String forest : forests) {
      for (final Position position : Position.values()) {
        for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
          cases.add(Arguments.of(forest, position, settings));
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("forestCases")
  @CountPlanned(step = CountSteps.STREAMING, value = "TXN-903")
  @DisplayName("TXN-903: explicit SkipRootToken.YES forests in every position equal one-at-a-time insertion")
  void skippedRootForestsEqualOneAtATimeInsertion(final String forest, final Position position,
      final CountModel.Settings settings) throws Exception {
    CountSeam.requireDiagnostics("TXN-903");
    assertEquivalent(Input.GSON, CountModel.JSON, settings, forest, position, true,
        "forest-" + Integer.toHexString(forest.hashCode()) + "-" + position + "-" + settings, 0);
  }

  // ---------------------------------------------------------------------------------------------
  // Frontier cases, with interposed storage epochs and a full or tiny reservation
  // ---------------------------------------------------------------------------------------------

  static Stream<Arguments> frontierCases() {
    final String[] documents = {"{\"a\":{},\"b\":{}}", "{\"s\":\"x\",\"n\":1,\"t\":true,\"f\":false,\"z\":null}",
        "[[],[1],{},{\"a\":1},2]", "[1,[2,[3,[4]]],{\"a\":{\"b\":{}}},\"tail\"]"};
    final List<Arguments> cases = new ArrayList<>();
    for (final String document : documents) {
      for (final boolean skip : new boolean[] {false, true}) {
        for (final Position position : Position.values()) {
          for (final boolean tiny : new boolean[] {false, true}) {
            cases.add(Arguments.of(document, skip, position, tiny));
          }
        }
      }
    }
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} skip={1} {2} tiny={3}")
  @MethodSource("frontierCases")
  @CountPlanned(step = CountSteps.STREAMING, value = {"TXN-903", "TXN-904"})
  @DisplayName("TXN-903: frontier hash corrections at boundary siblings equal one-at-a-time insertion, across epochs")
  void frontierCasesEqualOneAtATimeInsertion(final String document, final boolean skip, final Position position,
      final boolean tiny) throws Exception {
    CountSeam.requireDiagnostics("TXN-903");
    final String name =
        "frontier-" + Integer.toHexString(document.hashCode()) + "-" + skip + "-" + position + "-" + tiny;
    // Enough copies to cross several storage epochs; with skip the copies are the forest's roots, which
    // the depth-3 array anchor accepts whatever their kind.
    final String repeated = "[" + (document + ",").repeat(200) + document + "]";
    if (tiny) {
      CountSeam.withProperty(CountSeam.RESERVATION_PROPERTY, "1", () -> assertEquivalent(Input.GSON, CountModel.JSON,
          CountModel.Settings.COUNTS_ROLLING, repeated, position, skip, name, StorageEpochTestSupport.IMPORT_BOUND));
    } else {
      assertEquivalent(Input.GSON, CountModel.JSON, CountModel.Settings.COUNTS_ROLLING, repeated, position, skip, name,
          StorageEpochTestSupport.IMPORT_BOUND);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // XML attribute and namespace contributions
  // ---------------------------------------------------------------------------------------------

  static Stream<Arguments> xmlCases() {
    return Stream.of(Arguments.of("<r a=\"v\"/>", "<r a=\"w\"/>"),
        Arguments.of("<p:r xmlns:p=\"urn:r\"/>", "<p:r xmlns:p=\"urn:s\"/>"),
        Arguments.of("<o xmlns:x=\"urn:x\" b=\"1\"><x:i c=\"2\" xmlns:y=\"urn:y\"/></o>",
            "<o xmlns:x=\"urn:z\" b=\"9\"><x:i c=\"2\" xmlns:y=\"urn:y\"/></o>"));
  }

  @ParameterizedTest
  @MethodSource("xmlCases")
  @CountPlanned(step = CountSteps.STREAMING, value = "TXN-903")
  @DisplayName("TXN-903: empty elements count 0 while their hashes include attribute and namespace contributions")
  void xmlAttributesAndNamespacesContributeToHashesNotCounts(final String first, final String varied) throws Exception {
    for (final Position position : positions(CountModel.XML)) {
      final String name = "xml-" + Integer.toHexString(first.hashCode()) + "-" + position;
      assertEquivalent(Input.GSON, CountModel.XML, CountModel.Settings.COUNTS_ROLLING, first, position, false, name, 0);
      assertEquivalent(Input.GSON, CountModel.XML, CountModel.Settings.COUNTS_ROLLING, varied, position, false,
          name + "-v", 0);
      final long firstHash = rootHash(temporary.resolve("actual-" + name));
      final long variedHash = rootHash(temporary.resolve("actual-" + name + "-v"));
      assertNotEquals(firstHash, variedHash, "a varied attribute value or namespace URI changes the hash");
    }
  }

  private static long rootHash(final Path directory) {
    final Path database = directory.resolve("xml-db");
    try (final Database<?> db = CountModel.XML.open(database);
        final ResourceSession<?, ?> session = CountModel.XML.session(db);
        final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      ((NodeCursor) reader).moveToDocumentRoot();
      return reader.getHash();
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A non-streamed edit in bulk mode between two imports
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.STREAMING, value = "TXN-903")
  @DisplayName("TXN-903: an edit elsewhere in bulk mode between two imports uses per-operation maintenance")
  void editInBulkModeBetweenImports(final CountModel model) throws Exception {
    for (final CountModel.Settings settings : CountModel.Settings.withCounts()) {
      final Path database =
          model.create(Files.createDirectories(temporary.resolve("bulk-" + model + settings)), settings);
      try (final Database<?> db = model.open(database);
          final ResourceSession<?, ?> session = model.session(db);
          final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, CountReference.host(model));
        writer.commit();
        CountSeam.invoke(writer, "setBulkInsertion", "TXN-903", CountSteps.STREAMING, new Class<?>[] {boolean.class},
            true);
        final long anchor = CountReference.moveToHostAnchor(writer);
        model.importAsFirstChild(writer, model == CountModel.JSON
            ? "[1,[2]]"
            : "<i><j/></i>");
        // The edit elsewhere: insert at the depth-2 container, not at the streaming frontier.
        CountModel.moveToTopLevel(writer);
        assertTrue(((NodeCursor) writer).moveToFirstChild());
        if (model == CountModel.JSON) {
          ((JsonNodeTrx) writer).insertNumberValueAsFirstChild(9);
        } else {
          ((XmlNodeTrx) writer).insertCommentAsFirstChild("edit");
        }
        assertTrue(writer.moveTo(anchor));
        model.importAsRightSibling(writer, model == CountModel.JSON
            ? "{\"a\":[3]}"
            : "<k>t</k>");
        CountSeam.invoke(writer, "setBulkInsertion", "TXN-903", CountSteps.STREAMING, new Class<?>[] {boolean.class},
            false);
        model.assertExact(writer, "bulk mode with an edit between imports");
        writer.commit();
      }
      model.assertEveryRevisionExactAfterColdReopen(database, "bulk-mode edit");
    }
  }

  // ---------------------------------------------------------------------------------------------
  // The bulk page assembler and the parallel importer
  // ---------------------------------------------------------------------------------------------

  static Stream<Arguments> bulkPaths() {
    return Stream.of(Arguments.of("assembler", 0), Arguments.of("parallel", 1), Arguments.of("parallel", 4));
  }

  @ParameterizedTest(name = "{0} workers={1}")
  @MethodSource("bulkPaths")
  @CountPlanned(step = CountSteps.STREAMING, value = "TXN-903")
  @DisplayName("TXN-903: the bulk assembler and parallel importer accept counts on with NONE and store exact counts")
  void bulkPathsMaintainCounts(final String path, final int workers) throws Exception {
    for (final Streaming corpus : new Streaming[] {Streaming.FLAT_SCALARS, Streaming.DEEP_OBJECTS,
        Streaming.MIXED_JSON}) {
      final String name = path + workers + corpus;
      final Path actual =
          CountModel.JSON.create(Files.createDirectories(temporary.resolve(name)), CountModel.Settings.COUNTS_NONE);
      try (final Database<?> db = CountModel.JSON.open(actual);
          final ResourceSession<?, ?> session = CountModel.JSON.session(db);
          final JsonNodeTrx writer = (JsonNodeTrx) session.beginNodeTrx()) {
        if (workers == 0) {
          BulkJsonTreeAssembler.assemble(writer, new StringReader(corpus.text()));
        } else {
          ParallelBulkJsonImporter.assemble(writer, new StringReader(corpus.text()), 4096, workers);
        }
        CountModel.JSON.assertExact(writer, name + " writer view");
        writer.commit();
      }
      final Path corpusDb = corpusResource(CountModel.JSON, corpus.text(), "ref-" + name);
      Databases.clearGlobalCaches();
      final Path reference = CountModel.JSON.create(Files.createDirectories(temporary.resolve("r-" + name)),
          CountModel.Settings.COUNTS_NONE);
      try (final Database<?> sourceDb = CountModel.JSON.open(corpusDb);
          final ResourceSession<?, ?> sourceSession = CountModel.JSON.session(sourceDb);
          final NodeReadOnlyTrx source = sourceSession.beginNodeReadOnlyTrx();
          final Database<?> refDb = CountModel.JSON.open(reference);
          final ResourceSession<?, ?> refSession = CountModel.JSON.session(refDb);
          final NodeTrx replayed = refSession.beginNodeTrx()) {
        ((NodeCursor) replayed).moveToDocumentRoot();
        CountReference.replay(CountModel.JSON, replayed, source, sourceRoots(source, false), Position.FIRST_CHILD);
        replayed.commit();
      }
      try (final Database<?> db = CountModel.JSON.open(actual);
          final ResourceSession<?, ?> session = CountModel.JSON.session(db);
          final NodeReadOnlyTrx imported = session.beginNodeReadOnlyTrx();
          final Database<?> refDb = CountModel.JSON.open(reference);
          final ResourceSession<?, ?> refSession = CountModel.JSON.session(refDb);
          final NodeReadOnlyTrx replayed = refSession.beginNodeReadOnlyTrx()) {
        CountReference.assertSameCountsAndHashes(CountModel.JSON, imported, replayed, false, name);
      }
      CountModel.JSON.assertEveryRevisionExactAfterColdReopen(actual, name);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // A parse error part-way
  // ---------------------------------------------------------------------------------------------

  @ParameterizedTest
  @EnumSource(CountModel.class)
  @CountPlanned(step = CountSteps.STREAMING, value = "TXN-903")
  @DisplayName("TXN-903: a parse error part-way leaves the transaction rollback-only and the previous counts intact")
  void parseErrorLeavesRollbackOnly(final CountModel model) throws Exception {
    final Path database = model.create(temporary, CountModel.Settings.COUNTS_NONE);
    try (final Database<?> db = model.open(database); final ResourceSession<?, ?> session = model.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        model.importAsFirstChild(writer, CountReference.host(model));
        writer.commit();
      }
      final Long2LongOpenHashMap committed;
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        committed = model.storedCounts(reader, model.expectedCounts(reader));
      }
      try (final NodeTrx writer = session.beginNodeTrx()) {
        CountReference.moveToHostAnchor(writer);
        final String broken = model == CountModel.JSON
            ? "[1,2,[3,{\"a\":"
            : "<i><j>t</j><k>";
        assertThrows(RuntimeException.class, () -> model.importAsFirstChild(writer, broken));
        assertThrows(RuntimeException.class, writer::commit, "the transaction is rollback-only after the failure");
        writer.rollback();
      }
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        assertEquals(committed, model.storedCounts(reader, model.expectedCounts(reader)));
        model.assertExact(reader, "the previous revision after a failed import");
      }
    }
  }
}
