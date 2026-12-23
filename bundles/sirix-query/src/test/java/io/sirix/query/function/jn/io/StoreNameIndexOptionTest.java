/*
 * [New BSD License]
 * Copyright (c) 2026, SirixDB Contributors
 * All rights reserved.
 */
package io.sirix.query.function.jn.io;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Numeric;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Sequence;
import io.sirix.JsonTestHelper;
import io.sirix.JsonTestHelper.PATHS;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexType;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.compiler.optimizer.PlanCache;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The {@code nameIndexes} member of the JSON store options object
 * (docs/STORE_LOAD_FUNCTIONS_SPEC.md#json-name-index-option, the query counterpart of REST-221):
 * every resource a store, load or replace call creates gets one name index per named field,
 * numbered as {@code jn:create-name-index} numbers it and built before the content's commit, so the
 * revision that holds the content holds the indexes and no revision holds an index without its
 * data. Each case is observed after a cold reopen; lookups go through {@code jn:find-name-index}
 * and {@code jn:scan-name-index} and are compared with the number of fields in the stored document.
 */
@DisplayName("jn:store/jn:load/jn:replace-resource nameIndexes option")
public final class StoreNameIndexOptionTest {

  private static final Path SIRIX_PATH = PATHS.PATH1.getFile();
  private static final String DB = "name-index-options-db";
  private static final String CONTROL_DB = "name-index-control-db";
  private static final String RES = "res";

  /** Two {@code year} fields and three {@code title} fields. */
  private static final String DOC =
      "[{\"year\":1999,\"title\":\"a\"},{\"year\":2001,\"title\":\"b\"},{\"title\":\"c\"}]";

  /** A different document: one {@code year} field, no {@code title}. */
  private static final String OTHER_DOC = "[{\"year\":2024}]";

  @TempDir
  Path sources;

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
  }

  @AfterEach
  void tearDown() {
    JsonTestHelper.deleteEverything();
    Databases.getGlobalBufferManager().clearAllCaches();
  }

  @Test
  @DisplayName("jn:store into a new database: one revision holds the content and the name index")
  void storeIntoANewDatabaseBuildsTheIndexInTheContentRevision() {
    query("jn:store('" + DB + "','" + RES + "','" + DOC + "', {\"nameIndexes\": [\"year\"]})");

    assertResource(DB, RES, 1, List.of("year"));
    assertEquals(List.of(controlIndexId(List.of("year")).get(0)), nameIndexIds(DB, RES),
        "numbered as jn:create-name-index numbers it");
    assertEquals(2, scanCount(DB, RES, "year"));
  }

  @Test
  @DisplayName("several fields: one index each, in array order, numbered as successive jn:create-name-index calls")
  void severalFieldsGetOneIndexEachInArrayOrder() {
    query("jn:store('" + DB + "','" + RES + "','" + DOC + "', {\"nameIndexes\": [\"title\", \"year\"]})");

    assertResource(DB, RES, 1, List.of("title", "year"));
    assertEquals(controlIndexId(List.of("title", "year")), nameIndexIds(DB, RES));
    assertEquals(3, scanCount(DB, RES, "title"));
    assertEquals(2, scanCount(DB, RES, "year"));
  }

  @Test
  @DisplayName("an index created with the content is maintained by a later update")
  void anIndexCreatedWithTheContentIsMaintainedByALaterUpdate() {
    query("jn:store('" + DB + "','" + RES + "','" + DOC + "', {\"nameIndexes\": [\"year\"]})");
    query("append json {\"year\": 1970} into jn:doc('" + DB + "','" + RES + "')");

    assertEquals(2, revision(DB, RES));
    assertEquals(3, scanCount(DB, RES, "year"));
  }

  @Test
  @DisplayName("jn:store into an existing database: the added resource has one revision with its index")
  void storeIntoAnExistingDatabase() {
    query("jn:store('" + DB + "','first','" + OTHER_DOC + "')");
    query("jn:store('" + DB + "','" + RES + "','" + DOC + "', {\"nameIndexes\": [\"year\"]})");

    assertResource(DB, RES, 1, List.of("year"));
    assertEquals(2, scanCount(DB, RES, "year"));
    assertResource(DB, "first", 1, List.of());
  }

  @Test
  @DisplayName("jn:store with several fragments, into a new and into an existing database: every resource has its index")
  void storeOfSeveralFragments() {
    query("jn:store('" + DB + "',(),('" + DOC + "','" + OTHER_DOC + "'), {\"nameIndexes\": [\"year\"]})");
    final List<String> created = resources(DB);
    assertEquals(2, created.size(), created.toString());

    query("jn:store('" + DB + "',(),('" + DOC + "','" + OTHER_DOC + "'), {\"nameIndexes\": [\"year\"]})");
    final List<String> all = resources(DB);
    assertEquals(4, all.size(), all.toString());
    int years = 0;
    for (final String resource : all) {
      assertResource(DB, resource, 1, List.of("year"));
      years += scanCount(DB, resource, "year");
    }
    assertEquals(2 * (2 + 1), years);
  }

  @Test
  @DisplayName("jn:load of one source and of several sources (parallel shards) into a new database")
  void loadIntoANewDatabase() throws IOException {
    final String one = source("one.json", DOC);
    query("jn:load('" + DB + "','" + RES + "','" + one + "', {\"nameIndexes\": [\"year\"]})");
    assertResource(DB, RES, 1, List.of("year"));
    assertEquals(2, scanCount(DB, RES, "year"));

    final String two = source("two.json", OTHER_DOC);
    query("jn:load('" + CONTROL_DB + "',(),('" + one + "','" + two + "'), {\"nameIndexes\": [\"year\"]})");
    final List<String> loaded = resources(CONTROL_DB);
    assertEquals(2, loaded.size(), loaded.toString());
    int years = 0;
    for (final String resource : loaded) {
      assertResource(CONTROL_DB, resource, 1, List.of("year"));
      years += scanCount(CONTROL_DB, resource, "year");
    }
    assertEquals(3, years);
  }

  @Test
  @DisplayName("jn:load of several sources into an existing database")
  void loadIntoAnExistingDatabase() throws IOException {
    query("jn:store('" + DB + "','first','" + OTHER_DOC + "')");
    query("jn:load('" + DB + "',(),('" + source("one.json", DOC) + "','" + source("two.json", OTHER_DOC)
        + "'), {\"nameIndexes\": [\"year\"]})");

    final List<String> all = resources(DB);
    assertEquals(3, all.size(), all.toString());
    for (final String resource : all) {
      assertResource(DB, resource, 1, "first".equals(resource)
          ? List.of()
          : List.of("year"));
    }
  }

  @ParameterizedTest(name = "from a source: {0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("jn:replace-resource(-from): one revision with exactly the requested indexes, none inherited")
  void replacementBuildsExactlyTheRequestedIndexes(final boolean fromSource) throws IOException {
    query("jn:store('" + DB + "','" + RES + "','" + OTHER_DOC + "', {\"nameIndexes\": [\"title\"]})");
    query("append json {\"year\": 1970} into jn:doc('" + DB + "','" + RES + "')");
    assertEquals(2, revision(DB, RES));

    final String input = fromSource
        ? source("replacement.json", DOC)
        : DOC;
    query("jn:replace-resource" + (fromSource
        ? "-from"
        : "") + "('" + DB + "','" + RES + "','" + input + "', {\"nameIndexes\": [\"year\"]})");

    assertResource(DB, RES, 1, List.of("year"));
    assertEquals(2, scanCount(DB, RES, "year"));
  }

  @Test
  @DisplayName("jn:store without content: the resource's first revision holds the definition, later inserts are indexed")
  void storeWithoutContent() {
    query("jn:store('" + DB + "','" + RES + "','', {\"nameIndexes\": [\"year\"]})");
    final int created = revision(DB, RES);
    assertEquals(1, created, "the definitions are committed as the resource's first revision");
    assertEquals(List.of("year"), indexedFields(DB, RES, created));

    // A query cannot append into a resource without a root item, so the content arrives through
    // the Java API, as a client's first insert would.
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(SIRIX_PATH.resolve(DB));
        JsonResourceSession session = database.beginResourceSession(RES);
        JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DOC), JsonNodeTrx.Commit.NO);
      wtx.commit();
    }
    assertEquals(2, scanCount(DB, RES, "year"));
  }

  @Test
  @DisplayName("jn:store without content and without index options commits no revision")
  void storeWithoutContentOrIndexesCommitsNothing() {
    query("jn:store('" + DB + "','" + RES + "','')");

    assertEquals(0, revision(DB, RES), "nothing was asked to be stored, so nothing is committed");
    assertEquals(List.of(), indexedFields(DB, RES, 0));
  }

  @Test
  @DisplayName("name indexes built at creation invalidate cached query plans, as jn:create-name-index does")
  void creationInvalidatesCachedPlans() {
    final long before = PlanCache.indexSchemaVersion();
    query("jn:store('" + DB + "','" + RES + "','" + DOC + "', {\"nameIndexes\": [\"year\"]})");

    assertTrue(PlanCache.indexSchemaVersion() > before,
        "plans compiled before the indexes existed must not be reused without them");
  }

  @Test
  @DisplayName("nameIndexes together with a valid-time configuration: one revision holds data, valid-time and name indexes")
  void nameIndexesWithValidTime() {
    final String data = "[{\"year\":1999,\"validFrom\":\"2020-01-01T00:00:00Z\",\"validTo\":\"2021-01-01T00:00:00Z\"}]";
    query("jn:store('" + DB + "','" + RES + "','" + data
        + "', {\"useConventionalValidTime\": true, \"nameIndexes\": [\"year\"]})");

    assertEquals(1, revision(DB, RES));
    assertEquals(List.of("year"), indexedFields(DB, RES, 1));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(SIRIX_PATH.resolve(DB));
        JsonResourceSession session = database.beginResourceSession(RES)) {
      assertEquals(1, session.getRtxIndexController(1).getIndexes().getNrOfIndexDefsWithType(IndexType.VALIDTIME));
    }
    assertEquals(1, scanCount(DB, RES, "year"));
  }

  @Test
  @DisplayName("an empty nameIndexes array creates no name index")
  void anEmptyArrayCreatesNoIndex() {
    query("jn:store('" + DB + "','" + RES + "','" + DOC + "', {\"nameIndexes\": []})");

    assertResource(DB, RES, 1, List.of());
  }

  @ParameterizedTest(name = "nameIndexes: {0}")
  @ValueSource(strings = {"\"year\"", "[1]", "[\"year\", 2]", "[\"\"]", "[\"year\", \"year\"]", "{\"a\": \"year\"}"})
  @DisplayName("a refused nameIndexes value names the option and creates nothing in a new database")
  void aRefusedValueCreatesNothing(final String value) {
    final QueryException refusal = assertThrows(QueryException.class,
        () -> query("jn:store('" + DB + "','" + RES + "','" + DOC + "', {\"nameIndexes\": " + value + "})"));
    assertTrue(String.valueOf(refusal.getMessage()).contains("nameIndexes"), refusal.getMessage());
    assertFalse(Files.exists(SIRIX_PATH.resolve(DB)), "a refused option must not create the database");
  }

  @ParameterizedTest(name = "nameIndexes: {0}")
  @ValueSource(strings = {"[\"\"]", "[\"year\", \"year\"]"})
  @DisplayName("a refused nameIndexes value leaves an existing database and resource unchanged")
  void aRefusedValueLeavesAnExistingDatabaseUnchanged(final String value) {
    query("jn:store('" + DB + "','" + RES + "','" + OTHER_DOC + "')");

    assertThrows(QueryException.class,
        () -> query("jn:store('" + DB + "','added','" + DOC + "', {\"nameIndexes\": " + value + "})"));
    assertThrows(QueryException.class,
        () -> query("jn:replace-resource('" + DB + "','" + RES + "','" + DOC + "', {\"nameIndexes\": " + value + "})"));

    assertEquals(List.of(RES), resources(DB));
    assertResource(DB, RES, 1, List.of());
    assertEquals(1, scanCountWithoutIndex(DB, RES));
  }

  // ---------------------------------------------------------------------------------------------

  /**
   * The ids {@code jn:create-name-index} gives the fields on a fresh resource holding the same
   * document, one call per field in order: the numbering oracle.
   */
  private static List<Integer> controlIndexId(final List<String> fields) {
    query("jn:store('" + CONTROL_DB + "','" + RES + "','" + DOC + "')");
    for (final String field : fields) {
      query("let $doc := jn:doc('" + CONTROL_DB + "','" + RES + "') let $stats := jn:create-name-index($doc, '" + field
          + "') return sdb:commit($doc)");
    }
    return nameIndexIds(CONTROL_DB, RES);
  }

  private static void assertResource(final String db, final String resource, final int revisions,
      final List<String> fields) {
    final int mostRecent = revision(db, resource);
    assertEquals(revisions, mostRecent, db + "/" + resource + ": revision count");
    assertEquals(fields, indexedFields(db, resource, mostRecent),
        db + "/" + resource + ": the content revision must hold exactly the requested name indexes");
  }

  private static int revision(final String db, final String resource) {
    Databases.getGlobalBufferManager().clearAllCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(SIRIX_PATH.resolve(db));
        JsonResourceSession session = database.beginResourceSession(resource)) {
      return session.getMostRecentRevisionNumber();
    }
  }

  /** The included field of each name index at {@code revision}, in index-number order. */
  private static List<String> indexedFields(final String db, final String resource, final int revision) {
    final TreeMap<Integer, String> byId = new TreeMap<>();
    for (final IndexDef indexDef : nameIndexDefs(db, resource, revision)) {
      final Set<QNm> included = indexDef.getIncluded();
      assertEquals(1, included.size(), "each requested index is restricted to one field");
      byId.put(indexDef.getID(), included.iterator().next().getLocalName());
    }
    return new ArrayList<>(byId.values());
  }

  private static List<Integer> nameIndexIds(final String db, final String resource) {
    final List<Integer> ids = new ArrayList<>();
    for (final IndexDef indexDef : nameIndexDefs(db, resource, revision(db, resource))) {
      ids.add(indexDef.getID());
    }
    ids.sort(null);
    return ids;
  }

  private static List<IndexDef> nameIndexDefs(final String db, final String resource, final int revision) {
    Databases.getGlobalBufferManager().clearAllCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(SIRIX_PATH.resolve(db));
        JsonResourceSession session = database.beginResourceSession(resource)) {
      final List<IndexDef> defs = new ArrayList<>();
      for (final IndexDef indexDef : session.getRtxIndexController(revision).getIndexes().getIndexDefs()) {
        if (indexDef.getType() == IndexType.NAME) {
          defs.add(indexDef);
        }
      }
      return defs;
    }
  }

  private static List<String> resources(final String db) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(SIRIX_PATH.resolve(db))) {
      final List<String> names = new ArrayList<>();
      for (final Path resource : database.listResources()) {
        names.add(resource.getFileName().toString());
      }
      names.sort(null);
      return names;
    }
  }

  /** How many {@code field} keys the resource's name index answers for. */
  private static int scanCount(final String db, final String resource, final String field) {
    return count("let $doc := jn:doc('" + db + "','" + resource + "') return fn:count(jn:scan-name-index($doc, "
        + "jn:find-name-index($doc, '" + field + "'), '" + field + "'))");
  }

  /** How many {@code year} keys the resource holds, counted without an index. */
  private static int scanCountWithoutIndex(final String db, final String resource) {
    return count("fn:count(for $o in jn:doc('" + db + "','" + resource + "')[] where fn:exists($o.year) return $o)");
  }

  private static int count(final String query) {
    Databases.getGlobalBufferManager().clearAllCaches();
    try (var store = BasicJsonDBStore.newBuilder().location(SIRIX_PATH).build();
        var ctx = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      final Sequence result = new Query(chain, query).evaluate(ctx);
      try (Iter items = result.iterate()) {
        return ((Numeric) items.next()).intValue();
      }
    }
  }

  private static void query(final String query) {
    try (var store = BasicJsonDBStore.newBuilder().location(SIRIX_PATH).build();
        var ctx = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, query).evaluate(ctx);
    }
    Databases.getGlobalBufferManager().clearAllCaches();
  }

  private String source(final String name, final String content) throws IOException {
    return Files.writeString(sources.resolve(name), content).toUri().toString();
  }
}
