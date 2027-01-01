package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.scan.SirixVectorizedExecutor;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * TXN-404 for a process that has answered for a revision, truncates it away and commits again: the
 * commit that takes the number is answered from its own records. Each question is asked at revision
 * 2 before the truncation, so that whatever the process remembers about "revision 2" is warm.
 */
final class ReissuedRevisionAnswersTest {

  private static final String DB = "reissued";
  private static final String RESOURCE = "rows";

  @TempDir
  java.nio.file.Path directory;

  /** The count of a member is answered from the path statistics, which are kept with the paths. */
  @Test
  @Verifies("TXN-404")
  void aCountOfAFieldIsThatOfTheNewRevision() {
    try (Json json = new Json("[{\"a\":[1]}]")) {
      json.append("{\"a\":[2]}");
      final String count = "count(for $r in jn:doc('reissued','rows',2)[] return $r.a)";
      assertEquals("2", json.run(count));
      assertEquals(2, countOfA(json.session));

      json.truncateTo(1);
      json.append("{\"a\":[2]}", "{\"a\":[3]}", "{\"a\":[4]}");

      assertEquals("4", json.run(count));
      assertEquals(4, countOfA(json.session));
    }
  }

  @Test
  @Verifies("TXN-404")
  void thePathsOfJsonAreThoseOfTheNewRevision() {
    try (Json json = new Json("[{\"a\":1}]")) {
      json.append("{\"old\":2}");
      assertEquals(Map.of("/[]", 1L, "/[]/a", 1L, "/[]/old", 1L), paths(json.session));

      json.truncateTo(1);
      json.append("{\"new\":2}", "{\"new\":3}");

      assertEquals(Map.of("/[]", 1L, "/[]/a", 1L, "/[]/new", 2L), paths(json.session));
    }
  }

  /** The index exists since revision 1, so both revisions with the number 2 are asked through it. */
  @Test
  @Verifies("TXN-404")
  void aPathFilterFindsTheRecordsOfTheNewRevision() {
    try (Json json = new Json("[{\"a\":1}]")) {
      json.createPathIndex();
      assertEquals(2, json.session.getMostRecentRevisionNumber());
      json.append("{\"old\":2}");
      assertEquals("1", json.scanPath("/[]/old"));
      assertEquals("0", json.scanPath("/[]/new"));

      json.truncateTo(2);
      json.append("{\"new\":2}", "{\"new\":3}");

      assertEquals("0", json.scanPath("/[]/old"));
      assertEquals("2", json.scanPath("/[]/new"));
    }
  }

  /**
   * The optimizer chooses an index from the definitions of a revision, and the chain keeps the plan.
   * The removed revision had an index that the new one does not have, or has for another path.
   */
  @ParameterizedTest
  @EnumSource(value = IndexType.class, names = {"PATH", "CAS", "NAME"})
  @Verifies("TXN-404")
  void aQueryDoesNotUseAnIndexOfTheRemovedRevision(final IndexType type) {
    for (final boolean another : new boolean[] {false, true}) {
      try (Json json = new Json("[{\"a\":1,\"b\":5}]", "rows" + another)) {
        json.createIndex(type, "a");
        json.append("{\"a\":1,\"b\":6}");
        final String byPath = "count(jn:doc('reissued','rows" + another + "')[].a)";
        final String byValue = "count(for $r in jn:doc('reissued','rows" + another + "')[] where $r.a eq 1 return $r)";
        final String byFilter = "count(jn:doc('reissued','rows" + another + "')[][?$$.a eq 1].b)";
        for (final String query : new String[] {byPath, byValue, byFilter}) {
          assertEquals("2", json.run(query), query);
        }

        json.truncateTo(1);
        if (another) {
          json.createIndex(type, "b");
        } else {
          json.append("{\"b\":1}");
        }
        json.append("{\"a\":1,\"b\":1}", "{\"a\":1,\"b\":1}");

        for (final String query : new String[] {byPath, byValue, byFilter}) {
          assertEquals("3", json.run(query), query);
        }
      }
    }
  }

  @Test
  @Verifies("TXN-404")
  void thePathsAndNamesOfXmlAreThoseOfTheNewRevision() {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory.resolve(DB)));
    try (var store = BasicXmlDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithNodeStore(store);
        var chain = SirixCompileChain.createWithNodeStore(store);
        var database = Databases.openXmlDatabase(directory.resolve(DB))) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build());
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        commitElements(session, "a");
        commitElements(session, "old");
        final String names = "let $d := xn:doc('reissued','rows',2) return string-join("
            + "for $e in $d/root/* return local-name($e), ' ')";
        assertEquals("old a", run(chain, context, names));
        assertEquals(Map.of("/root", 1L, "/root/a", 1L, "/root/old", 1L), paths(session));

        try (XmlNodeTrx writer = session.beginNodeTrx()) {
          TruncationBesideReaders.truncate(writer, 1, session,
              store.lookup(DB).getDatabase().beginResourceSession(RESOURCE));
        }
        commitElements(session, "new", "new");

        assertEquals(Map.of("/root", 1L, "/root/a", 1L, "/root/new", 2L), paths(session));
        assertEquals("new new a", run(chain, context, names));
        assertEquals("2", run(chain, context, "count(xn:doc('reissued','rows',2)/root/new)"));
        assertEquals("0", run(chain, context, "count(xn:doc('reissued','rows',2)/root/old)"));
      }
    }
  }

  /** A fresh executor: what it answers comes from the process, not from its own memory. */
  private static long countOfA(final JsonResourceSession session) {
    final SirixVectorizedExecutor executor = new SirixVectorizedExecutor(session, 2, 1);
    try {
      return ((Int64) executor.executeAggregate(null, new String[] {"[]"}, "count", "a")).longValue();
    } finally {
      executor.close();
    }
  }

  private static void commitElements(final XmlResourceSession session, final String... names) {
    try (XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      if (!writer.moveToFirstChild()) {
        writer.insertElementAsFirstChild(new QNm("root"));
      }
      for (final String name : names) {
        writer.insertElementAsFirstChild(new QNm(name));
        writer.moveToParent();
      }
      writer.commit();
    }
  }

  /** The paths of revision 2 and how many records each one has. */
  private static Map<String, Long> paths(final ResourceSession<?, ?> session) {
    final Map<String, Long> paths = new TreeMap<>();
    try (PathSummaryReader summary = session.openPathSummary(2)) {
      final var axis = new DescendantAxis(summary);
      while (axis.hasNext()) {
        axis.nextLong();
        paths.put(String.valueOf(summary.getPath()), summary.getReferences());
      }
    }
    return paths;
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (PrintStream printer = new PrintStream(out, true, StandardCharsets.UTF_8)) {
      new Query(chain, query).serialize(context, printer);
    }
    return out.toString(StandardCharsets.UTF_8).trim();
  }

  /** One process with a store, a compile chain and a session that live through the truncation. */
  private final class Json implements AutoCloseable {
    private final BasicJsonDBStore store;
    private final SirixQueryContext context;
    private final SirixCompileChain chain;
    private final Database<JsonResourceSession> database;
    private final JsonResourceSession session;

    private Json(final String document) {
      this(document, RESOURCE);
    }

    private Json(final String document, final String resource) {
      if (!Databases.existsDatabase(directory.resolve(DB))) {
        Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve(DB)));
      }
      store = BasicJsonDBStore.newBuilder().location(directory).build();
      context = SirixQueryContext.createWithJsonStore(store);
      chain = SirixCompileChain.createWithJsonStore(store);
      database = Databases.openJsonDatabase(directory.resolve(DB));
      database.createResource(
          ResourceConfiguration.newBuilder(resource).buildPathSummary(true).buildPathStatistics(true).build());
      session = database.beginResourceSession(resource);
      try (JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
        writer.commit();
      }
    }

    private void append(final String... records) {
      try (JsonNodeTrx writer = session.beginNodeTrx()) {
        for (final String record : records) {
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(record), JsonNodeTrx.Commit.NO);
        }
        writer.commit();
      }
    }

    /** An index over every path, committed as a revision of its own. */
    private void createPathIndex() {
      commitIndex(IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON));
    }

    /** An index of one member of the records, committed as a revision of its own. */
    private void createIndex(final IndexType type, final String member) {
      final Set<Path<QNm>> paths = Set.of(Path.parse("/[]/" + member, PathParser.Type.JSON));
      commitIndex(switch (type) {
        case PATH -> IndexDefs.createPathIdxDef(paths, 0, IndexDef.DbType.JSON);
        case CAS -> IndexDefs.createCASIdxDef(false, Type.INR, paths, 0, IndexDef.DbType.JSON);
        default -> IndexDefs.createSelectiveNameIdxDef(Set.of(new QNm(member)), 0, IndexDef.DbType.JSON);
      });
    }

    private void commitIndex(final IndexDef definition) {
      try (JsonNodeTrx writer = session.beginNodeTrx()) {
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(definition), writer);
        writer.commit();
      }
    }

    private String run(final String query) {
      return ReissuedRevisionAnswersTest.run(chain, context, query);
    }

    private String scanPath(final String path) {
      return run("let $d := jn:doc('reissued','rows') return count(jn:scan-path-index($d, 0, '" + path + "'))");
    }

    private void truncateTo(final int revision) {
      try (JsonNodeTrx writer = session.beginNodeTrx()) {
        TruncationBesideReaders.truncate(writer, revision, session,
            store.lookup(DB).getDatabase().beginResourceSession(session.getResourceConfig().getName()));
      }
      assertEquals(revision, session.getMostRecentRevisionNumber());
    }

    @Override
    public void close() {
      session.close();
      database.close();
      chain.close();
      context.close();
      store.close();
    }
  }
}
