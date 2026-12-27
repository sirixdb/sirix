package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Create the index before insertion so queries see incremental splits, including a leaf spanning a
 * to v.
 */
final class HOTAbsentBoundQueryTest {
  @TempDir
  Path directory;

  @Test
  void rangeAfterJsoniqAppend() throws Exception {
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      run(context, chain, "jn:store('b','r','[[\"a\",\"v\"]]')");
      run(context, chain, """
          let $d := jn:doc('b','r')
          let $i := jn:create-cas-index($d,'xs:string','/[]/[]')
          return sdb:commit($d)
          """);
      run(context, chain, """
          append json [for $i in 1 to 513 return concat(if ($i mod 2) then 'X' else 'P',$i), 'x']
          into jn:doc('b','r')
          """);
      final String plain = run(context, new CompileChain(), """
          for $a in jn:doc('b','r')[] for $s in $a[] where $s ge 'h' and $s le 'w' return $s
          """);
      assertEquals("\"v\"", plain);
      assertEquals(plain, run(context, chain, """
          jn:scan-cas-index-range(jn:doc('b','r'),0,'h','w',true(),true(),'/[]/[]')
          """));
    }
  }

  @Test
  void jsonRangeAgreesWithTraversal() throws Exception {
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      final var db = store.create("bounds").getDatabase();
      db.createResource(ResourceConfiguration.newBuilder("res").build());
      try (var session = db.beginResourceSession("res"); var trx = session.beginNodeTrx()) {
        final var def = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(parse("/[]/title", PathParser.Type.JSON)), 0,
            IndexDef.DbType.JSON);
        final var path =
            IndexDefs.createPathIdxDef(Set.of(parse("/[]/title", PathParser.Type.JSON)), 0, IndexDef.DbType.JSON);
        final var name = IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON);
        session.getWtxIndexController(trx.getRevisionNumber()).createIndexes(Set.of(def, path, name), trx);
        final var json = new StringBuilder("[{\"title\":\"a\"},{\"title\":\"v\"}");
        for (int i = 0; i < 513; i++) {
          json.append(",{\"title\":\"").append((char) ('P' + i % 11)).append(i).append("\"}");
        }
        json.append(",{\"title\":\"x\"}]");
        new JsonShredder.Builder(trx, JsonShredder.createStringReader(json.toString()),
            InsertPosition.AS_FIRST_CHILD).build().call();
        trx.commit();
      }
      final String head = "let $d := jn:doc('bounds','res') ";
      final String count = run(context, new CompileChain(), head + "return count($d[].title)");
      assertEquals("516", count);
      assertEquals(count, run(context, chain, head + "return count(jn:scan-path-index($d,0,'/[]/title'))"));
      assertEquals(count,
          run(context, chain, head + "return count(jn:scan-name-index($d,jn:find-name-index($d,'title'),'title'))"));
      final String plain = run(context, new CompileChain(),
          head + "for $o in $d[] where $o.title ge 'h' and $o.title le 'w' return string($o.title)");
      assertEquals("\"v\"", plain);
      assertEquals(plain,
          run(context, chain, head + "return string(jn:scan-cas-index-range($d,0,'h','w',true(),true(),'/[]/title'))"));
    }
  }

  @Test
  void xmlRangeAgreesWithTraversal() throws Exception {
    try (var store = BasicXmlDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithNodeStore(store);
        var chain = SirixCompileChain.createWithNodeStore(store)) {
      final var db = store.create("bounds").getDatabase();
      db.createResource(ResourceConfiguration.newBuilder("res").build());
      try (var session = db.beginResourceSession("res"); var trx = session.beginNodeTrx()) {
        final var def = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(parse("/r/title", PathParser.Type.XML)), 0,
            IndexDef.DbType.XML);
        final var path =
            IndexDefs.createPathIdxDef(Set.of(parse("/r/title", PathParser.Type.XML)), 0, IndexDef.DbType.XML);
        final var name = IndexDefs.createNameIdxDef(0, IndexDef.DbType.XML);
        session.getWtxIndexController(trx.getRevisionNumber()).createIndexes(Set.of(def, path, name), trx);
        final var xml = new StringBuilder("<r><title>a</title><title>v</title>");
        for (int i = 0; i < 513; i++) {
          xml.append("<title>").append((char) ('P' + i % 11)).append(i).append("</title>");
        }
        xml.append("<title>x</title></r>");
        new XmlShredder.Builder(trx, XmlShredder.createStringReader(xml.toString()),
            InsertPosition.AS_FIRST_CHILD).build().call();
        trx.commit();
      }
      final String head = "let $d := xn:doc('bounds','res') ";
      final String count = run(context, new CompileChain(), head + "return count($d/r/title)");
      assertEquals("516", count);
      assertEquals(count, run(context, chain, head + "return count(xn:scan-path-index($d,0,'/r/title'))"));
      assertEquals(count, run(context, chain,
          head + "return count(xn:scan-name-index($d,xn:find-name-index($d,xs:QName('title')),xs:QName('title')))"));
      final String plain = run(context, new CompileChain(),
          head + "for $n in $d/r/title where string($n) ge 'h' and string($n) le 'w' return string($n)");
      assertEquals("v", plain);
      assertEquals(plain,
          run(context, chain, head + "return string(xn:scan-cas-index-range($d,0,'h','w',true(),true(),'/r/title'))"));
    }
  }

  private static String run(final SirixQueryContext context, final CompileChain chain, final String query) {
    final StringWriter output = new StringWriter();
    try (PrintWriter writer = new PrintWriter(output)) {
      new Query(chain, query).serialize(context, writer);
    }
    return output.toString();
  }
}
