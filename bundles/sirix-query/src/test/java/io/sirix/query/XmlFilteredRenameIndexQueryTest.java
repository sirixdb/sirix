package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class XmlFilteredRenameIndexQueryTest {
  @TempDir
  Path directory;

  @Test
  @Verifies("TXN-913")
  void filteredPathIndexAfterAnExclusivePathIsRenamed() throws Exception {
    try (var store = BasicXmlDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithNodeStore(store);
        var chain = SirixCompileChain.createWithNodeStore(store)) {
      final var db = store.create("rename").getDatabase();
      db.createResource(ResourceConfiguration.newBuilder("res").build());
      try (var session = db.beginResourceSession("res"); var trx = session.beginNodeTrx()) {
        final var controller = session.getWtxIndexController(trx.getRevisionNumber());
        final var path = Set.of(parse("/r/a/x", PathParser.Type.XML));
        controller.createIndexes(Set.of(IndexDefs.createPathIdxDef(path, 0, IndexDef.DbType.XML)), trx);
        new XmlShredder.Builder(trx, XmlShredder.createStringReader("<r><b><x/></b></r>"),
            InsertPosition.AS_FIRST_CHILD).build().call();
        trx.moveToDocumentRoot();
        assertTrue(trx.moveToFirstChild());
        assertTrue(trx.moveToFirstChild());
        final long before = trx.getPathNodeKey();
        trx.setName(new QNm("a"));
        assertEquals(before, trx.getPathNodeKey());
        controller.createIndexes(Set.of(IndexDefs.createPathIdxDef(path, 1, IndexDef.DbType.XML)), trx);
        trx.commit();
      }

      final String head = "let $d := xn:doc('rename','res') ";
      assertAll(
          () -> assertEquals("1", run(context, new CompileChain(), head + "return count($d/r/a/x)")),
          () -> assertEquals("1", run(context, chain, head + "return count(xn:scan-path-index($d,1,'/r/a/x'))")),
          () -> assertEquals("1", run(context, chain, head + "return count(xn:scan-path-index($d,0,'/r/a/x'))")));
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
