/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.brackit.query.Query;
import io.brackit.query.compiler.CompileChain;
import io.sirix.access.Databases;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDocumentParser;
import io.sirix.spec.Verifies;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Queries over a document whose names have equal hashes, or whose namespace has the hash of the
 * empty text, after the process forgot everything but the stored bytes (FMT-504).
 */
final class CollidingXmlNamesQueryTest {

  @TempDir
  Path directory;

  /**
   * Each row: a document, the namespace declared for q, and the names of its root, child and
   * attribute.
   */
  @ParameterizedTest
  @CsvSource({"<p:a xmlns:p=\"f5a5a608\" y=\"1\"><b>t</b></p:a>,f5a5a608,q:a,b,y",
      "<Aa:BB xmlns:Aa=\"u\" Aa:BB=\"1\"><Aa:C><b/></Aa:C></Aa:BB>,u,q:BB,q:C,q:BB",
      "<r xmlns:Aa=\"u\" y=\"1\"><Aa:BB/></r>,u,r,q:BB,y"})
  @Verifies("FMT-504")
  void aQueryFindsTheNodesByTheirNames(final String document, final String uri, final String root, final String child,
      final String attribute) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      store.create("names", "data", new XmlDocumentParser(document));
      run(context, chain,
          "let $d := xn:doc('names','data') let $p := xn:create-path-index($d,()) let $c := xn:create-cas-index($d,'xs:string')"
              + " let $n := xn:create-name-index($d,()) return sdb:commit($d)");
    }
    Databases.clearGlobalCaches();
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build();
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      final String head = "declare namespace q='" + uri + "'; let $d := xn:doc('names','data') return ";
      for (final CompileChain compiler : List.of(new CompileChain(), chain)) {
        assertAll(() -> assertEquals("1", run(context, compiler, head + "count($d/" + root + ")"), "child step"),
            () -> assertEquals("1", run(context, compiler, head + "count($d//" + child + ")"), "descendant step"),
            () -> assertEquals("1", run(context, compiler, head + "count($d/" + root + "/" + child + ")"), "path"),
            () -> assertEquals("1", run(context, compiler, head + "count($d/" + root + "/@" + attribute + ")"),
                "attribute"));
      }
    }
  }

  private static String run(final SirixQueryContext context, final CompileChain chain, final String query) {
    final StringWriter output = new StringWriter();
    try (final PrintWriter writer = new PrintWriter(output)) {
      new Query(chain, query).serialize(context, writer);
    }
    return output.toString();
  }
}
