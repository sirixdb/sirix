/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.compiler.CompileChain;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.PrintStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Steps from elements that a query has constructed, in a program that also has a store. */
@Verifies("QRY-953")
final class ConstructedNodeStepsTest {

  private static final String ELEMENT = "<r><a k=\"1\"><c/></a><b><a k=\"2\"/>t</b><d/></r>";

  @TempDir
  Path directory;

  private static String text(final CompileChain chain, final SirixQueryContext context, final String query) {
    final var out = new ByteArrayOutputStream();
    new Query(chain, query).serialize(context, new PrintStream(out, true, StandardCharsets.UTF_8));
    return out.toString(StandardCharsets.UTF_8);
  }

  @ParameterizedTest(name = "{0}")
  @DisplayName("each axis from a constructed element, with a name, a kind and any node")
  @CsvSource(delimiter = '|',
      value = {"$r/a/@k/string() | 1", "$r/a | <a k=\"1\"><c/></a>", "count($r/node()) | 3", "count($r//a) | 2",
          "count($r//node()) | 6", "count($r/descendant::node()) | 6", "count($r/descendant-or-self::r) | 1",
          "count($r/descendant-or-self::node()) | 7", "$r/a/c/parent::a/@k/string() | 1",
          "count($r/a/c/parent::node()) | 1", "count($r/a/c/ancestor::r) | 1", "count($r/a/c/ancestor::node()) | 2",
          "count($r/a/c/ancestor-or-self::c) | 1", "count($r/a/c/ancestor-or-self::node()) | 3",
          "count($r/a/following-sibling::b) | 1", "count($r/a/following-sibling::node()) | 2",
          "count($r/d/preceding-sibling::a) | 1", "count($r/d/preceding-sibling::node()) | 2",
          "count($r/a/following::a) | 1", "count($r/a/following::node()) | 4", "count($r/d/preceding::a) | 2",
          "count($r/d/preceding::node()) | 5", "$r/b/text() | t", "count($r/a/self::a) | 1"})
  void step(final String path, final String expected) {
    try (var store = BasicXmlDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithNodeStore(store);
        var chain = SirixCompileChain.createWithNodeStore(store)) {
      final String query = "let $r := " + ELEMENT + " return " + path;
      assertEquals(expected, text(chain, context, query));
      assertEquals(expected, text(new CompileChain(), context, query));
    }
  }

  @Test
  @DisplayName("one path over stored and constructed elements")
  void storedAndConstructedElements() {
    try (var store = BasicXmlDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithNodeStore(store);
        var chain = SirixCompileChain.createWithNodeStore(store)) {
      new Query(chain, "xn:store('x','r'," + ELEMENT + ")").evaluate(context);
      assertEquals("1 2 1 2",
          text(chain, context, "for $r in (xn:doc('x','r')/r, " + ELEMENT + ") return $r//a/@k/string()"));
      assertEquals("2", text(chain, context, "<n>{xn:doc('x','r')/r/b}</n>/b/a/@k/string()"));
    }
  }
}
