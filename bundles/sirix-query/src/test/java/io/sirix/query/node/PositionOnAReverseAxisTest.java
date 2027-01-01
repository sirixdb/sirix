/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Positions and order on the axes that go back from a stored node. */
@Verifies("QRY-954")
final class PositionOnAReverseAxisTest {

  /** Each element has its number in document order. */
  private static final String DOCUMENT =
      "<p n=\"1\"><p n=\"2\"><q n=\"3\"/></p><p n=\"4\"><q n=\"5\"/></p><p n=\"6\"><q n=\"7\"/><!--c--><c n=\"8\" k=\"v\"/></p></p>";

  @TempDir
  Path directory;

  /** The context node is the element 8. */
  @ParameterizedTest(name = "{0}")
  @DisplayName("a position counts back from the context node, and the result is in document order")
  @CsvSource(delimiter = '|',
      value = {"ancestor::* | 1 6", "ancestor::*[1] | 6", "ancestor::*[2] | 1", "ancestor::*[3] |",
          "ancestor::*[last()] | 1", "ancestor::*[position() = 1] | 6", "ancestor::p[1] | 6", "ancestor::node()[1] | 6",
          "ancestor::element()[2] | 1", "ancestor-or-self::* | 1 6 8", "ancestor-or-self::*[1] | 8",
          "ancestor-or-self::*[2] | 6", "ancestor-or-self::*[last()] | 1", "preceding::* | 2 3 4 5 7",
          "preceding::*[1] | 7", "preceding::*[2] | 5", "preceding::p[1] | 4", "preceding::p[last()] | 2",
          "preceding::node()[2] | 7", "preceding::q[position() lt 3] | 5 7", "preceding::*[@n = '3'] | 3",
          "preceding-sibling::* | 7", "preceding-sibling::node()[2] | 7", "../preceding-sibling::* | 2 4",
          "../preceding-sibling::*[1] | 4", "../preceding-sibling::*[last()] | 2", "@k/ancestor::*[1] | 8",
          "@k/preceding::*[1] | 7", "ancestor::*[1]/preceding::q[1] | 5", "ancestor::*[2]/ancestor::* |",
          "../../preceding::* |"})
  void position(final String path, final String expected) {
    for (final boolean deweyIds : new boolean[] {true, false}) {
      try (
          var store =
              BasicXmlDBStore.newBuilder().location(directory.resolve("" + deweyIds)).storeDeweyIds(deweyIds).build();
          var context = SirixQueryContext.createWithNodeStore(store);
          var chain = SirixCompileChain.createWithNodeStore(store)) {
        store.create("x", "r", new DocumentParser(DOCUMENT));
        final var out = new ByteArrayOutputStream();
        // The steps of XQuery take predicates.
        new Query(chain,
            "xquery version \"1.0\"; for $x in xn:doc('x','r')//c/" + path + " return $x/@n/string()").serialize(
                context, new PrintStream(out, true, StandardCharsets.UTF_8));
        assertEquals(expected == null
            ? ""
            : expected, out.toString(StandardCharsets.UTF_8));
      }
    }
  }
}
