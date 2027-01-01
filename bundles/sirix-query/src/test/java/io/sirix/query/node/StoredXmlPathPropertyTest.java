/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.ShrinkingMode;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Random paths of several steps over a stored document and over the same document constructed by
 * the query. Each node carries its number in document order, so that the answer itself shows a node
 * that comes twice or too late.
 */
final class StoredXmlPathPropertyTest {

  private static final int QUERIES_PER_DOCUMENT = Integer.getInteger("sirix.paths.queries", 60);

  private static final List<String> AXES =
      List.of("child", "child", "child", "descendant", "descendant-or-self", "parent", "ancestor", "ancestor-or-self",
          "following-sibling", "preceding-sibling", "following", "preceding", "following", "preceding", "self");
  private static final List<String> TESTS =
      List.of("node()", "node()", "node()", "node()", "*", "*", "*", "e", "e", "f", "text()", "comment()");

  private static final List<String> PREDICATES =
      List.of("[1]", "[2]", "[last()]", "[position() lt 3]", "[position() = last() - 1]", "[@k]", "[node()][1]");

  /** The number of a node in document order; the document node has none. */
  private static final String NUMBER =
      "(if ($x instance of element()) then $x/@id/string() else if ($x instance of document-node()) then '0' "
          + "else if (name($x) eq 'id') then string(xs:integer($x) + 1) else string($x))";

  @Provide
  Arbitrary<Long> seeds() {
    return Arbitraries.longs();
  }

  @Property(tries = 20, shrinking = ShrinkingMode.OFF)
  @Verifies("QRY-953")
  @Verifies("QRY-954")
  @Label("a path gives each node once and in document order, stored or not, with and without Dewey IDs")
  void aPathOverAStoredDocument(@ForAll("seeds") final long seed) throws IOException {
    final Random random = new Random(seed);
    final String document = new Document(random).text;
    final List<String> queries = new ArrayList<>();
    for (int i = 0; i < QUERIES_PER_DOCUMENT; i++) {
      queries.add(query(random));
    }
    final List<String> expected = new ArrayList<>();
    final List<String> differences = new ArrayList<>();
    for (final boolean deweyIds : new boolean[] {true, false}) {
      final Path directory = Files.createTempDirectory("sirix-xml-paths-");
      try (var store = BasicXmlDBStore.newBuilder().location(directory).storeDeweyIds(deweyIds).build();
          var context = SirixQueryContext.createWithNodeStore(store);
          var chain = SirixCompileChain.createWithNodeStore(store)) {
        store.create("x", "r", new DocumentParser(document));
        for (int i = 0; i < queries.size(); i++) {
          final String query = queries.get(i);
          if (deweyIds) {
            expected.add(
                text(new CompileChain(), context, query.replace("DOC", "document {" + constructor(document) + "}")));
          }
          final String actual = text(chain, context, query.replace("DOC", "xn:doc('x','r')"));
          if (!actual.equals(expected.get(i)) || !query.contains("<<") && !isAscending(actual)) {
            differences.add("\n" + query + "\n  constructed " + expected.get(i) + "\n  stored      " + actual);
          }
        }
      } finally {
        SirixFiles.recursiveRemove(directory);
      }
    }
    assertEquals(List.of(), differences, () -> "seed " + seed + " " + document);
  }

  private static boolean isAscending(final String numbers) {
    int last = -1;
    for (final String number : numbers.isEmpty()
        ? new String[0]
        : numbers.split(" ")) {
      final int next = Integer.parseInt(number);
      if (next <= last) {
        return false;
      }
      last = next;
    }
    return true;
  }

  private static String text(final CompileChain chain, final SirixQueryContext context, final String query) {
    final var out = new ByteArrayOutputStream();
    new Query(chain, query).serialize(context, new PrintStream(out, true, StandardCharsets.UTF_8));
    return out.toString(StandardCharsets.UTF_8);
  }

  /** The nodes beside the root element are items of their own in the constructor of a document. */
  private static String constructor(final String document) {
    return document.replaceFirst("^(<!--\\d+-->)", "$1,").replaceFirst("(<!--\\d+-->)$", ",$1");
  }

  private static String query(final Random random) {
    // The steps of XQuery take predicates.
    final String start = "xquery version \"1.0\"; let $d := DOC" + switch (random.nextInt(3)) {
      case 0 -> "";
      case 1 -> "//e";
      default -> "/*/node()";
    } + " return ";
    final String path = path(random, 1 + random.nextInt(3));
    if (random.nextInt(4) == 0) {
      return start + "for $x in " + path + ", $y in " + path(random, 1 + random.nextInt(2)) + " return " + NUMBER
          + " || ($x << $y) || ($x >> $y) || ($x is $y)";
    }
    return start + "for $x in " + path + " return " + NUMBER;
  }

  private static String path(final Random random, final int steps) {
    final StringBuilder path = new StringBuilder("$d");
    for (int i = 0; i < steps; i++) {
      path.append(random.nextInt(8) == 0
          ? "//"
          : "/");
      path.append(switch (random.nextInt(14)) {
        case 0 -> "..";
        case 1 -> i + 1 == steps || random.nextBoolean()
            ? "@k"
            : "@*";
        default -> AXES.get(random.nextInt(AXES.size())) + "::" + TESTS.get(random.nextInt(TESTS.size()))
            + (random.nextInt(4) == 0
                ? PREDICATES.get(random.nextInt(PREDICATES.size()))
                : "");
      });
    }
    return path.toString();
  }

  /** A document whose nodes have the numbers 2, 4, 6 and so on. */
  private static final class Document {
    private static final int DEPTH = 4;

    private final Random random;
    private final String text;
    private int number;

    private Document(final Random random) {
      this.random = random;
      text = (random.nextBoolean()
          ? "<!--" + next() + "-->"
          : "") + element(DEPTH)
          + (random.nextBoolean()
              ? "<!--" + next() + "-->"
              : "");
    }

    /** Even numbers: the identifier of an element stands behind the element itself. */
    private int next() {
      return number += 2;
    }

    private String element(final int depth) {
      final String name = random.nextInt(3) == 0
          ? "f"
          : "e";
      final StringBuilder element = new StringBuilder("<" + name + " id=\"" + next() + "\"");
      if (random.nextBoolean()) {
        element.append(" k=\"").append(next()).append('"');
      }
      element.append('>');
      boolean afterText = false;
      // The root element always has children.
      for (int i = depth == DEPTH
          ? 4
          : random.nextInt(5); i > 0 && depth > 0; i--) {
        final int kind = random.nextInt(4);
        // Two texts side by side would be one node.
        if (kind == 0 && !afterText) {
          element.append(next());
        } else if (kind == 1) {
          element.append("<!--").append(next()).append("-->");
        } else {
          element.append(element(depth - 1));
        }
        afterText = kind == 0 && !afterText;
      }
      return element.append("</").append(name).append('>').toString();
    }
  }
}
