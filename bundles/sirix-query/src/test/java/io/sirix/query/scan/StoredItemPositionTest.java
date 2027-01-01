/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.jdm.Item;
import io.brackit.query.jdm.Iter;
import io.brackit.query.jdm.Stream;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBArray;
import java.util.ArrayList;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The items of a query share one cursor. What a function answers for an item must not depend on
 * which item was asked before (QRY-930), and the path of an item names its own place (QRY-931).
 */
final class StoredItemPositionTest {

  private static final String DATABASE = "items";

  private static final String DOCUMENT = """
      [{"a":1,"b":{"x":1,"y":2}},[10,[20,21],{"d":5}],{"c":[7,"s",true,null,{"e":0}]},"t",3.5,false,null]""";

  @TempDir
  Path directory;

  private QryFixture fixture;

  @BeforeEach
  void store() throws Exception {
    fixture = new QryFixture(directory.resolve("s"), DATABASE, VersioningType.SLIDING_SNAPSHOT, null, true);
    fixture.store("d.jn", DOCUMENT);
  }

  @AfterEach
  void drop() {
    fixture.drop();
  }

  private String answer(final String query) throws Exception {
    final String text =
        query.replace("D", "jn:doc('" + DATABASE + "','d.jn')").replace("E", "jn:doc('" + DATABASE + "','e.jn')");
    final List<String> rows = QryRows.interpreter(fixture, text);
    assertEquals(rows, QryRows.wired(fixture, text), text);
    return String.join(" ", rows);
  }

  private String single(final String expression) throws Exception {
    final String answer = answer("let $d := D return [" + expression + "]");
    return answer.substring(1, answer.length() - 1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"sdb:path(X)", "sdb:hash(X)", "sdb:child-count(X)", "sdb:descendant-count(X)",
      "sdb:nodekey(sdb:select-parent(X))", "count(sdb:level-order(X))", "sdb:is-deleted(X)", "sdb:revision(X)",
      "count(sdb:item-history(X))", "count(X.x)", "sdb:nodekey(jn:first-existing(X))"})
  @Verifies("QRY-930")
  @DisplayName("a function answers for its own item, whichever item was asked before")
  void theOrderOfEvaluationIsNoInput(final String function) throws Exception {
    final List<String> items = List.of("$d[0]", "$d[1]", "$d[2].c", "$d[0].b", "$d[1][1]", "$d[2].c[4]");
    for (final String first : items) {
      final String ofFirst = single(function.replace("X", first));
      for (final String second : items) {
        final String ofSecond = single(function.replace("X", second));
        assertEquals("[" + ofFirst + "," + ofSecond + "," + ofFirst + "]",
            answer("let $d := D let $x := " + first + " let $y := " + second + " return [" + function.replace("X", "$x")
                + "," + function.replace("X", "$y") + "," + function.replace("X", "$x") + "]"),
            function + " of " + first + " and " + second);
      }
    }
  }

  @Test
  @Verifies("QRY-930")
  @DisplayName("sorting the items by one of their members leaves each its own path")
  void aSortLeavesThePaths() throws Exception {
    fixture.store("e.jn", "[{\"c\":3},{\"c\":1},{\"c\":2}]");
    assertEquals("[1,\"/[1]\"] [2,\"/[2]\"] [3,\"/[0]\"]",
        answer("for $r in E[] order by $r.c return [$r.c,sdb:path($r)]"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"sdb:level-order(D)", "sdb:level-order(D[2], 1)",
      "jn:scan-path-index(D, jn:find-path-index(D, '//x'), '//x')",
      "jn:scan-name-index(D, jn:find-name-index(D, 'd'), 'd')",
      "jn:scan-cas-index(D, jn:find-cas-index(D, 'xs:integer', '//x'), 1, '==', '//x')",
      "jn:scan-cas-index-range(D, jn:find-cas-index(D, 'xs:integer', '//x'), 0, 9, true(), true(), '//x')"})
  @Verifies("QRY-930")
  @DisplayName("a sequence gives its items on every pass")
  void aSequenceIsNotUsedUp(final String sequence) throws Exception {
    for (final String index : List.of("jn:create-path-index($d, '//x')", "jn:create-name-index($d, 'd')",
        "jn:create-cas-index($d, 'xs:integer', '//x')")) {
      QryRows.update(fixture,
          "let $d := jn:doc('" + DATABASE + "','d.jn') let $i := " + index + " return sdb:commit($d)");
    }
    final String count = answer("count(" + sequence + ")");
    assertTrue(Integer.parseInt(count) > 0, sequence);
    assertEquals("[" + count + "," + count + "]", answer("let $s := " + sequence + " return [count($s),count($s)]"),
        sequence);
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', textBlock = """
      $d|/[]
      $d[0]|/[0]
      $d[0].b|/[0]/b
      $d[0].b.x|/[0]/b/x
      $d[1]|/[1]/[]
      $d[1][0]|/[1]/[0]
      $d[1][1]|/[1]/[1]/[]
      $d[1][1][1]|/[1]/[1]/[1]
      $d[1][2].d|/[1]/[2]/d
      $d[2].c|/[2]/c/[]
      $d[2].c[2]|/[2]/c/[2]
      $d[2].c[3]|/[2]/c/[3]
      $d[2].c[4].e|/[2]/c/[4]/e
      $d[3]|/[3]
      $d[5]|/[5]
      $d[6]|/[6]
      """)
  @Verifies("QRY-931")
  @DisplayName("the path of an item names its members and its positions")
  void aPathNamesThePlace(final String item, final String path) throws Exception {
    assertEquals("[\"" + path + "\"]", answer("let $d := D return [sdb:path(" + item + ")]"));
  }

  @Test
  @Verifies("QRY-931")
  @DisplayName("the root of a document that is no array has no path")
  void aRootObjectHasNoPath() throws Exception {
    fixture.store("e.jn", "{\"a\":[{\"b\":1}]}");
    assertEquals("true", answer("empty(sdb:path(E))"));
    assertEquals("/a/[0]/b", answer("sdb:path(E.a[0].b)"));
  }

  @Test
  @Verifies("QRY-930")
  @DisplayName("the later revisions of an array are its own, whichever item was asked before")
  void theFutureOfAnArray() throws Exception {
    fixture.store("e.jn", "[[1],[2]]");
    QryRows.update(fixture, "append json 3 into jn:doc('" + DATABASE + "','e.jn')[0]");
    final String first = "jn:doc('" + DATABASE + "','e.jn',1)";
    assertEquals("[1,3]", answer("let $d := " + first + " let $a := $d[0] let $b := $d[1] return jn:future($a)"));
    // The rows are compared sorted.
    assertEquals("[1,3] [1]",
        answer("let $d := " + first + " let $a := $d[0] let $b := $d[1] return jn:future($a, true())"));
  }

  /** jn:future does not ask the item; other users of the library do. */
  @Test
  @Verifies("QRY-930")
  @DisplayName("an array item gives its own later versions after its neighbour was read")
  void anArrayItemKnowsItsFuture() throws Exception {
    fixture.store("e.jn", "[[1],[2]]");
    QryRows.update(fixture, "append json 3 into jn:doc('" + DATABASE + "','e.jn')[0]");
    try (BasicJsonDBStore store = fixture.newStore();
        SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(store);
        SirixCompileChain chain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      final List<JsonDBArray> arrays = new ArrayList<>();
      try (Iter items = new Query(chain, "jn:doc('" + DATABASE + "','e.jn',1)[]").evaluate(ctx).iterate()) {
        for (Item item = items.next(); item != null; item = items.next()) {
          arrays.add(assertInstanceOf(JsonDBArray.class, item));
        }
      }
      assertEquals(2, arrays.size());
      for (final boolean includeSelf : new boolean[] {false, true}) {
        final List<String> elements = new ArrayList<>();
        try (Stream<JsonDBArray> future = arrays.getFirst().getFuture(includeSelf)) {
          for (JsonDBArray version = future.next(); version != null; version = future.next()) {
            elements.addAll(QryRows.unsortedTexts(version));
          }
        }
        assertEquals(includeSelf
            ? List.of("1", "1", "3")
            : List.of("1", "3"), elements);
      }
    }
  }
}
