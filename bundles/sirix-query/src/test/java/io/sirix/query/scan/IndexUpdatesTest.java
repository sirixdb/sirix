/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-941 by example: each update with every kind of index and without one. {@code D} is the
 * document.
 */
@Verifies("QRY-941")
final class IndexUpdatesTest {

  private static final String DOCUMENT = """
      [{"x":1},{"x":2,"o":{"x":{"q":7}},"t":[1,[2,3]]},{"a":[1,2]}]""";

  private static final List<String> INDEXES = List.of("", "jn:create-path-index($d, ())",
      "jn:create-name-index($d, ())", "jn:create-cas-index($d, 'xs:integer', '/[]/x')");

  @TempDir
  Path directory;

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
      rename json D[1].x as 'y'             | [{"x":1},{"y":2,"o":{"x":{"q":7}},"t":[1,[2,3]]},{"a":[1,2]}]
      rename json D[1].o.x as 'y'           | [{"x":1},{"x":2,"o":{"y":{"q":7}},"t":[1,[2,3]]},{"a":[1,2]}]
      rename json D[1].nowhere as 'y'       | error
      insert json {"z":1} into D[2].a       | [{"x":1},{"x":2,"o":{"x":{"q":7}},"t":[1,[2,3]]},{"a":[1,2,{"z":1}]}]
      insert json {"z":1} into D[1].o.x     | [{"x":1},{"x":2,"o":{"x":{"q":7,"z":1}},"t":[1,[2,3]]},{"a":[1,2]}]
      append json 9 into D[1].t[1]          | [{"x":1},{"x":2,"o":{"x":{"q":7}},"t":[1,[2,3,9]]},{"a":[1,2]}]
      delete json D[].x                     | error
      for $r in D[] where exists($r.x) return delete json $r.x | [{},{"o":{"x":{"q":7}},"t":[1,[2,3]]},{"a":[1,2]}]
      delete json D[1].t[1][0]              | [{"x":1},{"x":2,"o":{"x":{"q":7}},"t":[1,[3]]},{"a":[1,2]}]
      delete json D[1].t[-1]                | error
      replace json value of D[1].x with 5   | [{"x":1},{"x":5,"o":{"x":{"q":7}},"t":[1,[2,3]]},{"a":[1,2]}]
      replace json value of D[2].a[1] with 5 | [{"x":1},{"x":2,"o":{"x":{"q":7}},"t":[1,[2,3]]},{"a":[1,5]}]
      for $r in D[].o return delete json $r.x | [{"x":1},{"x":2,"o":{},"t":[1,[2,3]]},{"a":[1,2]}]
      insert json {"z":1} into D[1].nowhere | error
      append json 9 into D[1].x             | error
      """)
  @DisplayName("an update does the same with every index as without one")
  void anUpdateDoesTheSame(final String update, final String expected) {
    for (int i = 0; i < INDEXES.size(); i++) {
      final String index = INDEXES.get(i);
      try (var store = BasicJsonDBStore.newBuilder().location(directory.resolve("s" + i)).build();
          var context = SirixQueryContext.createWithJsonStore(store);
          var chain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
        new Query(chain, "jn:store('d','r','" + DOCUMENT + "')").evaluate(context);
        if (!index.isEmpty()) {
          new Query(chain, "let $d := jn:doc('d','r') let $i := " + index + " return sdb:commit($d)").evaluate(context);
        }
        String result = null;
        try (var updating = SirixQueryContext.createWithJsonStore(store)) {
          new Query(chain, update.replace("D", "jn:doc('d','r')")).evaluate(updating);
        } catch (final QueryException e) {
          result = "error";
        }
        final String content =
            QryRows.unsortedTexts(new Query(chain, "[jn:doc('d','r')]").evaluate(context)).getFirst();
        if (result == null) {
          result = content;
        } else {
          assertEquals(DOCUMENT, content, "a refused update changes nothing; " + index);
        }
        assertEquals(expected, result, index);
      }
    }
  }
}
