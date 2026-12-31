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
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.ShrinkingMode;
import net.jqwik.api.statistics.Statistics;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** QRY-941: random updates of random documents, with every kind of index and without one. */
@Verifies("QRY-941")
final class IndexUpdatesPropertyTest {

  private static final List<String> INDEXES =
      List.of("jn:create-path-index($d, ())", "jn:create-name-index($d, ())", "jn:create-cas-index($d, 'xs:string')");

  @Provide
  Arbitrary<Object> documents() {
    return Arbitraries.oneOf(StoredJson.documents(), StoredJson.alikeRecords());
  }

  @Property(tries = 60, shrinking = ShrinkingMode.BOUNDED)
  @Label("a random update does the same with an index as without one, an error included")
  void anUpdateDoesTheSame(@ForAll("documents") final Object document, @ForAll final long seed) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-index-updates-");
    try {
      final Random random = new Random(seed);
      final List<String> updates = new ArrayList<>();
      for (int i = 0; i < 6; i++) {
        updates.add(update(document, random));
      }
      final List<String> expected = outcomes(directory.resolve("none"), document, updates, "");
      for (int i = 0; i < expected.size(); i++) {
        Statistics.label("outcome")
                  .collect(expected.get(i).startsWith(QryRows.ERROR)
                      ? "refused"
                      : "done");
      }
      for (int i = 0; i < INDEXES.size(); i++) {
        assertEquals(expected, outcomes(directory.resolve("i" + i), document, updates, INDEXES.get(i)),
            () -> updates + " over " + StoredJson.print(document));
      }
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
    Statistics.label("outcome").coverage(outcomes -> outcomes.check("done").count(count -> count > 100));
  }

  /** The content after each update, or its error; the updates follow each other. */
  private static List<String> outcomes(final Path location, final Object document, final List<String> updates,
      final String index) {
    final List<String> outcomes = new ArrayList<>();
    try (var store = BasicJsonDBStore.newBuilder().location(location).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStoreWithoutAutoWiring(store)) {
      new Query(chain, "jn:store('d','r','" + StoredJson.print(document) + "')").evaluate(context);
      if (!index.isEmpty()) {
        new Query(chain, "let $d := jn:doc('d','r') let $i := " + index + " return sdb:commit($d)").evaluate(context);
      }
      for (final String update : updates) {
        try (var updating = SirixQueryContext.createWithJsonStore(store)) {
          new Query(chain, update).evaluate(updating);
          outcomes.addAll(QryRows.unsortedTexts(new Query(chain, "[jn:doc('d','r')]").evaluate(context)));
        } catch (final QueryException e) {
          outcomes.add(QryRows.ERROR + e.getCode());
        } catch (final ClassCastException e) {
          // The library casts the target of `delete json` and `replace json value of`; that this is no
          // object is no matter of an index.
          outcomes.add(QryRows.ERROR + "no object");
        }
      }
    }
    return outcomes;
  }

  private static String update(final Object document, final Random random) {
    final String target = target(document, random);
    return switch (random.nextInt(6)) {
      case 0 -> "insert json {\"new\":" + random.nextInt(9) + "} into " + target;
      case 1 -> "append json " + random.nextInt(9) + " into " + target;
      case 2 -> "delete json " + target;
      case 3 -> "replace json value of " + target + " with {\"a\":" + random.nextInt(9) + "}";
      case 4 -> "replace json value of " + target + " with 5";
      default -> "rename json " + target + " as 'renamed'";
    };
  }

  /** The way to a random node; it may be gone after an update before. */
  private static String target(final Object document, final Random random) {
    final StringBuilder path = new StringBuilder("jn:doc('d','r')");
    Object node = document;
    for (int depth = 0; depth < 1 || random.nextInt(5) != 0; depth++) {
      if (node instanceof Map<?, ?> object && !object.isEmpty()) {
        final Object name = new ArrayList<>(object.keySet()).get(random.nextInt(object.size()));
        path.append(".\"").append(name).append('"');
        node = object.get(name);
      } else if (node instanceof List<?> array && !array.isEmpty()) {
        final int at = random.nextInt(array.size());
        path.append('[').append(at).append(']');
        node = array.get(at);
      } else {
        break;
      }
    }
    return path.toString();
  }
}
