package io.sirix.query;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.node.parser.DocumentParser;
import io.brackit.query.update.UpdateList;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.query.SirixQueryContext.CommitStrategy;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** QRY-815: the updates of one query take their writers in one order. */
@Verifies("QRY-815")
@Timeout(120)
final class WriterOrderTest {

  /** Two resources of one database, and one of another database for each model. */
  private record Target(String database, String resource, boolean json) {
    String update() {
      return json
          ? "insert json 2 into jn:doc('" + database + "','" + resource + "')"
          : "insert node <n/> into xn:doc('" + database + "','" + resource + "')/r";
    }
  }

  private static final List<Target> TARGETS = List.of(new Target("a", "r", true), new Target("a", "s", true),
      new Target("b", "r", true), new Target("x", "r", false), new Target("y", "r", false));

  @TempDir
  private Path directory;

  private Caller first;

  private Caller second;

  /** An embedded caller with stores, and so with sessions and writers, of its own. */
  private static final class Caller implements AutoCloseable {
    private final BasicJsonDBStore json;
    private final BasicXmlDBStore xml;
    private final SirixCompileChain chain;
    private final SirixQueryContext context;

    Caller(final Path location) {
      json = BasicJsonDBStore.newBuilder().location(location).build();
      xml = BasicXmlDBStore.newBuilder().location(location).build();
      chain = SirixCompileChain.createWithNodeAndJsonStore(xml, json);
      context = SirixQueryContext.createWithJsonStoreAndNodeStoreAndCommitStrategy(xml, json, CommitStrategy.AUTO);
    }

    void update(final List<Target> targets) {
      new Query(chain, "(" + String.join(", ", targets.stream().map(Target::update).toList()) + ")").execute(context);
    }

    ResourceSession<?, ? extends NodeTrx> session(final Target target) {
      return target.json()
          ? json.lookup(target.database()).getDatabase().beginResourceSession(target.resource())
          : xml.lookup(target.database()).getDatabase().beginResourceSession(target.resource());
    }

    @Override
    public void close() {
      chain.close();
      context.close();
      json.close();
      xml.close();
    }
  }

  @BeforeEach
  void open() {
    first = new Caller(directory);
    first.json.create("a", "r", "[1]");
    first.json.lookup("a").add("s", JsonShredder.createStringReader("[1]"));
    first.json.create("b", "r", "[1]");
    first.xml.create("x", "r", new DocumentParser("<r/>"));
    first.xml.create("y", "r", new DocumentParser("<r/>"));
    second = new Caller(directory);
  }

  @AfterEach
  void close() {
    second.close();
    first.close();
  }

  /** By the id of the database and the id of the resource, which every caller reads alike. */
  private List<Target> inOrder() {
    final List<Target> ordered = new ArrayList<>(TARGETS);
    ordered.sort(Comparator.comparing(target -> second.session(target).getResourceConfig(),
        Comparator.comparingLong(ResourceConfiguration::getDatabaseId)
                  .thenComparingLong(ResourceConfiguration::getID)));
    return ordered;
  }

  /**
   * While a query waits for the first resource of the order, it holds none of the others: whoever
   * holds that first one can take them, and never waits for somebody who waits for them.
   */
  @ParameterizedTest
  @CsvSource({"ar as, false", "ar as, true", "xr yr, false", "xr yr, true", "ar as br xr yr, false",
      "ar as br xr yr, true"})
  void whoWaitsHoldsNothingThatComesLater(final String resources, final boolean reversed) throws InterruptedException {
    final List<Target> ordered =
        inOrder().stream().filter(target -> resources.contains(target.database() + target.resource())).toList();
    final List<Target> updates = new ArrayList<>(ordered);
    if (reversed) {
      Collections.reverse(updates);
    }
    final Thread query;
    final List<Throwable> failures = new ArrayList<>();
    try (NodeTrx held = second.session(ordered.getFirst()).beginNodeTrx()) {
      query = new Thread(() -> first.update(updates));
      query.setUncaughtExceptionHandler((_, failure) -> failures.add(failure));
      query.start();
      while (query.getState() != Thread.State.TIMED_WAITING) {
        assertTrue(query.isAlive(), failures.toString());
        Thread.onSpinWait();
      }
      for (final Target later : ordered.subList(1, ordered.size())) {
        assertTrue(first.session(later).getNodeTrx().isEmpty(), later.toString());
        second.session(later).beginNodeTrx().close();
      }
      assertEquals(1, held.getResourceSession().getMostRecentRevisionNumber());
    }
    query.join();
    assertEquals(List.of(), failures);
    for (final Target target : ordered) {
      assertEquals(2, second.session(target).getMostRecentRevisionNumber(), target.toString());
      assertTrue(first.session(target).getNodeTrx().isEmpty(), target.toString());
    }
  }

  /**
   * A query that does not get one of the writers gives back those it has taken, and has changed
   * nothing.
   */
  @Test
  void whoGivesUpHoldsNothing() {
    final List<Target> ordered = inOrder();
    try (NodeTrx held = second.session(ordered.get(3)).beginNodeTrx()) {
      assertThrows(RuntimeException.class, () -> first.update(ordered.reversed()));
      for (final Target target : ordered) {
        assertTrue(first.session(target).getNodeTrx().isEmpty(), target.toString());
        assertEquals(1, first.session(target).getMostRecentRevisionNumber(), target.toString());
      }
    }
    first.update(ordered);
    for (final Target target : ordered) {
      assertEquals(2, first.session(target).getMostRecentRevisionNumber(), target.toString());
    }
  }

  /**
   * Two callers that name the resources in opposite orders are only ever refused for an overtaken
   * revision.
   */
  @Test
  void oppositeOrdersDoNotBlockEachOther() {
    final int rounds = 30;
    final CompletableFuture<Integer> forwards = CompletableFuture.supplyAsync(() -> updates(first, TARGETS, rounds));
    final CompletableFuture<Integer> backwards =
        CompletableFuture.supplyAsync(() -> updates(second, TARGETS.reversed(), rounds));
    final int saved = forwards.join() + backwards.join();
    for (final Target target : TARGETS) {
      assertEquals(1 + saved, first.session(target).getMostRecentRevisionNumber(), target.toString());
    }
  }

  private static int updates(final Caller caller, final List<Target> targets, final int rounds) {
    int saved = 0;
    for (int round = 0; round < rounds; round++) {
      try {
        caller.update(targets);
        saved++;
      } catch (final RevisionConflictException overtaken) {
        // Another writer was first; nothing of this query is saved.
        for (final Target target : targets) {
          if (caller.session(target).getNodeTrx().isPresent()) {
            throw new CompletionException(overtaken);
          }
        }
        caller.context.setUpdateList(new UpdateList());
      }
    }
    return saved;
  }

  /** A writer the caller holds is not taken again, and the others follow the order. */
  @Test
  void aHeldWriterIsUsedAsItIs() {
    final List<Target> ordered = inOrder();
    for (final Target held : List.of(ordered.get(1), TARGETS.getLast())) {
      final int before = first.session(ordered.getFirst()).getMostRecentRevisionNumber();
      final NodeTrx writer = first.session(held).beginNodeTrx();
      first.update(ordered.reversed());
      assertTrue(writer.isClosed());
      for (final Target target : ordered) {
        assertEquals(before + 1, first.session(target).getMostRecentRevisionNumber(), target.toString());
      }
    }
  }

  /**
   * An update that finds nothing to change saves what it saves alone, whatever else the query
   * changes.
   */
  @ParameterizedTest
  @ValueSource(strings = {"e", "f"})
  void anUpdateOfNothingSavesWhatItSavesAlone(final String resource) {
    addObjects();
    new Query(first.chain, "insert json {} into jn:doc('a','" + resource + "')").execute(first.context);
    new Query(first.chain, "(insert json {} into jn:doc('b','" + resource + "'), insert json 2 into jn:doc('a','s'))")
        .execute(first.context);

    final ResourceSession<?, ?> together = first.session(new Target("b", resource, true));
    assertEquals(first.session(new Target("a", resource, true)).getMostRecentRevisionNumber(),
        together.getMostRecentRevisionNumber());
    assertTrue(together.getNodeTrx().isEmpty());
    assertEquals(2, first.session(new Target("a", "s", true)).getMostRecentRevisionNumber());
  }

  /**
   * An update of a member that is not there, or an insert of one that is, is an error of the whole
   * query: no resource changes, and no writer stays open.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {"e | replace json value of jn:doc('b','e').k with 5 | JNUP0016",
      "e | delete json jn:doc('b','e').k | JNUP0016", "f | delete json jn:doc('b','f').k | JNUP0016",
      "f | insert json {\"g\":2} into jn:doc('b','f') | JNUP0006"})
  void aRefusedUpdateChangesNoResource(final String resource, final String update, final String code) {
    addObjects();
    final Query query = new Query(first.chain, "(" + update + ", insert json 2 into jn:doc('a','s'))");
    final QueryException refused = assertThrows(QueryException.class, () -> query.execute(first.context));

    assertEquals(code, refused.getCode().getLocalName());
    for (final Target target : List.of(new Target("b", resource, true), new Target("a", "s", true))) {
      assertEquals(1, first.session(target).getMostRecentRevisionNumber(), target.toString());
      assertTrue(first.session(target).getNodeTrx().isEmpty(), target.toString());
    }
  }

  /** In the databases a and b: the resource e holds an object without members, f one with g. */
  private void addObjects() {
    for (final String database : List.of("a", "b")) {
      for (final String name : List.of("e", "f")) {
        first.json.lookup(database)
                  .add(name, JsonShredder.createStringReader("e".equals(name)
                      ? "{}"
                      : "{\"g\":1}"))
                  .getTrx()
                  .close();
      }
    }
  }
}
