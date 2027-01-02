package io.sirix.query;

import io.brackit.query.Query;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.withSettings;

/**
 * Several threads compile with one chain that is bound to a session. They share the executor of the
 * newest revision, and with it what the executor has computed.
 */
@Timeout(value = 2, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
final class SessionBoundChainConcurrencyTest {

  private static final String SUM = "sum(for $r in jn:doc('d','r')[] return $r.a)";

  @TempDir
  Path directory;

  private BasicJsonDBStore store;

  private Database<JsonResourceSession> database;

  /** The session of the executor; the documents of a query come from the one of the store. */
  private JsonResourceSession session;

  private SirixCompileChain chain;

  @BeforeEach
  void open() {
    final Path path = directory.resolve("d");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var created = Databases.openJsonDatabase(path)) {
      created.createResource(ResourceConfiguration.newBuilder("r").build());
      try (var writing = created.beginResourceSession("r"); var writer = writing.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"a\":1},{\"a\":2},{\"a\":4}]"),
            JsonNodeTrx.Commit.NO);
        writer.commit();
      }
    }
    store = BasicJsonDBStore.newBuilder().location(directory).build();
    // Not the session of the store, which the end of a context closes.
    database = Databases.openJsonDatabase(path);
    session =
        mock(JsonResourceSession.class, withSettings().extraInterfaces(InternalResourceSession.class)
                                                      .defaultAnswer(delegatesTo(database.beginResourceSession("r"))));
    chain = SirixCompileChain.createWithJsonStore(store, session);
  }

  @AfterEach
  void close() {
    chain.close();
    database.close();
    store.close();
  }

  private String sum() {
    try (var context = SirixQueryContext.createWithJsonStore(store)) {
      return String.valueOf(new Query(chain, SUM).evaluate(context));
    }
  }

  private long openedCursors() {
    return mockingDetails(session).getInvocations()
                                  .stream()
                                  .filter(call -> call.getMethod().getName().equals("beginNodeReadOnlyTrx"))
                                  .count();
  }

  @Test
  @Verifies("TXN-404")
  @DisplayName("while the revision stays the same, a compilation waits for no other one")
  void aCompilationAtTheSameRevisionDoesNotWait() throws Exception {
    assertEquals("7", sum());
    synchronized (chain) {
      assertEquals("7", CompletableFuture.supplyAsync(this::sum).get(1, TimeUnit.MINUTES));
    }
  }

  @Test
  @Verifies("TXN-404")
  @DisplayName("a compilation that waited for another one uses its executor and the sums it has")
  void aCompilationThatWaitedUsesTheExecutorOfTheOther() throws Exception {
    final var answer = new CompletableFuture<String>();
    final Thread late = Thread.ofPlatform().name("late compilation").unstarted(() -> {
      try {
        answer.complete(sum());
      } catch (final Throwable failure) {
        answer.completeExceptionally(failure);
      }
    });
    final long opened;
    synchronized (chain) {
      late.start();
      while (late.getState() != Thread.State.BLOCKED) {
        assertTrue(late.isAlive(), "the late compilation waits for this one");
        Thread.onSpinWait();
      }
      assertEquals("7", sum());
      opened = openedCursors();
      assertTrue(opened > 0, "the executor computes the first sum");
    }
    assertEquals("7", answer.get(1, TimeUnit.MINUTES));
    assertEquals(opened, openedCursors(), "cursors after the second sum");
  }
}
