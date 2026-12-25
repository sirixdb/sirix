package io.sirix.access;

import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-802: over generated histories of two queries, on two resources, the release of the failed
 * query closes exactly the transactions it still holds.
 */
final class ReadTransactionScopePropertyTest {
  /** Far above what a healthy read takes. */
  private static final Duration BOUND = Duration.ofSeconds(30);

  /** Who begins a read transaction, or that the oldest open one is closed by its user. */
  enum Step {
    FAILED_QUERY, FAILED_QUERY_TASK, OTHER_QUERY, CROSS_QUERY_HOLDER, NO_QUERY, CLOSE_OLDEST
  }

  private record Opened(JsonNodeReadOnlyTrx reader, boolean ofFailedQuery) {
  }

  @Property(tries = 60)
  void releaseClosesExactlyTheOpenTransactionsOfTheFailedQuery(@ForAll @Size(max = 24) final List<Step> steps)
      throws IOException {
    final Path root = Files.createTempDirectory("sirix-read-scope-");
    final Path path = root.resolve("db");
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
        final List<JsonResourceSession> sessions = List.of(session(database, "one"), session(database, "two"));
        final ReadTransactionScope failed = new ReadTransactionScope(BOUND);
        final ReadTransactionScope other = new ReadTransactionScope(BOUND);
        final List<Opened> opened = new ArrayList<>();
        for (int i = 0; i < steps.size(); i++) {
          final JsonResourceSession session = sessions.get(i % 2);
          switch (steps.get(i)) {
            case FAILED_QUERY -> failed.run(() -> opened.add(new Opened(session.beginNodeReadOnlyTrx(), true)));
            case FAILED_QUERY_TASK -> failed.run(
                () -> opened.add(
                    new Opened(CompletableFuture
                                                .supplyAsync(
                                                    ReadTransactionScope.carry("read", 0, session.getResourceConfig(),
                                                        () -> session.beginNodeReadOnlyTrx()),
                                                    Thread::startVirtualThread)
                                                .join(),
                        true)));
            case OTHER_QUERY -> other.run(() -> opened.add(new Opened(session.beginNodeReadOnlyTrx(), false)));
            case CROSS_QUERY_HOLDER -> failed.run(() -> opened.add(
                new Opened(ReadTransactionScope.outside(() -> session.beginNodeReadOnlyTrx()), false)));
            case NO_QUERY -> opened.add(new Opened(session.beginNodeReadOnlyTrx(), false));
            case CLOSE_OLDEST -> {
              if (!opened.isEmpty()) {
                opened.removeFirst().reader().close();
              }
            }
            default -> throw new AssertionError();
          }
        }

        failed.release(new IllegalStateException("query failed"));

        for (final Opened transaction : opened) {
          assertEquals(transaction.ofFailedQuery(), transaction.reader().isClosed());
        }
        assertEquals(opened.stream().filter(transaction -> !transaction.ofFailedQuery()).count(),
            sessions.stream().mapToInt(JsonResourceSession::activeTrxCount).sum());
      }
    } finally {
      Databases.removeDatabase(path);
      Files.delete(root);
    }
  }

  /**
   * QRY-806: over generated numbers of tasks that outlast the bound, and orders in which they end.
   * The model is the set of tasks that run: the release names exactly these, and everything the query
   * opened is open while the set is not empty and closed once it is.
   */
  @Property(tries = 40)
  void whatOutlastsTheBoundIsClosedWhenTheLastTaskEnds(
      @ForAll @Size(max = 6) final List<@IntRange(max = 5) Integer> endings) throws Exception {
    final Path root = Files.createTempDirectory("sirix-read-scope-");
    final Path path = root.resolve("db");
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
        final List<JsonResourceSession> sessions = List.of(session(database, "one"), session(database, "two"));
        final ReadTransactionScope failed = new ReadTransactionScope(Duration.ZERO);
        final List<JsonNodeReadOnlyTrx> opened = new ArrayList<>();
        final TreeMap<String, Runnable> running = new TreeMap<>();
        failed.run(() -> opened.add(sessions.getFirst().beginNodeReadOnlyTrx()));
        for (int i = 0; i < endings.size(); i++) {
          final JsonResourceSession session = sessions.get(i % 2);
          final String purpose = "read " + i;
          final CountDownLatch started = new CountDownLatch(1);
          final CountDownLatch proceed = new CountDownLatch(1);
          final AtomicReference<CompletableFuture<JsonNodeReadOnlyTrx>> read = new AtomicReference<>();
          failed.run(() -> read.set(
              CompletableFuture.supplyAsync(ReadTransactionScope.carry(purpose, 0, session.getResourceConfig(), () -> {
                started.countDown();
                await(proceed);
                return session.beginNodeReadOnlyTrx();
              }), Thread::startVirtualThread)));
          await(started);
          running.put(purpose + " of revision 0 of resource '" + session.getResourceConfig().getName() + "'", () -> {
            proceed.countDown();
            opened.add(read.get().join());
          });
        }

        assertEquals(List.copyOf(running.keySet()), failed.release(new IllegalStateException("query failed")));
        for (final int ending : endings) {
          assertEquals(0, opened.stream().filter(JsonNodeReadOnlyTrx::isClosed).count());
          final String next = List.copyOf(running.keySet()).get(ending % running.size());
          running.remove(next).run();
          assertEquals(List.copyOf(running.keySet()), failed.awaitTasks(0));
        }
        assertEquals(opened.size(), opened.stream().filter(JsonNodeReadOnlyTrx::isClosed).count());
        assertEquals(0, sessions.stream().mapToInt(JsonResourceSession::activeTrxCount).sum());
      }
    } finally {
      Databases.removeDatabase(path);
      Files.delete(root);
    }
  }

  private static void await(final CountDownLatch latch) {
    try {
      assertTrue(latch.await(BOUND.toSeconds(), TimeUnit.SECONDS));
    } catch (final InterruptedException e) {
      throw new AssertionError(e);
    }
  }

  private static JsonResourceSession session(final Database<JsonResourceSession> database, final String name) {
    database.createResource(ResourceConfiguration.newBuilder(name).storageType(StorageType.FILE_CHANNEL).build());
    return database.beginResourceSession(name);
  }
}
