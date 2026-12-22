package io.sirix.access;

import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.Size;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-802: over generated histories of two queries, on two resources, the release of the failed
 * query closes exactly the transactions it still holds.
 */
final class ReadTransactionScopePropertyTest {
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
        final ReadTransactionScope failed = new ReadTransactionScope();
        final ReadTransactionScope other = new ReadTransactionScope();
        final List<Opened> opened = new ArrayList<>();
        for (int i = 0; i < steps.size(); i++) {
          final JsonResourceSession session = sessions.get(i % 2);
          switch (steps.get(i)) {
            case FAILED_QUERY -> failed.run(() -> opened.add(new Opened(session.beginNodeReadOnlyTrx(), true)));
            case FAILED_QUERY_TASK ->
              failed.run(() -> opened.add(new Opened(CompletableFuture
                                                                      .supplyAsync(
                                                                          ReadTransactionScope.carry(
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

  private static JsonResourceSession session(final Database<JsonResourceSession> database, final String name) {
    database.createResource(ResourceConfiguration.newBuilder(name).storageType(StorageType.FILE_CHANNEL).build());
    return database.beginResourceSession(name);
  }
}
