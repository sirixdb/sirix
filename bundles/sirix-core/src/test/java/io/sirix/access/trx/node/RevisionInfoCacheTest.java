package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.RevisionInfo;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-404: what the process keeps about the revisions of a resource, for two resources of a store.
 */
@Isolated("counts on what a cache of the process holds")
@Verifies("TXN-404")
final class RevisionInfoCacheTest {

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession first;
  private JsonResourceSession second;

  @BeforeEach
  void open() {
    final Path path = directory.resolve("db");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    database = Databases.openJsonDatabase(path);
    first = withTwoRevisions("first");
    second = withTwoRevisions("second");
  }

  @AfterEach
  void close() {
    database.close();
    Databases.clearGlobalCaches();
  }

  private JsonResourceSession withTwoRevisions(final String resource) {
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(resource).build()));
    final JsonResourceSession session = database.beginResourceSession(resource);
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertArrayAsFirstChild();
      writer.commit("first");
      writer.insertNullValueAsFirstChild();
      writer.commit("second");
    }
    return session;
  }

  @Test
  @DisplayName("a truncation makes the process read the revisions of its resource again, and of no other")
  void aTruncationForgetsItsOwnResource() {
    final List<RevisionInfo> ofFirst = first.getHistory();
    final List<RevisionInfo> ofSecond = second.getHistory();
    try (JsonNodeTrx writer = first.beginNodeTrx()) {
      writer.truncateTo(1);
    }
    assertNotSame(ofFirst.getLast(), first.getHistory().getLast());
    assertSame(ofSecond.getFirst(), second.getHistory().getFirst());
    assertSame(ofSecond.getLast(), second.getHistory().getLast());
  }

  @Test
  @DisplayName("forgetting a resource frees what is kept under its present identity")
  void forgettingAResourceFreesItsEntries() {
    final RevisionInfo ofFirst = first.getHistory().getFirst();
    final RevisionInfo ofSecond = second.getHistory().getFirst();
    assertSame(ofFirst, first.getHistory().getFirst());

    final ResourceConfiguration configuration = first.getResourceConfig();
    AbstractResourceSession.invalidateRevisionInfoCache(configuration.getDatabaseId(),
        configuration.getCacheIdentity());

    assertNotSame(ofFirst, first.getHistory().getFirst());
    assertSame(ofSecond, second.getHistory().getFirst());
  }

  @Test
  @DisplayName("a session names the history it is open on, which a truncation ends")
  void aSessionNamesItsHistory() {
    final var session = (InternalResourceSession<?, ?>) first;
    final long before = session.getIncarnationId();
    assertEquals(first.getResourceConfig().getIncarnationId(), before);
    assertNotEquals(((InternalResourceSession<?, ?>) second).getIncarnationId(), before);
    try (JsonNodeTrx writer = first.beginNodeTrx()) {
      writer.truncateTo(1);
    }
    assertNotEquals(before, session.getIncarnationId());
    assertEquals(first.getResourceConfig().getIncarnationId(), session.getIncarnationId());
  }
}
