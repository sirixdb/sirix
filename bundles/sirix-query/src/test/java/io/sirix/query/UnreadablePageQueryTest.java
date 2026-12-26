package io.sirix.query;

import io.brackit.query.Query;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.damage.StoredPageDamage;
import io.sirix.damage.StoredPageDamage.Frame;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * FMT-701 in queries: the data on a page that cannot be read is an error, not an empty sequence.
 */
@Verifies("FMT-701")
final class UnreadablePageQueryTest {

  private static final int RECORDS = 40;
  private static final int LONG_RECORD = 17;

  @TempDir
  Path directory;

  private Path data;
  private List<Frame> overflowPages;

  /** Forty records; the text, the start and the end of one of them lie on overflow pages. */
  @BeforeEach
  void store() throws IOException {
    final Path database = directory.resolve("damaged-database");
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      final boolean onOverflowPages = i == LONG_RECORD;
      json.append(i == 0
          ? ""
          : ",")
          .append("{\"n\":")
          .append(i)
          .append(",\"text\":\"")
          .append(onOverflowPages
              ? longText(1)
              : "text " + i)
          .append("\",\"from\":\"")
          .append(onOverflowPages
              ? longText(2)
              : "2024-01-01T00:00:00Z")
          .append("\",\"to\":\"")
          .append(onOverflowPages
              ? longText(3)
              : "2025-01-01T00:00:00Z")
          .append("\"}");
    }
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder("damaged-resource").validTimePaths("from", "to").build());
      try (JsonResourceSession session = db.beginResourceSession("damaged-resource");
          JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        wtx.commit();
      }
    }
    Databases.clearGlobalCaches();
    data = StoredPageDamage.dataFile(database, "damaged-resource");
    overflowPages = StoredPageDamage.frames(data, StoredPageDamage.OVERFLOW_PAGE);
    assertTrue(overflowPages.size() >= 3, "the fixture needs overflow pages");
  }

  @AfterEach
  void dropCaches() {
    Databases.clearGlobalCaches();
  }

  private static String longText(final int seed) {
    final SplittableRandom random = new SplittableRandom(seed);
    final StringBuilder text = new StringBuilder();
    while (text.length() < 4000) {
      text.append((char) ('a' + random.nextInt(26)));
    }
    return text.toString();
  }

  private void damage() throws IOException {
    for (final Frame page : overflowPages) {
      StoredPageDamage.flipBit(data, page, StoredPageDamage.LENGTH_BIT_BEYOND_FILE);
    }
  }

  private String ask(final String query) {
    final StringWriter answer = new StringWriter();
    try (BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build();
        SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, query).serialize(context, new PrintWriter(answer));
    } finally {
      Databases.clearGlobalCaches();
    }
    return answer.toString();
  }

  private void assertNamed(final String query) {
    final Throwable failure =
        assertThrows(RuntimeException.class, () -> assertTimeoutPreemptively(Duration.ofSeconds(30), () -> ask(query)));
    Throwable current = failure;
    while (current != null && !(current instanceof SirixCorruptionException)) {
      current = current.getCause();
    }
    if (!(current instanceof final SirixCorruptionException corruption)) {
      fail("the failure names no page", failure);
      return;
    }
    assertTrue(overflowPages.stream().anyMatch(page -> page.offset() == corruption.getPageKey()));
    assertTrue(corruption.getMessage().contains("'damaged-resource'"), corruption.getMessage());
    assertTrue(corruption.getMessage().contains("'damaged-database'"), corruption.getMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {"jn:doc('damaged-database','damaged-resource')[17].text",
      "for $r in jn:doc('damaged-database','damaged-resource')[] where $r.n eq 17 return $r.text",
      "for $r in jn:doc('damaged-database','damaged-resource')[] where $r.n eq 17 return $r",
      "count(for $r in jn:doc('damaged-database','damaged-resource')[] where starts-with($r.text, 'text') return $r)",
      "sdb:valid-from(jn:doc('damaged-database','damaged-resource')[17])",
      "sdb:valid-to(jn:doc('damaged-database','damaged-resource')[17])"})
  void queryThatNeedsTheDamagedPageNamesIt(final String query) throws IOException {
    damage();
    assertNamed(query);
  }

  @ParameterizedTest
  @ValueSource(strings = {"sum(for $r in jn:doc('damaged-database','damaged-resource')[] return $r.n)",
      "for $r in jn:doc('damaged-database','damaged-resource')[] where $r.n lt 3 return $r.text",
      "sdb:valid-from(jn:doc('damaged-database','damaged-resource')[3])",
      "sdb:valid-to(jn:doc('damaged-database','damaged-resource')[3])"})
  void queryThatDoesNotNeedItAnswersAsBefore(final String query) throws IOException {
    final String expected = ask(query);
    assertFalse(expected.isBlank());
    damage();
    assertEquals(expected, ask(query));
  }

  /** No valid time at all is still no error. */
  @Test
  void absentValidTimeStaysEmpty() {
    assertEquals("", ask("sdb:valid-from(jn:doc('damaged-database','damaged-resource'))").strip());
  }
}
