package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-404 for readers that stay open at a revision the truncation keeps, while another thread
 * truncates the later ones and commits again: each goes on with its own revision, and what it loads
 * meanwhile answers for no other.
 */
final class ReadersDuringTruncationTest {

  private static final String RESOURCE = "resource";
  private static final int RECORDS = 3000;
  private static final int ROUNDS = 12;
  /** The revision every truncation goes back to. */
  private static final int KEPT = 2;

  @TempDir
  Path directory;

  @AfterEach
  void forgetEverything() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Timeout(120)
  @Verifies("TXN-404")
  void aReaderOfARevisionThatStaysKeepsItsAnswers(final VersioningType versioning) throws Exception {
    final Path path = directory.resolve("db");
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).versioningApproach(versioning).build()));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          ExecutorService threads = Executors.newFixedThreadPool(2)) {
        create(session);
        commit(session, "kept");
        final List<String> contents = new ArrayList<>();
        final List<Map<String, Long>> paths = new ArrayList<>();
        for (int revision = 1; revision <= KEPT; revision++) {
          contents.add(contentOf(session, revision));
          paths.add(pathsOf(session, revision));
        }

        final AtomicBoolean stopped = new AtomicBoolean();
        final AtomicInteger passes = new AtomicInteger();
        final List<Future<?>> readers = new ArrayList<>();
        for (int i = 1; i <= KEPT; i++) {
          final int revision = i;
          readers.add(threads.submit(() -> {
            try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
              while (!stopped.get()) {
                assertEquals(contents.get(revision - 1), contentOf(reader), "the reader that stays open");
                assertEquals(contents.get(revision - 1), contentOf(session, revision), "a reader opened meanwhile");
                assertEquals(paths.get(revision - 1), pathsOf(session, revision), "its paths");
                passes.incrementAndGet();
              }
              return null;
            }
          }));
        }
        try {
          for (int round = 0; round < ROUNDS; round++) {
            commit(session, "left" + round);
            commit(session, "right" + round);
            assertTrue(contentOf(session, KEPT + 2).contains(" right" + round + " "), "round " + round);
            assertEquals(1L, pathsOf(session, KEPT + 2).get("/[]/right" + round), "round " + round);
            final int before = passes.get();
            while (passes.get() < before + 2 && readers.stream().noneMatch(Future::isDone)) {
              Thread.onSpinWait();
            }
            try (JsonNodeTrx writer = session.beginNodeTrx()) {
              writer.truncateTo(KEPT);
            }
            assertEquals(contents.get(KEPT - 1), contentOf(session, KEPT), "round " + round);
          }
        } finally {
          stopped.set(true);
        }
        for (final Future<?> reader : readers) {
          reader.get();
        }
      }
    }
  }

  private static void create(final JsonResourceSession session) {
    final StringBuilder records = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      records.append(i == 0
          ? ""
          : ",").append("{\"n\":").append(i).append('}');
    }
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(records.append(']').toString()),
          JsonNodeTrx.Commit.NO);
      writer.commit();
    }
  }

  private static void commit(final JsonResourceSession session, final String name) {
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"" + name + "\":1}"), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
  }

  private static String contentOf(final JsonResourceSession session, final int revision) {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      return contentOf(reader);
    }
  }

  private static String contentOf(final JsonNodeReadOnlyTrx reader) {
    final StringBuilder content = new StringBuilder(" ");
    reader.moveToDocumentRoot();
    for (final var axis = new DescendantAxis(reader); axis.hasNext();) {
      content.append(axis.nextLong()).append(' ');
      if (reader.getName() != null) {
        content.append(reader.getName()).append(' ');
      }
    }
    return content.toString();
  }

  private static Map<String, Long> pathsOf(final JsonResourceSession session, final int revision) {
    final Map<String, Long> paths = new TreeMap<>();
    try (PathSummaryReader summary = session.openPathSummary(revision)) {
      for (final var axis = new DescendantAxis(summary); axis.hasNext();) {
        axis.nextLong();
        paths.put(String.valueOf(summary.getPath()), summary.getReferences());
      }
    }
    return paths;
  }
}
