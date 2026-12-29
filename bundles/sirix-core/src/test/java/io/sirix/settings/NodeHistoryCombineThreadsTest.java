package io.sirix.settings;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Reading a node history puts its page together from the fragments of the versioning window. Each
 * reader does that for itself, and a thread that never did it before gets the same answer as one
 * that did: the histories of VER-207, read by new threads that start together with empty caches.
 */
@Verifies("VER-207")
final class NodeHistoryCombineThreadsTest {

  private static final String RESOURCE = "resource";

  private static final int NODES = 700;

  private static final int COMMITS = 9;

  private static final int READERS = 4;

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void newThreadsReadTheSameHistoriesAtTheSameTime(final VersioningType versioning) throws Exception {
    final Path path = directory.resolve(versioning.name());
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                              .versioningApproach(versioning)
                                                              .storeNodeHistory(true)
                                                              .storeDiffs(false)
                                                              .build()));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        final IntArrayList[] model = write(session);
        for (int round = 0; round < 3; round++) {
          Databases.clearGlobalCaches();
          readTogether(session, model);
        }
      }
    }
  }

  /** An array of numbers, whose node keys start at 2; each commit changes other ones. */
  private static IntArrayList[] write(final JsonResourceSession session) {
    final IntArrayList[] model = new IntArrayList[NODES + 2];
    try (JsonNodeTrx trx = session.beginNodeTrx()) {
      final StringBuilder array = new StringBuilder("[0");
      for (int i = 1; i < NODES; i++) {
        array.append(",0");
      }
      trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(array.append(']').toString()),
          JsonNodeTrx.Commit.NO);
      trx.commit();
      for (int key = 2; key < model.length; key++) {
        model[key] = IntArrayList.of(1);
      }
      for (int revision = 2; revision <= COMMITS; revision++) {
        for (int key = 2 + revision; key < model.length; key += 5 * revision) {
          assertTrue(trx.moveTo(key));
          trx.setNumberValue(revision);
          model[key].add(revision);
        }
        trx.commit();
      }
    }
    return model;
  }

  private static void readTogether(final JsonResourceSession session, final IntArrayList[] model) throws Exception {
    final CyclicBarrier start = new CyclicBarrier(READERS);
    try (ExecutorService readers = Executors.newFixedThreadPool(READERS)) {
      final List<Future<?>> answers = new ArrayList<>();
      for (int reader = 0; reader < READERS; reader++) {
        answers.add(readers.submit(() -> {
          start.await(30, TimeUnit.SECONDS);
          try (JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx()) {
            for (int key = 2; key < model.length; key++) {
              assertArrayEquals(model[key].toIntArray(), RecordRevisionsLookup.revisionsFor(trx, key), "node " + key);
            }
          }
          return null;
        }));
      }
      for (final Future<?> answer : answers) {
        answer.get(60, TimeUnit.SECONDS);
      }
    }
  }
}
