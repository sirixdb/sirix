package io.sirix.service.validtime;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIdentityIndexOracle;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.RelationalIntervalTree;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

/**
 * Random splits with commits, rollbacks, reverts and cold reopens. At every revision the NAME, PATH
 * and CAS indexes, a projection and the valid-time index say what a walk of the document says.
 */
final class ValidTimeSplitIndexDifferentialProperty {

  @Property(tries = 40)
  @Verifies("VTP-501")
  @Verifies("VTP-202")
  void everyIndexAgreesWithAScanAtEveryRevision(@ForAll final Random random,
      @ForAll @IntRange(min = 1, max = 12) final int count, @ForAll @IntRange(min = 2, max = 7) final int calls)
      throws IOException {
    final Path directory = Files.createTempDirectory("valid-time-split-index");
    JsonIdentityIndexOracle.clearCaches();
    create(directory.resolve("database"));
    try {
      final List<String> revisions = new ArrayList<>();
      Store store = new Store(directory.resolve("database"));
      try {
        JsonIdentityIndexOracle.declare(store.wtx);
        store.wtx.getResourceSession()
                 .getWtxIndexController(store.wtx.getRevisionNumber())
                 .createIndexes(Set.of(validTime()), store.wtx);
        // The indexes are declared on the empty resource, so that listeners maintain all of them.
        store.wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(RandomSplits.records(random, count)),
            JsonNodeTrx.Commit.NO);
        store.wtx.commit();
        revisions.add(StoredJson.readLoosely(store.wtx));
        for (int call = 0; call < calls; call++) {
          final RandomSplits.Call next = RandomSplits.call(random, StoredRow.readAll(store.wtx, 1), call);
          next.run(store.wtx, next.nodeKeys());
          switch (random.nextInt(6)) {
            case 0 -> store.wtx.rollback();
            case 1 -> {
              store.wtx.rollback();
              final int target = 1 + random.nextInt(revisions.size());
              store.wtx.revertTo(target);
              store.wtx.commit();
              revisions.add(revisions.get(target - 1));
            }
            case 2 -> {
              store.wtx.commit();
              revisions.add(StoredJson.readLoosely(store.wtx));
              store.close();
              Databases.clearGlobalCaches();
              JsonIdentityIndexOracle.clearCaches();
              store = new Store(directory.resolve("database"));
            }
            default -> {
              store.wtx.commit();
              revisions.add(StoredJson.readLoosely(store.wtx));
            }
          }
          assertEquals(revisions.getLast(), StoredJson.readLoosely(store.wtx));
        }
        assertEquals(revisions.size(), store.session.getMostRecentRevisionNumber());
        for (int revision = 1; revision <= revisions.size(); revision++) {
          assertIndexesAgree(store.session, revision, revisions.get(revision - 1));
        }
      } finally {
        store.close();
      }
    } finally {
      JsonIdentityIndexOracle.clearCaches();
      SirixFiles.recursiveRemove(directory);
    }
  }

  private static void create(final Path path) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder(JsonRecords.RESOURCE).validTimePaths("validFrom", "validTo").build());
    }
  }

  private static IndexDef validTime() {
    return IndexDefs.createValidTimeIdxDef(
        Set.of(parse("/[]/validFrom", PathParser.Type.JSON), parse("/[]/validTo", PathParser.Type.JSON)), 0,
        IndexDef.DbType.JSON);
  }

  private static void assertIndexesAgree(final JsonResourceSession session, final int revision, final String nodes) {
    try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      assertEquals(nodes, StoredJson.readLoosely(rtx), "revision " + revision);
      JsonIdentityIndexOracle.assertIndexes(rtx, rtx);
      final List<StoredRow> rows = StoredRow.readAll(rtx, 1);
      final IntervalDomain domain = new IntervalDomain();
      final RelationalIntervalTree tree =
          ValidTimeIntervalIndexFactory.createReaderTree(rtx.getStorageEngineReader(), 0, domain);
      for (int month = 0; month <= 8; month++) {
        for (final Instant t : List.of(RandomSplits.month(month), RandomSplits.month(month).plusSeconds(86_400))) {
          final Set<Long> closed = new TreeSet<>();
          final Set<Long> halfOpen = new TreeSet<>();
          for (final StoredRow row : rows) {
            if (row.covers(t)) {
              halfOpen.add(row.nodeKey());
            }
            if (row.covers(t) || t.equals(row.to())) {
              closed.add(row.nodeKey());
            }
          }
          final Set<Long> stabbed = new TreeSet<>();
          tree.stab(domain.point(t), key -> assertTrue(stabbed.add(key)));
          assertEquals(closed, stabbed, "valid at " + t + " in revision " + revision);
          stabbed.clear();
          tree.stabHalfOpen(domain.point(t), key -> assertTrue(stabbed.add(key)));
          assertEquals(halfOpen, stabbed, "open at " + t + " in revision " + revision);
        }
      }
    }
  }

  private static final class Store implements AutoCloseable {
    private final Database<JsonResourceSession> database;
    private final JsonResourceSession session;
    private final JsonNodeTrx wtx;

    Store(final Path path) {
      database = Databases.openJsonDatabase(path);
      session = database.beginResourceSession(JsonRecords.RESOURCE);
      wtx = session.beginNodeTrx();
    }

    @Override
    public void close() {
      wtx.rollback();
      wtx.close();
      session.close();
      database.close();
    }
  }
}
