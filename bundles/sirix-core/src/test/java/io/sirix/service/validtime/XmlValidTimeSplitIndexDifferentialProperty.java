package io.sirix.service.validtime;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.XmlIndexOracle;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Random splits of XML records with commits, rollbacks, reverts and cold reopens. At every revision
 * the NAME, PATH and CAS indexes say what a walk of the document says. The valid-time index of XML
 * does not exist yet (VER-403).
 */
final class XmlValidTimeSplitIndexDifferentialProperty {

  @Property(tries = 40)
  @Verifies("VTP-501")
  void everyIndexAgreesWithAScanAtEveryRevision(@ForAll final Random random,
      @ForAll @IntRange(min = 1, max = 10) final int count, @ForAll @IntRange(min = 2, max = 7) final int calls,
      @ForAll final boolean attributes) throws IOException {
    final Path directory = Files.createTempDirectory("valid-time-split-xml-index");
    final Path path = directory.resolve("database");
    create(path, attributes);
    try {
      final List<String> revisions = new ArrayList<>();
      Store store = new Store(path);
      try {
        // The indexes are declared on the empty resource, so that listeners maintain all of them.
        store.session.getWtxIndexController(store.wtx.getRevisionNumber())
                     .createIndexes(XmlIndexOracle.definitions(), store.wtx);
        store.wtx.insertSubtreeAsFirstChild(
            XmlShredder.createStringReader(RandomSplits.xmlRecords(random, count, attributes)), XmlNodeTrx.Commit.No);
        store.wtx.commit();
        revisions.add(StoredXml.nodes(store.wtx));
        for (int call = 0; call < calls; call++) {
          final RandomSplits.Call next = RandomSplits.call(random, StoredRow.readAll(store.wtx), call);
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
              revisions.add(StoredXml.nodes(store.wtx));
              store.close();
              Databases.clearGlobalCaches();
              store = new Store(path);
            }
            default -> {
              store.wtx.commit();
              revisions.add(StoredXml.nodes(store.wtx));
            }
          }
          assertEquals(revisions.getLast(), StoredXml.nodes(store.wtx));
        }
        assertEquals(revisions.size(), store.session.getMostRecentRevisionNumber());
        for (int revision = 1; revision <= revisions.size(); revision++) {
          try (XmlNodeReadOnlyTrx rtx = store.session.beginNodeReadOnlyTrx(revision)) {
            assertEquals(revisions.get(revision - 1), StoredXml.nodes(rtx), "revision " + revision);
            XmlIndexOracle.assertIndexesAgree(rtx);
          }
        }
      } finally {
        store.close();
      }
    } finally {
      SirixFiles.recursiveRemove(directory);
    }
  }

  private static void create(final Path path, final boolean attributes) {
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    final String kind = attributes
        ? "@"
        : "";
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(XmlRecords.RESOURCE)
                                                   .validTimePaths(kind + "validFrom", kind + "validTo")
                                                   .build());
    }
  }

  private static final class Store implements AutoCloseable {
    private final Database<XmlResourceSession> database;
    private final XmlResourceSession session;
    private final XmlNodeTrx wtx;

    Store(final Path path) {
      database = Databases.openXmlDatabase(path);
      session = database.beginResourceSession(XmlRecords.RESOURCE);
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
