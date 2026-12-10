package io.sirix.query.json;

import io.sirix.JsonTestHelper;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.query.compiler.optimizer.PlanCache;
import io.sirix.query.compiler.optimizer.stats.Histogram;
import io.sirix.query.compiler.optimizer.stats.StatisticsCatalog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Creation-time cache effects specified by docs/STORE_LOAD_FUNCTIONS_SPEC.md. */
public final class CreationIndexesTest {

  private static final Path DATABASE_PATH = JsonTestHelper.PATHS.PATH1.getFile();
  private static final String DATABASE = "creation-index-cache";
  private static final String RESOURCE = JsonTestHelper.RESOURCE;

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
    StatisticsCatalog.getInstance().clear();
  }

  @AfterEach
  void tearDown() {
    StatisticsCatalog.getInstance().clear();
    JsonTestHelper.deleteEverything();
  }

  @Test
  void creationSignalsPlansWithoutInvalidatingStatistics() {
    Databases.createJsonDatabase(new DatabaseConfiguration(DATABASE_PATH));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(DATABASE_PATH)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .validTimePaths("validFrom", "validTo")
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx wtx = session.beginNodeTrx()) {
        // Seed the public catalogue to make the specified absence of invalidation observable.
        // A fresh resource normally has no entry, which would hide an unnecessary invalidation.
        final StatisticsCatalog catalog = StatisticsCatalog.getInstance();
        final Histogram histogram = new Histogram.Builder(2).addValue(1999).build();
        catalog.put(DATABASE, RESOURCE, "year", histogram);
        final long schemaVersion = PlanCache.indexSchemaVersion();

        ValidTimeIndexes.createValidTimeIndexesIfConfigured(session, wtx, DATABASE);

        assertSame(histogram, catalog.get(DATABASE, RESOURCE, "year"),
            "creation-time building must not invalidate statistics (store/load specification)");
        assertTrue(PlanCache.indexSchemaVersion() > schemaVersion,
            "plans compiled before index creation must be reconsidered");
        assertEquals(0, session.getMostRecentRevisionNumber(), "the builder must leave the commit to its caller");
        wtx.commit();
      }
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertEquals(1, session.getMostRecentRevisionNumber());
        final var indexes = session.getRtxIndexController(1).getIndexes();
        assertEquals(1, indexes.getNrOfIndexDefsWithType(IndexType.VALIDTIME));
        assertEquals(2, indexes.getNrOfIndexDefsWithType(IndexType.CAS));
      }
    }
  }
}
