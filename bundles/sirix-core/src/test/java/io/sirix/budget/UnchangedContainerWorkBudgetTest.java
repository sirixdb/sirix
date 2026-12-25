package io.sirix.budget;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Work budget for TXN-312: deciding that a container page did not change reads no page.
 *
 * <p>
 * The fixture has four containers a commit has to decide about: the path summary and the DeweyID
 * container, which every writer of such a resource logs, and the CAS and the name container, which
 * are opened through the writer. A commit without a change re-instantiates the writer, and that
 * alone reads {@value #READS_PER_COMMIT} pages, as it did before the rule existed. Reading each
 * predecessor from the file for the comparison makes it four more per commit: 112 reads against 80.
 */
@Isolated
@Verifies("TXN-312")
final class UnchangedContainerWorkBudgetTest {

  private static final String RESOURCE = "resource";

  private static final int COMMITS = 8;

  private static final int READS_PER_COMMIT = 10;

  private static final WorkCapture CAPTURE = WorkCapture.of(EngineWorkCounters.SCRATCH);

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void decidingThatNothingChangedReadsNoPage(final VersioningType versioning) throws Exception {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(versioning)
                                                   .buildPathSummary(true)
                                                   .useDeweyIDs(true)
                                                   .storeDiffs(false)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"a\":1},{\"a\":2}]"), JsonNodeTrx.Commit.NO);
        final IndexDef cas = IndexDefs.createCASIdxDef(false, Type.INT,
            Set.of(new PathParser("/[]/a", PathParser.Type.JSON).parse()), 0, IndexDef.DbType.JSON);
        session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(Set.of(cas), wtx);
        wtx.commit();
        wtx.commit();

        final int before = session.getMostRecentRevisionNumber();
        CAPTURE.run(() -> {
          for (int i = 0; i < COMMITS; i++) {
            wtx.commit();
          }
        })
               .assertExactly(EngineWorkCounters.SCRATCH_READ_BORROWS, (long) COMMITS * READS_PER_COMMIT,
                   "a commit that changes nothing read other pages than its successor writer needs; four more "
                       + "per commit means the stored containers are read again to compare them")
               .assertZero(EngineWorkCounters.SCRATCH_BUFFERS_LENT, "the commits left scratch buffers lent");
        assertEquals(before + COMMITS, session.getMostRecentRevisionNumber());
      }
    }
  }
}
