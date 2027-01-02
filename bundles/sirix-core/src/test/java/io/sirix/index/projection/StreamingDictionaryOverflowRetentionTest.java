package io.sirix.index.projection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.sirix.JsonTestHelper;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.PageContainer;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.io.StorageType;
import io.sirix.io.SharedArenas;
import io.sirix.node.ValueDictionaryHeaderNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NamePage;
import io.sirix.settings.VersioningType;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Ordinary dictionary writes must release overflow-bearing record pages between storage epochs. */
final class StreamingDictionaryOverflowRetentionTest {
  private static final Path DATABASE_PATH = JsonTestHelper.PATHS.PATH1.getFile();
  private static final String RESOURCE = "streaming-overflow-retention";
  private static final int MINIMUM_EPOCHS = 32;
  /** The loop stops here so that the resident front never reaches its own share of the budget. */
  private static final int MAXIMUM_EPOCHS = 44;
  private static final int VALUES_PER_EPOCH = 256;
  /**
   * FMT-308 clause 2: a load holds its lookup entries back, so a closed generation is the only thing
   * a storage epoch of a load writes. The epochs have to see at least two of them for the residency
   * bounds below to measure anything.
   */
  private static final int REQUIRED_GENERATIONS = 2;
  /**
   * Small enough that a generation closes every few epochs, large enough that the resident value to
   * id map of the whole load still fits the same per-column budget.
   */
  private static final long GENERATION_BUDGET_BYTES = 2_752_512L;

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
    Databases.createJsonDatabase(new DatabaseConfiguration(DATABASE_PATH));
    TransactionIntentLog.resetKvlPromotionDiagnostics();
  }

  @AfterEach
  void tearDown() {
    JsonTestHelper.deleteEverything();
    Databases.getGlobalBufferManager().clearAllCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void ordinaryDictionaryGenerationsReleaseFramesBeforeCommit(final VersioningType versioningType) {
    assumeTrue(Boolean.parseBoolean(System.getProperty("sirix.commit.preallocated", "true")),
        "bounded carrier staging requires a reclaimable backend");
    assumeTrue(SharedArenas.supportsDeterministicClose(),
        "bounded carrier staging requires deterministically closed reservoirs");
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(DATABASE_PATH)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(versioningType)
                                                   .hashType(HashType.NONE)
                                                   .useDeweyIDs(false)
                                                   .storeNodeHistory(false)
                                                   .build());
    }
    final GlobalValueDictionaryWriter initialGeneration = new GlobalValueDictionaryWriter(0, GENERATION_BUDGET_BYTES);
    initialGeneration.markDecodeOnly();
    final ProjectionIndexBuilder.StreamingGlobalDictionary dictionary =
        new ProjectionIndexBuilder.StreamingGlobalDictionary(0, initialGeneration);
    long headerKey = 0L;
    int maxResidentRecordPages = 0;
    int maxResidentAfterAQuietEpoch = 0;
    int epochs = 0;
    int quietEpochs = 0;
    int generationsWritten = 0;
    boolean wroteThisEpoch = false;
    long pinnedAfterFinish = -1L;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(DATABASE_PATH);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx transaction =
            session.beginNodeTrx(Integer.MAX_VALUE, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      transaction.insertObjectAsFirstChild();
      final StorageEngineWriter writer = transaction.getStorageEngineWriter();
      // The page of the object is no dictionary page: one epoch leaves it open because it is the newest
      // (TXN-701), the next one takes it because nothing changes it.
      for (int epoch = 0; epoch < 2; epoch++) {
        writer.asyncFlush();
        writer.awaitPendingAsyncFlush();
      }
      assertEquals(0, residentRecordPages(writer), "no record page is resident before the first value");
      long durableRecords = 0L;
      while (epochs < MINIMUM_EPOCHS || generationsWritten < REQUIRED_GENERATIONS || wroteThisEpoch) {
        assertTrue(epochs < MAXIMUM_EPOCHS, "the budget stopped closing generations inside the loop: "
            + generationsWritten + " after " + epochs + " epochs");
        dictionary.bind(writer);
        for (int offset = 1; offset <= VALUES_PER_EPOCH; offset++) {
          final int id = epochs * VALUES_PER_EPOCH + offset;
          assertEquals(id, dictionary.intern(value(id)));
        }
        if (epochs != 0) {
          assertEquals(1, dictionary.intern(value(1)), "old IDs must survive a storage epoch");
        }
        dictionary.endEpoch();
        writer.asyncFlush();
        writer.awaitPendingAsyncFlush();
        final long records = durableDictionaryRecords(writer);
        wroteThisEpoch = records > durableRecords;
        if (wroteThisEpoch) {
          generationsWritten++;
          durableRecords = records;
          quietEpochs = 0;
        } else {
          quietEpochs++;
        }
        final int residentRecordPages = residentRecordPages(writer);
        maxResidentRecordPages = Math.max(maxResidentRecordPages, residentRecordPages);
        // The epoch that writes a generation leaves the newest page open (TXN-701). The first quiet epoch
        // takes it and writes its large values, the second one writes the page.
        if (quietEpochs == 1) {
          assertTrue(residentRecordPages <= 1, "only the newest page may wait: " + residentRecordPages);
        } else if (quietEpochs > 1) {
          maxResidentAfterAQuietEpoch = Math.max(maxResidentAfterAQuietEpoch, residentRecordPages);
        }
        final long activeBytes = Allocators.getInstance() instanceof FrameSlotAllocator allocator
            ? allocator.getActiveMemoryBytes()
            : -1L;
        System.out.printf(
            "epoch=%d values=%d dictionaryRecords=%d generations=%d residentRecordPages=%d pinned=%d "
                + "activeFrameBytes=%d%n",
            epochs + 1, (epochs + 1) * VALUES_PER_EPOCH, records, generationsWritten, residentRecordPages,
            writer.getLog().pinnedSize(), activeBytes);
        epochs++;
      }
      dictionary.bind(writer);
      headerKey = dictionary.finish();
      pinnedAfterFinish = TransactionIntentLog.kvlPagesPinnedByPromotion();
      System.out.printf("finish: dictionaryRecords=%d residentRecordPages=%d pinned=%d%n",
          durableDictionaryRecords(writer), residentRecordPages(writer), pinnedAfterFinish);
      transaction.commit();
    } finally {
      dictionary.release();
    }

    final long pinnedPages = TransactionIntentLog.kvlPagesPinnedByPromotion();
    final int values = epochs * VALUES_PER_EPOCH;
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(DATABASE_PATH);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      final ValueDictionaryHeaderNode header =
          GlobalValueDictionary.header(headerKey, transaction.getStorageEngineReader());
      assertNotNull(header);
      assertEquals(values, header.getEntryCount());
      for (int id = 1; id <= values; id++) {
        assertEquals(value(id), GlobalValueDictionary.value(headerKey, id, transaction.getStorageEngineReader()),
            "cold dictionary value " + id);
      }
    }
    assertTrue(generationsWritten >= REQUIRED_GENERATIONS, "the measured epochs wrote only " + generationsWritten
        + " generations, so they measured no released record page");
    assertEquals(0, maxResidentAfterAQuietEpoch,
        "a closed generation's record pages must not outlive the second epoch after it: "
            + maxResidentAfterAQuietEpoch);
    assertEquals(0L, pinnedAfterFinish, "the final lookup pass must not pin record pages either");
    assertEquals(0L, pinnedPages, "ordinary overflow records must not pin their pages until final commit");
    assertTrue(maxResidentRecordPages <= 16,
        "record-page residency must stay within the current flush windows: " + maxResidentRecordPages);
  }

  /**
   * The highest dictionary record key the store has handed out; it grows only when a batch is
   * written.
   */
  private static long durableDictionaryRecords(final StorageEngineWriter writer) {
    return writer.getNamePage(writer.getActualRevisionRootPage())
                 .getMaxNodeKey(NamePage.projectionValueDictionaryOffset(DatabaseType.JSON));
  }

  private static int residentRecordPages(final StorageEngineWriter writer) {
    int pages = 0;
    for (final PageContainer container : writer.getLog().getList()) {
      if (container != null && container.getModified() instanceof KeyValueLeafPage) {
        pages++;
      }
    }
    return pages;
  }

  private static String value(final int id) {
    return "value-" + id + "-" + "abcdefghijklmno".repeat(8);
  }
}
