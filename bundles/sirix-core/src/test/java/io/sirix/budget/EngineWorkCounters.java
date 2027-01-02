/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.ScratchStats;
import io.sirix.cache.ScratchUse;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.cache.PageCache;
import io.sirix.io.filechannel.FileChannelReader;
import io.sirix.io.filechannel.FileChannelWriter;
import io.sirix.index.hot.HOTIndexWriter;
import io.sirix.index.interval.HotOrderedStore;
import io.sirix.index.name.NameIndexRecheck;
import io.sirix.index.path.summary.RepeatedNames;
import io.sirix.index.interval.ValidTimeReadCache;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.changelog.ChangeLogStorage;
import io.sirix.index.projection.ProjectionAggregateRows;
import io.sirix.index.projection.ProjectionColumnScan;
import io.sirix.index.projection.ProjectionColumnStore;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionRecordKeySet;
import io.sirix.page.ChunkedBodyConfig;
import io.sirix.page.PageKind;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.row.RowFormDiagnostics;
import io.sirix.settings.VersioningType;
import io.sirix.utils.ReplayWorkDiagnostics;

import java.util.List;
import java.util.Locale;
import java.util.function.LongSupplier;

/**
 * The storage engine's own work counters, as {@link WorkCounter}s a budget test can capture.
 *
 * <p>
 * Nothing here counts anything itself: every entry reads a figure the engine already maintains, so
 * the numbers are the ones a benchmark campaign or an investigation would quote. Add a counter to
 * the engine only when a path a test must guard has none, keep it off the hot path (see how
 * {@code VersioningType} gates its merge counters and why {@code AbstractReader} does not gate its
 * chunk-read counters), then list it here and in the README beside this class.
 */
public final class EngineWorkCounters {

  private EngineWorkCounters() {
    throw new AssertionError("no instances");
  }

  private static ScratchStats scratch() {
    return Allocators.getInstance().scratchStats();
  }

  private static WorkCounter scratchBorrows(final ScratchUse use, final String what) {
    return WorkCounter.alwaysOn("scratch.borrows." + use.name().toLowerCase(Locale.ROOT),
        "scratch buffers borrowed from the allocator for " + what, () -> scratch().acquisitions(use));
  }

  /** Borrows for the bytes a page, run, region or revision read lands in. */
  public static final WorkCounter SCRATCH_READ_BORROWS = scratchBorrows(ScratchUse.READ, "a read to land in");

  /** Borrows for page serialization, one per page plus one per growth. */
  public static final WorkCounter SCRATCH_SERIALIZATION_BORROWS =
      scratchBorrows(ScratchUse.SERIALIZATION, "a page to be serialized into");

  /** Borrows for a storage writer's flush and append buffers. */
  public static final WorkCounter SCRATCH_COMMIT_FLUSH_BORROWS =
      scratchBorrows(ScratchUse.COMMIT_FLUSH, "a storage writer's flush or append buffer");

  /**
   * Borrows for codec staging: the blob a page body is assembled in or decompressed into, a lazily
   * read chunk's expansion, a decoder's landing area, LZ4's native copies.
   */
  public static final WorkCounter SCRATCH_CODEC_BORROWS = scratchBorrows(ScratchUse.CODEC, "codec staging");

  /**
   * Borrows for page-internal staging: the buffer a page's records are serialized through when they
   * are placed, a side-slot image, an off-frame field resize.
   */
  public static final WorkCounter SCRATCH_PAGE_BORROWS = scratchBorrows(ScratchUse.PAGE, "page-internal staging");

  /**
   * Borrows for a storage writer's own file I/O: a revision record, the revision-record ring written
   * to the beacon slots, the block of zeros a preallocated range is filled with, a spilled page's
   * copy, a revision root's validation window.
   */
  public static final WorkCounter SCRATCH_WRITE_IO_BORROWS =
      scratchBorrows(ScratchUse.WRITE_IO, "a storage writer's own file I/O");

  /** Borrows for the 256 KiB slabs a bulk import's chunks are handed to its builders in. */
  public static final WorkCounter SCRATCH_IMPORT_BORROWS =
      scratchBorrows(ScratchUse.IMPORT, "a slab of a bulk import's chunk");

  /** Borrows for the lanes a windowed projection access decodes a window of one column into. */
  public static final WorkCounter SCRATCH_PROJECTION_BORROWS =
      scratchBorrows(ScratchUse.PROJECTION, "a window's lanes of one projection column");

  /**
   * Scratch buffers given fresh backing because no resident buffer of their capacity was idle. Zero
   * over a warm path: the allocator kept what the path returned before.
   */
  public static final WorkCounter SCRATCH_BUFFERS_CREATED = WorkCounter.alwaysOn("scratch.created",
      "scratch buffers the allocator gave fresh backing instead of lending a resident one",
      () -> scratch().totalCreated());

  /**
   * Scratch buffers a lease holds. A gauge: over a capture it reads how many more buffers are lent
   * after the captured work than before it, so zero means the work returned everything it borrowed.
   */
  public static final WorkCounter SCRATCH_BUFFERS_LENT = WorkCounter.alwaysOn("scratch.lent",
      "scratch buffers lent now; over a capture, the buffers it left lent", () -> scratch().totalLentBuffers());

  /** Borrows refused because the allocator's budget had no room. */
  public static final WorkCounter SCRATCH_REFUSALS = WorkCounter.alwaysOn("scratch.refusals",
      "scratch borrows the allocator's budget had no room for", () -> scratch().refusals());

  /** Returns rejected because the buffer had been returned already: a double release somewhere. */
  public static final WorkCounter SCRATCH_STALE_RETURNS = WorkCounter.alwaysOn("scratch.staleReturns",
      "scratch returns rejected as stale or repeated", () -> scratch().staleReleases());

  /** Every scratch counter, for a capture that guards how a path uses the allocator's buffers. */
  public static final List<WorkCounter> SCRATCH =
      List.of(SCRATCH_READ_BORROWS, SCRATCH_SERIALIZATION_BORROWS, SCRATCH_COMMIT_FLUSH_BORROWS, SCRATCH_CODEC_BORROWS,
          SCRATCH_PAGE_BORROWS, SCRATCH_WRITE_IO_BORROWS, SCRATCH_IMPORT_BORROWS, SCRATCH_PROJECTION_BORROWS,
          SCRATCH_BUFFERS_CREATED, SCRATCH_BUFFERS_LENT, SCRATCH_REFUSALS, SCRATCH_STALE_RETURNS);

  public static final WorkCounter TEMPORAL_GROUP_HEADS_VISITED = WorkCounter.gated("temporal.groupHeadsVisited",
      "one dictionary head counted during admission", TemporalAggregateStorage::groupHeadsVisited,
      "-Dsirix.hot.mergeDiag=true", TemporalAggregateStorage::workDiagnosticsEnabled);

  public static final WorkCounter TEMPORAL_GROUP_HEADS_DECODED = WorkCounter.gated("temporal.groupHeadsDecoded",
      "one dictionary head decoded after admission", TemporalAggregateStorage::groupHeadsDecoded,
      "-Dsirix.hot.mergeDiag=true", TemporalAggregateStorage::workDiagnosticsEnabled);

  public static final WorkCounter TEMPORAL_PART_CHUNKS_READ = WorkCounter.gated("temporal.partChunksRead",
      "one aggregate part chunk requested", TemporalAggregateStorage::partChunksRead, "-Dsirix.hot.mergeDiag=true",
      TemporalAggregateStorage::workDiagnosticsEnabled);

  public static final WorkCounter TEMPORAL_HEADS_READ = WorkCounter.gated("temporal.headsRead",
      "one group-head slot requested for replay", TemporalAggregateStorage::headsRead, "-Dsirix.hot.mergeDiag=true",
      TemporalAggregateStorage::workDiagnosticsEnabled);

  public static final WorkCounter TEMPORAL_SLOTS_WRITTEN = WorkCounter.gated("temporal.slotsWritten",
      "one aggregate header, head, part or mapping slot written", TemporalAggregateStorage::slotsWritten,
      "-Dsirix.hot.mergeDiag=true", TemporalAggregateStorage::workDiagnosticsEnabled);

  public static final WorkCounter CHANGE_LOG_CHUNKS_READ =
      WorkCounter.gated("changeLog.chunksRead", "one persisted slab data chunk requested", ChangeLogStorage::chunksRead,
          "-Dsirix.changelog.workDiag=true", () -> Boolean.getBoolean("sirix.changelog.workDiag"));

  public static final WorkCounter AGGREGATE_PROJECTION_ROW_GROUPS_READ =
      WorkCounter.gated("aggregate.projectionRowGroupsRead",
          "one projection row group requested by aggregate build or replay", ProjectionAggregateRows::rowGroupsRead,
          "-Dsirix.changelog.workDiag=true", () -> Boolean.getBoolean("sirix.changelog.workDiag"));

  public static final List<WorkCounter> TEMPORAL_READS =
      List.of(TEMPORAL_GROUP_HEADS_VISITED, TEMPORAL_GROUP_HEADS_DECODED, TEMPORAL_PART_CHUNKS_READ);

  public static final WorkCounter VALID_TIME_INTERVAL_REFS = WorkCounter.gated("validTime.intervalRefs",
      "one record reference emitted by an interval store scan", HotOrderedStore::intervalRefsEmitted,
      "-Dsirix.validTime.scanDiag=true", HotOrderedStore::scanDiagnosticsEnabled);

  public static final WorkCounter VALID_TIME_POSTING_REFS = WorkCounter.gated("validTime.postingRefs",
      "one record reference emitted by a membership, verification or order posting scan",
      HotOrderedStore::postingRefsEmitted, "-Dsirix.validTime.scanDiag=true", HotOrderedStore::scanDiagnosticsEnabled);

  public static final WorkCounter VALID_TIME_POSTING_LOOKUPS =
      WorkCounter.gated("validTime.postingLookups", "one membership, verification or order posting lookup",
          HotOrderedStore::postingLookups, "-Dsirix.validTime.scanDiag=true", HotOrderedStore::scanDiagnosticsEnabled);

  public static final WorkCounter VALID_TIME_POSTING_CHUNKS = WorkCounter.gated("validTime.postingChunks",
      "one compressed posting chunk read without enumerating its references", HotOrderedStore::postingChunksRead,
      "-Dsirix.validTime.scanDiag=true", HotOrderedStore::scanDiagnosticsEnabled);

  public static final WorkCounter VALID_TIME_MASK_HITS = WorkCounter.gated("validTime.maskHits",
      "one immutable companion posting mask served from the session revision cache", ValidTimeReadCache::maskHits,
      "-Dsirix.validTime.scanDiag=true", HotOrderedStore::scanDiagnosticsEnabled);

  public static final WorkCounter VALID_TIME_EVIDENCE_VISITS = WorkCounter.gated("validTime.evidenceVisits",
      "one companion posting chunk decoded or immutable mask served from the revision cache",
      () -> HotOrderedStore.postingChunksRead() + ValidTimeReadCache.maskHits(), "-Dsirix.validTime.scanDiag=true",
      HotOrderedStore::scanDiagnosticsEnabled);

  public static final WorkCounter INDEX_ROOT_LOADS =
      WorkCounter.gated("index.rootLoads", "one index root page loaded on a metadata cache miss",
          PageCache::indexRootLoads, "-Dsirix.validTime.scanDiag=true", HotOrderedStore::scanDiagnosticsEnabled);
  // ===== Projection leaf pruning ===========================================

  public static final WorkCounter PROJECTION_MASKED_TAIL_DEFERRALS = WorkCounter.gated("projection.maskedTailDeferrals",
      "one open-tail directory batch deferred until masked payload fetching",
      ProjectionIndexHOTStorage::maskedTailDeferrals, "-Dsirix.projection.segmentDiag=true",
      ProjectionColumnStore::segmentDiagEnabled);

  public static final WorkCounter PROJECTION_TAIL_BODY_READS = WorkCounter.gated("projection.tailBodyReads",
      "one base BODY segment read directly for a committed open-tail merge",
      ProjectionIndexHOTStorage::tailBodySegmentsRead, "-Dsirix.projection.segmentDiag=true",
      ProjectionColumnStore::segmentDiagEnabled);

  public static final WorkCounter PROJECTION_BODY_SEGMENTS = WorkCounter.gated("projection.bodySegments",
      "one projection BODY segment requested", ProjectionColumnStore::bodySegmentsFetched,
      "-Dsirix.projection.segmentDiag=true", ProjectionColumnStore::segmentDiagEnabled);

  public static final WorkCounter PROJECTION_KEY_SET_ADVANCES = WorkCounter.alwaysOn("projection.keySetAdvances",
      "one sorted source key advanced during row-mask construction", ProjectionRecordKeySet::keySetAdvances);

  public static final WorkCounter PROJECTION_LOOKUP_DESCRIPTORS = WorkCounter.gated("projection.lookupDescriptors",
      "one descriptor read by persisted row-mask lookup", ProjectionRecordKeySet::lookupDescriptorsRead,
      "-Dsirix.projection.segmentDiag=true", ProjectionColumnStore::segmentDiagEnabled);

  public static final WorkCounter PROJECTION_LOOKUP_KEYS = WorkCounter.gated("projection.lookupKeys",
      "one KEYS segment read by persisted row-mask lookup", ProjectionRecordKeySet::lookupKeySegmentsRead,
      "-Dsirix.projection.segmentDiag=true", ProjectionColumnStore::segmentDiagEnabled);

  public static final WorkCounter PROJECTION_DENSE_ROWS = WorkCounter.gated("projection.denseRows",
      "one row visited by dense row-mask construction", ProjectionRecordKeySet::denseRowsVisited,
      "-Dsirix.projection.segmentDiag=true", ProjectionColumnStore::segmentDiagEnabled);

  public static final WorkCounter PROJECTION_BLOCKS_SUMMED = WorkCounter.gated("projection.blocksSummed",
      "one block of two to eight packed codes added up at once", ProjectionColumnStore::blocksSummed,
      "-Dsirix.projection.segmentDiag=true", ProjectionColumnStore::segmentDiagEnabled);

  public static final WorkCounter PROJECTION_CODES_LOADED_ONE_BY_ONE =
      WorkCounter.gated("projection.codesLoadedOneByOne", "one packed code decoded with a load of its own",
          ProjectionColumnStore::codesLoadedOneByOne, "-Dsirix.projection.segmentDiag=true",
          ProjectionColumnStore::segmentDiagEnabled);

  public static final WorkCounter PROJECTION_CODES_DECODED_IN_PAIRS =
      WorkCounter.gated("projection.codesDecodedInPairs", "one packed code decoded from a load that holds two",
          ProjectionColumnStore::codesDecodedInPairs, "-Dsirix.projection.segmentDiag=true",
          ProjectionColumnStore::segmentDiagEnabled);

  public static final WorkCounter PROJECTION_CODES_READ_AT_END = WorkCounter.gated("projection.codesReadAtEnd",
      "one packed code summed behind a look for the end of the segment", ProjectionColumnStore::codesReadAtEnd,
      "-Dsirix.projection.segmentDiag=true", ProjectionColumnStore::segmentDiagEnabled);

  public static final WorkCounter PROJECTION_DICTIONARY_ENTRIES = WorkCounter.gated("projection.dictionaryEntries",
      "one entry of an integer dictionary read from its segment", ProjectionColumnStore::dictionaryEntriesRead,
      "-Dsirix.projection.segmentDiag=true", ProjectionColumnStore::segmentDiagEnabled);

  public static final WorkCounter PROJECTION_DICTIONARY_SLOTS = WorkCounter.gated("projection.dictionarySlots",
      "one place looked at for the integer dictionary entry of a cell", ProjectionColumnStore::dictionarySlotsProbed,
      "-Dsirix.projection.segmentDiag=true", ProjectionColumnStore::segmentDiagEnabled);

  public static final WorkCounter PROJECTION_KEY_SEGMENTS = WorkCounter.gated("projection.keySegments",
      "one projection KEYS segment requested", ProjectionColumnStore::keySegmentsFetched,
      "-Dsirix.projection.segmentDiag=true", ProjectionColumnStore::segmentDiagEnabled);

  /**
   * Leaves a projection scan dropped from its keep mask before any column segment was fetched —
   * descriptor zones, string fingerprints, and the index-routed row source's record-key ranges. A
   * masked scan over N leaves of which K hold an admitted key must read K leaves: this is the figure
   * that says the other N − K were never fetched.
   */
  public static final WorkCounter PROJECTION_LEAVES_PRUNED = WorkCounter.alwaysOn("projection.leavesPruned",
      "one projection leaf dropped by a scan's keep mask before its segments were fetched",
      ProjectionColumnScan::leavesPrunedCount);

  // ===== HOT leaf pages =====================================================

  /**
   * Complete HOT leaf reconstructions plus requested-slot fragment walks. A slot walk counts once
   * even when its raw images hit the fragment cache; complete-leaf and mini-page hits skip this work.
   * A {@code FULL}-versioned resource bypasses the merge and contributes zero.
   */
  public static final WorkCounter HOT_LEAF_LOADS = WorkCounter.gated("hot.leafLoads",
      "one HOT leaf resolved from storage (complete reconstruction or requested-slot lookup)",
      () -> VersioningType.singleFragmentReads() + VersioningType.completeDumpShortCircuits()
          + VersioningType.multiFragmentMerges() + VersioningType.pointLeafReads(),
      "-Dsirix.hot.mergeDiag=true", VersioningType::hotMergeDiagEnabled);

  /**
   * Older fragments inspected during reconstruction or slot lookup, including fragment-cache hits.
   */
  public static final WorkCounter HOT_FRAGMENTS_WALKED =
      WorkCounter.gated("hot.fragmentsWalked", "one older HOT fragment inspected during reconstruction or slot lookup",
          () -> VersioningType.fragmentsWalked() + VersioningType.pointFragmentsWalked(), "-Dsirix.hot.mergeDiag=true",
          VersioningType::hotMergeDiagEnabled);

  /** The HOT leaf counters. Gated: the module's {@code test} block must provide the property. */
  public static final List<WorkCounter> HOT_LEAVES = List.of(HOT_LEAF_LOADS, HOT_FRAGMENTS_WALKED);

  /**
   * Routing steps through HOT indirect nodes; see {@link HOTIndirectPage#indirectRoutingSteps()} for
   * the counted operations. Capture one lookup to measure its path depth and detect a degraded spine
   * (FMT-306).
   */
  public static final WorkCounter HOT_INDIRECT_ROUTING_STEPS =
      WorkCounter.gated("hot.indirectRoutingSteps", "one routing step through a HOT indirect node",
          HOTIndirectPage::indirectRoutingSteps, "-Dsirix.hot.mergeDiag=true", VersioningType::hotMergeDiagEnabled);

  /** Native lane reads during a HOT suffix comparison, excluding its fixed length header. */
  public static final WorkCounter HOT_SUFFIX_PROBE_READS =
      WorkCounter.gated("hot.suffixProbeReads", "one native suffix lane inspected during binary search",
          HOTLeafPage::suffixProbeReads, "-Dsirix.hot.mergeDiag=true", VersioningType::hotMergeDiagEnabled);

  /** Words of a stored leaf's sections that were not read with one load (FMT-236). */
  public static final WorkCounter HOT_CHECKED_WORD_LOADS =
      WorkCounter.gated("hot.checkedWordLoads", "one word of a stored leaf read with a check of each byte's place",
          HOTLeafPage::checkedWordLoads, "-Dsirix.hot.mergeDiag=true", VersioningType::hotMergeDiagEnabled);

  /** Suffix words of stored leaves that were compared outside a search (FMT-236). */
  public static final WorkCounter HOT_PACKED_COMPARISON_READS =
      WorkCounter.gated("hot.packedComparisonReads", "one suffix word of a stored leaf compared outside a search",
          HOTLeafPage::packedComparisonReads, "-Dsirix.hot.mergeDiag=true", VersioningType::hotMergeDiagEnabled);

  /** Side-reference map accesses, including absent overflow references of inline slots. */
  public static final WorkCounter HOT_SIDE_REFERENCE_READS =
      WorkCounter.gated("hot.sideReferenceReads", "one overflow-reference map probe", HOTLeafPage::sideReferenceReads,
          "-Dsirix.hot.mergeDiag=true", VersioningType::hotMergeDiagEnabled);

  /** Append-only posting changes, excluding operations folded directly into the base. */
  public static final WorkCounter POSTING_DELTA_WRITES =
      WorkCounter.gated("hot.postingDeltaWrites", "one single-posting delta slot written",
          HOTIndexWriter::postingDeltaWrites, "-Dsirix.hot.mergeDiag=true", VersioningType::hotMergeDiagEnabled);

  /** A bounded set of changes materialized into one base posting chunk. */
  public static final WorkCounter POSTING_DELTA_FOLDS =
      WorkCounter.gated("hot.postingDeltaFolds", "one posting chunk folded in memory and replaced",
          HOTIndexWriter::postingDeltaFolds, "-Dsirix.hot.mergeDiag=true", VersioningType::hotMergeDiagEnabled);

  /**
   * Record reads the NAME index's exact re-check performed. A name inside the routable key bound is
   * stored and answered by its whole key, so it must cost none of these; only a name longer than the
   * bound shares its stored key with others and has to ask each candidate node for its real name
   * (FMT-305).
   */
  public static final WorkCounter NAME_RECHECK_RECORD_READS = WorkCounter.alwaysOn("name.recheckRecordReads",
      "one record read by the NAME index's exact re-check of a truncated key's candidates",
      NameIndexRecheck::recheckRecordReads);

  /** Members of an object read to find out whether a new one repeats a name (TXN-915). */
  public static final WorkCounter REPEATED_NAME_MEMBER_READS = WorkCounter.alwaysOn("json.repeatedNameMemberReads",
      "one member of an object read to look for a repeated name", RepeatedNames::membersRead);

  /** What the short loop over members of one kind does not do for these reads. */
  public static final WorkCounter REPEATED_NAME_LONG_STEPS = WorkCounter.alwaysOn("json.repeatedNameLongSteps",
      "a change to other 64 records, a member that the short loop did not read, or a record next to its page",
      RepeatedNames::stepsInLongWay);

  public static final List<WorkCounter> HOT_POSTINGS = List.of(POSTING_DELTA_WRITES, POSTING_DELTA_FOLDS);

  // ===== Batched page reads (FILE_CHANNEL) ==================================

  /**
   * Forces of data files: a durable commit's write-ahead barrier and its beacon flush, and nothing
   * else on the commit path (a writer closed after its commit has nothing left to force).
   */
  public static final WorkCounter DATA_FILE_FORCES = WorkCounter.alwaysOn("io.dataFileForces",
      "one force (fdatasync or fsync) of a resource's data file", FileChannelWriter::dataFileForces);

  /** Coalesced runs: near-adjacent pages of one batch read with two positional reads in total. */
  public static final WorkCounter READ_RUNS = WorkCounter.alwaysOn("read.coalescedRuns",
      "one coalesced run of near-adjacent pages: a span read plus the last page's body", FileChannelReader::runCount);

  /** Bytes those runs covered; a multiple of the pages' size means a region was read repeatedly. */
  public static final WorkCounter READ_RUN_SPAN_BYTES = WorkCounter.alwaysOn("read.runSpanBytes",
      "one byte covered by a coalesced run's span read, gaps between its pages included",
      FileChannelReader::runSpanBytes);

  /** Run members re-read exactly because their body crossed the next member's offset. */
  public static final WorkCounter READ_RUN_FALLBACKS = WorkCounter.alwaysOn("read.runFallbacks",
      "one page of a coalesced run re-read on its own because it did not end before its successor",
      FileChannelReader::runFallbacks);

  /** Batch members that found no neighbour to coalesce with: the scalar path inside a batch. */
  public static final WorkCounter READ_SINGLETONS = WorkCounter.alwaysOn("read.batchSingletons",
      "one page of a batch read on its own because no other member was near-adjacent",
      FileChannelReader::runSingletons);

  /** The batched-read counters of the file-channel backend; the memory-mapped reader has none. */
  public static final List<WorkCounter> BATCHED_READS =
      List.of(READ_RUNS, READ_RUN_SPAN_BYTES, READ_RUN_FALLBACKS, READ_SINGLETONS);

  // ===== Projection payload materialization =================================

  /**
   * Windowed engagements of a projection handle. The page-level lazy loads that share this figure are
   * counted only under {@code -Dsirix.chunkedBody.diag}; the projection events are unconditional.
   */
  public static final WorkCounter LAZY_LOADS = WorkCounter.alwaysOn("chunked.lazyLoads",
      "one projection handle served through windowed payload loads", ChunkedBodyConfig::lazyLoads);

  public static final WorkCounter CHUNK_MATERIALIZATIONS = WorkCounter.alwaysOn("chunked.chunkMaterializations",
      "one window of projection leaves materialized", ChunkedBodyConfig::chunkMaterializations);

  /**
   * Whole-projection materializations. At scale this must stay zero: a projection over the eager
   * budget that is materialized whole anyway is the entire index pulled into memory for one query.
   */
  public static final WorkCounter EAGER_FALLBACKS = WorkCounter.alwaysOn("chunked.eagerFallbacks",
      "one projection handle materialized whole instead of through windows", ChunkedBodyConfig::eagerFallbacks);

  /** The benchmark runner's {@code # chunked:} line. */
  public static final List<WorkCounter> CHUNKED_BODIES = List.of(LAZY_LOADS, CHUNK_MATERIALIZATIONS, EAGER_FALLBACKS);

  // ===== Overflow payload decode ============================================

  /**
   * Compressed overflow payloads whose stored tokens were scanned ahead of their decode. A payload
   * within the reader's decode landing is verified by the decode itself (FMT-216), so this stays zero
   * for it; a payload beyond the landing counts one.
   */
  public static final WorkCounter OVERFLOW_TOKEN_SCANS = WorkCounter.alwaysOn("overflow.tokenScans",
      "one compressed overflow payload's token stream scanned before its decode", PageKind::overflowTokenScans);

  // ===== Transaction intent log =============================================

  /**
   * Record pages promoted into the intent log's pinned region because a page they reference could not
   * be written ahead of the commit. Pinned pages leave only at the final commit, so this growing with
   * the load is memory growing with the load.
   */
  public static final WorkCounter KVL_PAGES_PINNED_BY_PROMOTION = WorkCounter.alwaysOn("til.kvlPagesPinnedByPromotion",
      "one record page pinned until the final commit", TransactionIntentLog::kvlPagesPinnedByPromotion);

  public static final WorkCounter KVL_PAGES_RETRIED_NEXT_EPOCH = WorkCounter.alwaysOn("til.kvlPagesRetriedNextEpoch",
      "one record page whose flush was deferred to the next epoch", TransactionIntentLog::kvlPagesRetriedNextEpoch);

  public static final List<WorkCounter> INTENT_LOG =
      List.of(KVL_PAGES_PINNED_BY_PROMOTION, KVL_PAGES_RETRIED_NEXT_EPOCH);

  // ===== Index catalogue ====================================================

  /**
   * Listings of a resource's {@code indexes/} directory. The directory holds one catalogue file per
   * catalogue change, and a session that resolves a catalogue by listing it reads every one of them;
   * a writer that did so on every commit did work proportional to the number of catalogue files.
   */
  public static final WorkCounter INDEX_CATALOGUE_LISTINGS =
      WorkCounter.alwaysOn("catalogue.directoryListings", "one listing of a resource's index-catalogue directory",
          AbstractResourceSession::indexCatalogueDirectoryListings);

  /**
   * Catalogue files written ({@code indexes/<revision>.xml}). Each one is a file creation, an XML
   * materialization and a metadata fsync on the commit path, so a commit that did not change its
   * definitions must write none.
   */
  public static final WorkCounter INDEX_CATALOGUE_FILES_WRITTEN = WorkCounter.alwaysOn("catalogue.filesWritten",
      "one index-catalogue file written by a commit", AbstractResourceSession::indexCatalogueFilesWritten);

  // ===== Identity replay and source diff bookkeeping =======================

  public static final WorkCounter REPLAY_RECORD_VISITS = replay("replay.recordVisits",
      "one node cursor move, storage lookup or prepare call, including nested fallbacks and commit lifecycle work",
      ReplayWorkDiagnostics::recordVisits);
  public static final WorkCounter LIFECYCLE_DOCUMENT_VISITS = replay("lifecycle.documentVisits",
      "one document cursor move, storage lookup or preparation, including nested delegations",
      ReplayWorkDiagnostics::documentVisits);
  public static final WorkCounter REPLAY_PATH_STEPS = replay("replay.pathSteps",
      "one path-summary cursor move, including cached moves and commit-time writer initialization",
      ReplayWorkDiagnostics::pathSteps);
  public static final WorkCounter REPLAY_CREATED_IDENTITIES = replay("replay.createdIdentities",
      "one staged document identity absent from the exact base epoch", ReplayWorkDiagnostics::createdIdentities);
  public static final WorkCounter REPLAY_STAGED_RECORDS = replay("replay.stagedRecords",
      "one detached document record staged before link installation", ReplayWorkDiagnostics::stagedRecords);
  public static final WorkCounter REPLAY_ANCESTOR_STEPS = replay("replay.ancestorSteps",
      "one parent hop while proving changed identities reach the validated document root",
      ReplayWorkDiagnostics::ancestorSteps);
  public static final WorkCounter REPLAY_SIDECAR_READS =
      replay("replay.sidecarReads", "one attempted presentation sidecar read", ReplayWorkDiagnostics::sidecarReads);
  public static final WorkCounter REPLAY_SIDECAR_IDENTITY_REFUSALS = replay("replay.sidecarIdentityRefusals",
      "one presentation sidecar refused for naming another resource incarnation",
      ReplayWorkDiagnostics::sidecarIdentityRefusals);
  public static final WorkCounter REPLAY_FALLBACK_PAGES = replay("replay.fallbackPages",
      "one authoritative indirect-page or complete-leaf resolution, including guard retries",
      ReplayWorkDiagnostics::fallbackPages);
  public static final WorkCounter DIFF_BOOKKEEPING = replay("diff.bookkeepingOperations",
      "one pending-diff keyed operation, entry visited by an iterator, or entry cleared",
      ReplayWorkDiagnostics::bookkeepingOperations);
  public static final WorkCounter REPLAY_PROJECTION_ROWS = replay("replay.projectionRows",
      "one old row removal or final row insertion queued by a projection identity epoch",
      ReplayWorkDiagnostics::projectionIdentityRows);
  public static final WorkCounter REPLAY_PROJECTION_LABEL_BYTES =
      replay("replay.projectionLabelBytes", "one byte allocated for a final projection identity row's order label",
          ReplayWorkDiagnostics::projectionIdentityLabelBytes);
  public static final WorkCounter REPLAY_VALID_TIME_BOUND_FIELDS = replay("replay.validTimeBoundFields",
      "one direct child inspected while the valid-time listener reconstructs an object's bounds",
      ReplayWorkDiagnostics::validTimeBoundFields);
  public static final WorkCounter REPLAY_PROJECTION_ORDER_SLOTS = replay("replay.projectionOrderSlots",
      "one projection structural-order slot requested, including an absent unlabelled slot",
      ReplayWorkDiagnostics::projectionOrderSlots);
  public static final WorkCounter REPLAY_PROJECTION_RECORD_READS =
      replay("replay.projectionRecordReads", "one document record requested by the projection maintenance listener",
          ReplayWorkDiagnostics::projectionRecordReads);
  public static final List<WorkCounter> REPLAY =
      List.of(REPLAY_RECORD_VISITS, REPLAY_PATH_STEPS, REPLAY_CREATED_IDENTITIES, REPLAY_STAGED_RECORDS,
          REPLAY_ANCESTOR_STEPS, REPLAY_SIDECAR_READS, REPLAY_SIDECAR_IDENTITY_REFUSALS, REPLAY_FALLBACK_PAGES,
          DIFF_BOOKKEEPING, REPLAY_PROJECTION_ROWS, REPLAY_PROJECTION_LABEL_BYTES, REPLAY_VALID_TIME_BOUND_FIELDS,
          REPLAY_PROJECTION_ORDER_SLOTS, REPLAY_PROJECTION_RECORD_READS);

  // ===== Row pages ==========================================================

  public static final WorkCounter ROW_PAGE_LOOKUPS = rowForm("rowform.pageLookups",
      "one document page asked for by a cursor or for a record, in whatever form it is", RowFormDiagnostics::pageLookups);
  public static final WorkCounter ROW_LONG_WAYS_TO_PAGES = rowForm("rowform.longWaysToPages",
      "one document page looked for on the way of all indexes", RowFormDiagnostics::longWaysToPages);
  public static final WorkCounter ROW_LOOKUPS =
      rowForm("rowform.rowLookups", "one search for the row of a slot", RowFormDiagnostics::rowLookups);
  public static final WorkCounter ROW_LONG_WAYS = rowForm("rowform.longWays",
      "one record of a row page looked for on the way of all forms", RowFormDiagnostics::longWays);
  public static final WorkCounter ROW_SHAPE_LONGS =
      rowForm("rowform.shapeLongs", "one long read from a shape in memory", RowFormDiagnostics::shapeLongs);
  public static final WorkCounter ROW_PAGE_LONGS = rowForm("rowform.pageLongs",
      "one load of up to eight bytes from the memory of an opened row page", RowFormDiagnostics::pageLongs);
  public static final WorkCounter ROW_LANE_WIDTHS = rowForm("rowform.laneWidths",
      "one width of a link lane compared with the best form so far", RowFormDiagnostics::laneWidths);
  public static final WorkCounter ROW_PLACES_OF_VALUES = rowForm("rowform.placesOfValues",
      "the place of one value written into the table of an opened row page", RowFormDiagnostics::placesOfValues);
  public static final WorkCounter ROW_TEXTS_WRITTEN_OUT = rowForm("rowform.textsWrittenOut",
      "one text of a packed column written out behind the body of an opened row page", RowFormDiagnostics::textsWrittenOut);
  public static final List<WorkCounter> ROW_READS =
      List.of(ROW_PAGE_LOOKUPS, ROW_LONG_WAYS_TO_PAGES, ROW_LOOKUPS, ROW_LONG_WAYS, ROW_SHAPE_LONGS, ROW_PAGE_LONGS);

  private static WorkCounter rowForm(final String name, final String unit, final LongSupplier read) {
    return WorkCounter.gated(name, unit, read, "-Dsirix.rowform.workDiag=true", () -> RowFormDiagnostics.ENABLED);
  }

  private static WorkCounter replay(final String name, final String unit, final LongSupplier read) {
    return WorkCounter.gated(name, unit, read, "-Dsirix.replay.workDiag=true", () -> ReplayWorkDiagnostics.ENABLED);
  }

}
