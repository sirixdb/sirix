package io.sirix.io;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.CacheablePage;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.UnsupportedStoreFeatureException;
import io.sirix.index.hot.page.HOTProjectionRead;
import io.sirix.io.bytepipe.ByteHandler;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.node.Bytes;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.page.PageKind;
import io.sirix.page.PageLayout;
import io.sirix.page.PagePersister;
import io.sirix.page.PageReference;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.page.SerializationType;
import io.sirix.page.StoreFeatures;
import io.sirix.page.UberPage;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.VersioningType;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static io.sirix.page.PageUtils.fixupPageReferenceIds;

public abstract class AbstractReader implements Reader {

  // One long[1] lives until thread termination; it retains no reader, resource or user data.
  // Keep cumulative attempts across reader lifetimes without per-read removal/allocation.
  @SuppressWarnings("java:S5164")
  private static final ThreadLocal<long[]> BEACON_READS = ThreadLocal.withInitial(() -> new long[1]);

  /** Attempted beacon reads on this thread, excluding independent background maintenance. */
  public static long beaconReads() {
    return BEACON_READS.get()[0];
  }

  protected final ByteHandler byteHandler;

  /**
   * The type of data to serialize.
   */
  protected final SerializationType type;

  /**
   * Used to serialize/deserialze pages.
   */
  protected final PagePersister pagePersister;

  private @Nullable StoreFeatures storeFeatures;

  /** What {@link #bindCacheIdentity} fixed; written before the first page is read. */
  private long boundDatabaseId;

  private long boundCacheIdentity;

  private boolean identityBound;

  /** Only overflow decoders always finish with independently owned payload bytes. */
  private final boolean borrowOverflowInput;

  /**
   * Borrowed input is the default on every runtime; each option can still be set to {@code false} to
   * restore the owned-buffer path. Native images used to default to owned input: there, every page of
   * a page-heavy scan paid a frame-slot allocation, a copy into the frame, the decoder's own copy and
   * a release, and on a 100M-row column scan those allocator round trips were the largest single cost
   * of the column fills.
   */
  private static final boolean DEFAULT_BORROWED_INPUT = true;

  private static final Logger LOGGER = LoggerFactory.getLogger(AbstractReader.class);

  public AbstractReader(ByteHandler byteHandler, PagePersister pagePersister, SerializationType type) {
    this.byteHandler = byteHandler;
    this.pagePersister = pagePersister;
    this.type = type;
    this.borrowOverflowInput = byteHandler instanceof ByteHandlerPipeline pipeline && pipeline.isEmpty()
        && borrowedInputEnabled("sirix.io.borrowOverflowInput");
  }

  @Override
  public final void bindCacheIdentity(final long databaseId, final long cacheIdentity) {
    this.boundDatabaseId = databaseId;
    this.boundCacheIdentity = cacheIdentity;
    this.identityBound = true;
  }

  /** Completes the references of a decoded page with the ids their cache keys need. */
  private void identifyReferences(final Page page, final ResourceConfiguration configuration) {
    if (identityBound) {
      fixupPageReferenceIds(page, boundDatabaseId, boundCacheIdentity);
    } else {
      fixupPageReferenceIds(page, configuration.getDatabaseId(), configuration.getCacheIdentity());
    }
  }

  /** {@link #identifyReferences} for a single reference. */
  protected final void identifyReference(final PageReference reference, final ResourceConfiguration configuration) {
    if (identityBound) {
      reference.setDatabaseId(boundDatabaseId).setResourceId(boundCacheIdentity);
    } else {
      reference.setDatabaseId(configuration.getDatabaseId()).setResourceId(configuration.getCacheIdentity());
    }
  }

  /** Each input-borrowing option can independently override the runtime's default. */
  protected static boolean borrowedInputEnabled(final String option) {
    final String configured = System.getProperty(option);
    return configured == null
        ? DEFAULT_BORROWED_INPUT
        : !"false".equalsIgnoreCase(configured.trim());
  }

  /**
   * Retire every page a failed batch read decoded before the failure, so the members that did decode
   * return their allocator frames instead of stranding them. Best effort: a failing release is
   * attached to {@code failure} and the remaining pages are still released. Only for pages decoded
   * for the failed call, never for those of a reader that {@linkplain Reader#returnsSharedPages()
   * returns shared pages}.
   *
   * @param pages the partially filled batch result; released entries are cleared
   * @param failure the failure that aborted the batch
   */
  protected static void retireDecodedPages(final Page[] pages, final Throwable failure) {
    for (int k = 0; k < pages.length; k++) {
      final Page page = pages[k];
      if (page == null) {
        continue;
      }
      pages[k] = null;
      try {
        if (page instanceof CacheablePage cacheablePage) {
          cacheablePage.retire();
        } else {
          page.close();
        }
      } catch (final Throwable releaseFailure) {
        if (releaseFailure != failure) {
          failure.addSuppressed(releaseFailure);
        }
      }
    }
  }

  /**
   * Verify the parent reference's page hash against the payload as it sits on disk.
   *
   * <p>
   * The hash covers the compressed payload for every page kind, {@code KeyValueLeafPage} included —
   * the writer computes it over the serialized, byte-handler-processed bytes — so verification always
   * happens BEFORE the payload is decoded, and nothing re-verifies a page afterwards.
   * </p>
   *
   * @param compressedData the compressed page data
   * @param reference the page reference containing expected hash
   * @param resourceConfig the resource configuration (for checking if verification is enabled)
   * @throws SirixCorruptionException if checksum mismatch is detected
   */
  protected void verifyChecksumIfNeeded(byte[] compressedData, PageReference reference,
      ResourceConfiguration resourceConfig) {
    if (resourceConfig == null || !resourceConfig.verifyChecksumsOnRead) {
      return; // Verification disabled or no config
    }

    if (!reference.hasHash()) {
      return; // No hash to verify
    }

    // All page types use hash computed on compressed data
    final long expectedHash = reference.getHashAsLong();
    final HashAlgorithm hashAlgorithm = resourceConfig.hashAlgorithm;
    final long actualHash = reference.usesOverflowChecksum()
        ? PageHasher.computeOverflowChecksum(compressedData)
        : PageHasher.computeLong(compressedData, hashAlgorithm);
    if (actualHash != expectedHash) {
      throw SirixCorruptionException.checksumMismatch(reference.getKey(), resourceConfig, expectedHash, actualHash);
    }

    if (LOGGER.isTraceEnabled()) {
      LOGGER.trace("Checksum verified for page at key {}", reference.getKey());
    }
  }

  /**
   * Verify page checksum using MemorySegment (zero-copy for native segments).
   *
   * @param compressedSegment the compressed page data as MemorySegment
   * @param reference the page reference containing expected hash
   * @param resourceConfig the resource configuration
   * @throws SirixCorruptionException if checksum mismatch is detected
   */
  protected void verifyChecksumIfNeeded(MemorySegment compressedSegment, PageReference reference,
      ResourceConfiguration resourceConfig) {
    if (resourceConfig == null || !resourceConfig.verifyChecksumsOnRead) {
      return;
    }

    if (!reference.hasHash()) {
      return;
    }

    // MMFileReader can race a concurrent storage close, so arbitrary MemorySegments stay on the FFM
    // checked-access API instead of escaping to an unpinned raw address.
    final long expectedHash = reference.getHashAsLong();
    final HashAlgorithm hashAlgorithm = resourceConfig.hashAlgorithm;
    final long actualHash = reference.usesOverflowChecksum()
        ? PageHasher.computeOverflowChecksum(compressedSegment)
        : PageHasher.computeLong(compressedSegment, hashAlgorithm);
    if (actualHash != expectedHash) {
      throw SirixCorruptionException.checksumMismatch(reference.getKey(), resourceConfig, expectedHash, actualHash);
    }

    if (LOGGER.isTraceEnabled()) {
      LOGGER.trace("Checksum verified for page at key {}", reference.getKey());
    }
  }

  /** Verify a FileChannel buffer while its borrower retains exclusive ownership. */
  protected void verifyChecksumIfNeeded(final ByteBuffer compressedBuffer, final PageReference reference,
      final ResourceConfiguration resourceConfig) {
    if (resourceConfig == null || !resourceConfig.verifyChecksumsOnRead || !reference.hasHash()) {
      return;
    }
    final long expectedHash = reference.getHashAsLong();
    final long actualHash = reference.usesOverflowChecksum()
        ? PageHasher.computeOverflowChecksum(compressedBuffer)
        : PageHasher.computeLong(compressedBuffer, resourceConfig.hashAlgorithm);
    if (actualHash != expectedHash) {
      throw SirixCorruptionException.checksumMismatch(reference.getKey(), resourceConfig, expectedHash, actualHash);
    }
    if (LOGGER.isTraceEnabled()) {
      LOGGER.trace("Checksum verified for page at key {}", reference.getKey());
    }
  }

  /**
   * Build the synthetic {@link PageReference} used to integrity-check a RevisionRootPage body on the
   * {@code readRevisionRootPage} path (which has no real parent reference). The stored page hash is a
   * {@code long} read from the revisions record; it is stored directly in the synthetic reference so
   * {@link #verifyChecksumIfNeeded} can compare primitives without allocating a byte array.
   *
   * <p>
   * This is the single place both readers (FileChannel + MemoryMapped) build the reference, so the
   * byte-order contract can never diverge between them. A {@code storedPageHash} of {@code 0} yields
   * a reference with no hash, which {@link #verifyChecksumIfNeeded} treats as "nothing to verify".
   * Persisted records reject that value at {@link IOStorage#decodeRevisionRecord}.
   *
   * @param dataFileOffset the RevisionRootPage offset (becomes the reference key, for error msgs)
   * @param storedPageHash the payload hash ({@code 0} = no hash in nonpersisted metadata)
   * @return a reference carrying the primitive hash, or no hash when {@code storedPageHash == 0}
   */
  protected static PageReference revisionRootReference(final long dataFileOffset, final long storedPageHash) {
    final PageReference reference = new PageReference();
    reference.setKey(dataFileOffset);
    if (storedPageHash != 0L) {
      reference.setHash(storedPageHash);
    }
    return reference;
  }

  public Page deserialize(ResourceConfiguration resourceConfiguration, byte[] page) throws IOException {
    return deserialize(resourceConfiguration, page, null);
  }

  /**
   * Deserialize page with optional KVLP checksum verification.
   * 
   * @param resourceConfiguration resource configuration
   * @param page compressed page data
   * @param reference page reference for KVLP hash verification (may be null)
   * @return deserialized page
   * @throws IOException if deserialization fails
   * @throws SirixCorruptionException if KVLP checksum verification fails
   */
  public Page deserialize(ResourceConfiguration resourceConfiguration, byte[] page, PageReference reference)
      throws IOException {
    return deserialize(resourceConfiguration, page, reference, false);
  }

  /**
   * The bytes on GC-owned native memory; see
   * {@link #deserialize(ResourceConfiguration, byte[], PageReference, boolean)}.
   */
  private static MemorySegment nativeCopyOf(final byte[] bytes) {
    final MemorySegment segment = Arena.ofAuto().allocate(bytes.length);
    MemorySegment.copy(bytes, 0, segment, ValueLayout.JAVA_BYTE, 0L, bytes.length);
    return segment;
  }

  /**
   * Deserialize a page, optionally leaving a record page's records unexpanded until read.
   *
   * @param lazyRecordPage request the lazy variant; see {@link Reader#readRecordPageLazily}. Ignored
   *        by every page kind but a chunk-framed record page.
   */
  public Page deserialize(ResourceConfiguration resourceConfiguration, byte[] page, PageReference reference,
      boolean lazyRecordPage) throws IOException {
    // A byte-array page (the uber-page beacon at open, tests) is copied onto GC-owned native memory
    // rather than wrapped as a heap segment: the page decoders downstream share one segment access
    // path whose receiver-type profile is process-wide, and a heap receiver seen there, however
    // rarely, is enough for the JIT to keep a heap branch in the record decoder's native loops (see
    // PageLayout#getBitmapWord(byte[], int)). None of this is on a hot path.
    if (byteHandler.supportsMemorySegments()) {
      return deserializeFromSegment(resourceConfiguration, nativeCopyOf(page), reference, lazyRecordPage);
    }

    // Fallback to stream-based approach for non-MemorySegment ByteHandlers
    byte[] decompressedBytes;
    try (final var inputStream = byteHandler.deserialize(new ByteArrayInputStream(page))) {
      decompressedBytes = inputStream.readAllBytes();
    }

    final var source = Bytes.wrapForRead(nativeCopyOf(decompressedBytes));
    final var deserializedPage = lazyRecordPage
        ? pagePersister.deserializePageLazily(resourceConfiguration, source, type, null)
        : pagePersister.deserializePage(resourceConfiguration, source, type);

    // CRITICAL: Set database and resource IDs on all PageReferences in the deserialized page.
    // This follows PostgreSQL pattern where BufferTag context (tablespace, database, relation)
    // is combined with on-disk block numbers when pages are read.
    if (resourceConfiguration != null) {
      identifyReferences(deserializedPage, resourceConfiguration);
    }

    return deserializedPage;
  }

  /**
   * Zero-copy deserialization using MemorySegments with Loom-friendly buffer pooling.
   * 
   * <p>
   * Uses the scoped decompression API to ensure decompression buffers are returned to the pool after
   * deserialization completes. This bounds memory usage by pool size (typically 2×CPU cores) rather
   * than thread count.
   * 
   * <p>
   * For KeyValueLeafPages, the page may take ownership of the decompression buffer via
   * {@link ByteHandler.DecompressionResult#transferOwnership()}, enabling true zero-copy where the
   * decompressed data becomes the page's slotMemory directly.
   *
   * @param resourceConfiguration resource configuration
   * @param compressedPage compressed page data
   * @return deserialized page
   * @throws IOException if deserialization fails
   */
  public Page deserializeFromSegment(ResourceConfiguration resourceConfiguration, MemorySegment compressedPage)
      throws IOException {
    return deserializeFromSegment(resourceConfiguration, compressedPage, null);
  }

  /**
   * Zero-copy deserialization with optional KVLP checksum verification.
   *
   * @param resourceConfiguration resource configuration
   * @param compressedPage compressed page data
   * @param reference page reference for KVLP hash verification (may be null)
   * @return deserialized page
   * @throws IOException if deserialization fails
   * @throws SirixCorruptionException if KVLP checksum verification fails
   */
  public Page deserializeFromSegment(ResourceConfiguration resourceConfiguration, MemorySegment compressedPage,
      PageReference reference) throws IOException {
    return deserializeFromSegment(resourceConfiguration, compressedPage, reference, false);
  }

  /**
   * Zero-copy deserialization, optionally leaving a record page's records unexpanded until read.
   *
   * @param lazyRecordPage request the lazy variant; see {@link Reader#readRecordPageLazily}. Ignored
   *        by every page kind but a chunk-framed record page.
   */
  public Page deserializeFromSegment(ResourceConfiguration resourceConfiguration, MemorySegment compressedPage,
      PageReference reference, boolean lazyRecordPage) throws IOException {
    if (!byteHandler.supportsMemorySegments()) {
      throw new UnsupportedOperationException("ByteHandler does not support MemorySegment operations");
    }

    if (borrowOverflowInput && compressedPage.byteSize() > 0
        && compressedPage.get(ValueLayout.JAVA_BYTE, 0L) == PageKind.OVERFLOWPAGE.getID()) {
      return pagePersister.deserializePage(resourceConfiguration, new MemorySegmentBytesIn(compressedPage), type);
    }
    // Decompress - ownership may be transferred to page for zero-copy
    var decompressionResult = byteHandler.decompressScoped(compressedPage);

    try {
      MemorySegment uncompressedSegment = decompressionResult.segment();

      // Pass DecompressionResult to enable zero-copy for KeyValueLeafPages
      final var source = new MemorySegmentBytesIn(uncompressedSegment);
      Page deserializedPage = lazyRecordPage
          ? pagePersister.deserializePageLazily(resourceConfiguration, source, type, decompressionResult)
          : pagePersister.deserializePage(resourceConfiguration, source, type, decompressionResult);

      // CRITICAL: Set database and resource IDs on all PageReferences in the deserialized page
      if (resourceConfiguration != null) {
        identifyReferences(deserializedPage, resourceConfiguration);
      }

      return deserializedPage;
    } finally {
      // Only release if ownership wasn't transferred (for non-KVLP pages or fallback path)
      // The close() method checks ownershipTransferred internally
      decompressionResult.close();
    }
  }

  /** Select a slot inside the same verified/decompressed frame used by ordinary page reads. */
  protected HOTProjectionRead deserializeHOTProjectionEntry(final ResourceConfiguration configuration,
      final MemorySegment compressedPage, final byte[] key, final long sideReferenceKey, final boolean retainImage)
      throws IOException {
    final HOTProjectionRead result;
    if (byteHandler instanceof ByteHandlerPipeline pipeline && pipeline.isEmpty()) {
      result = pagePersister.deserializeHOTProjectionEntry(configuration, new MemorySegmentBytesIn(compressedPage),
          type, key, sideReferenceKey, retainImage);
    } else {
      try (final var decoded = byteHandler.decompressScoped(compressedPage)) {
        result = pagePersister.deserializeHOTProjectionEntry(configuration, new MemorySegmentBytesIn(decoded.segment()),
            type, key, sideReferenceKey, retainImage);
      }
    }
    if (result.indirect() != null) {
      identifyReferences(result.indirect(), configuration);
    } else if (result.entry() != null && result.entry().sideReference() != null) {
      identifyReference(result.entry().sideReference(), configuration);
    }
    return result;
  }

  /** Fragment decoder never retains the borrowed input or transfers its decompression owner. */
  protected Page deserializeHOTLeafFragmentFromSegment(final ResourceConfiguration resourceConfiguration,
      final MemorySegment compressedPage) throws IOException {
    if (byteHandler instanceof ByteHandlerPipeline pipeline && pipeline.isEmpty()) {
      final Page page = pagePersister.deserializeHOTLeafFragment(resourceConfiguration,
          new MemorySegmentBytesIn(compressedPage), type);
      identifyReferences(page, resourceConfiguration);
      return page;
    }
    try (final var decoded = byteHandler.decompressScoped(compressedPage)) {
      final Page page = pagePersister.deserializeHOTLeafFragment(resourceConfiguration,
          new MemorySegmentBytesIn(decoded.segment()), type);
      identifyReferences(page, resourceConfiguration);
      return page;
    }
  }

  /**
   * Decode only the PAX regions from an already-read page image — see
   * {@link Reader#readRegionsOnly(PageReference, ResourceConfiguration, int)}.
   *
   * <p>
   * Shares the outer decompression with the full path (the default pipeline is a no-op, so this is
   * typically a wrap rather than a copy); what it does not share is the body blob, which is stepped
   * over by its length prefix instead of being expanded into a record heap.
   *
   * @param resourceConfiguration resource configuration
   * @param compressedPage the page image as read from storage
   * @param regionKindMask bitmask of region kinds to read
   * @param regionDeferMask subset left compressed until first use
   * @param ofRows gets the page if it is one of rows; {@code null} if nobody wants it
   * @return the decoded regions, or {@code null} when the page is not a record page
   */
  protected @Nullable RegionsOnlyPage deserializeRegionsOnlyFromSegment(ResourceConfiguration resourceConfiguration,
      MemorySegment compressedPage, int regionKindMask, int regionDeferMask, final @Nullable Consumer<Page> ofRows)
      throws IOException {
    if (!byteHandler.supportsMemorySegments()) {
      throw new UnsupportedOperationException("ByteHandler does not support MemorySegment operations");
    }
    var decompressionResult = byteHandler.decompressScoped(compressedPage);
    try {
      if (ofRows != null
          && decompressionResult.segment().get(ValueLayout.JAVA_BYTE, 0L) == PageKind.ROW_PAGE.getID()) {
        final Page page = pagePersister.deserializePage(resourceConfiguration,
            new MemorySegmentBytesIn(decompressionResult.segment()), type, decompressionResult);
        fixupPageReferenceIds(page, resourceConfiguration.getDatabaseId(), resourceConfiguration.getID());
        ofRows.accept(page);
        return null;
      }
      return pagePersister.deserializeRegionsOnlyPage(resourceConfiguration,
          new MemorySegmentBytesIn(decompressionResult.segment()), regionKindMask, regionDeferMask);
    } finally {
      decompressionResult.close();
    }
  }

  /**
   * Bytes fetched from the front of a page to learn where its region table starts. The header is ~190
   * bytes at most; the rest of this is slack so the probe is one read even if the format grows.
   */
  private static final int REGION_PROBE_BYTES = 256;

  /**
   * The same for a read that needs the kinds of the values too, which stand at the front of the body.
   * Still one read, and less than one block of the storage; a page whose kinds do not fit into it has
   * them unknown.
   */
  private static final int SLOT_KINDS_PROBE_BYTES = 2048;

  /**
   * The slack of {@link #REGION_PROBE_BYTES} has room for a list of this many checksums (FMT-249).
   */
  private static final int CHECKSUMS_IN_PROBE_SLACK = 4;

  /**
   * Bytes fetched from the front of a page of this resource. A page of a chain has the checksums of
   * its older fragments in front of its header, and a chain is as long as the restore window allows.
   */
  protected static int regionProbeBytes(final ResourceConfiguration configuration, final boolean withSlotKinds) {
    final int probeBytes = withSlotKinds
        ? SLOT_KINDS_PROBE_BYTES
        : REGION_PROBE_BYTES;
    if (configuration.versioningType != VersioningType.INCREMENTAL
        && configuration.versioningType != VersioningType.SLIDING_SNAPSHOT) {
      return probeBytes;
    }
    final int older = Math.min(configuration.maxNumberOfRevisionsToRestore - 1, SerializationType.MAX_OLDER_FRAGMENTS);
    return probeBytes + Math.max(0, older - CHECKSUMS_IN_PROBE_SLACK) * Long.BYTES;
  }

  /**
   * Bytes fetched from the region table on the first attempt. A scan's columns — values, field names,
   * the dictionary sketch — sit at the front of the table (see {@code RegionTable}'s write order) and
   * run to about 1.5 KB on the reference corpus, so this covers them with room to spare while still
   * being a fraction of a ~26 KB page. Tunable for workloads with wider columns.
   */
  protected static final int REGION_CHUNK_BYTES = Integer.getInteger("sirix.page.regionChunkBytes", 4096);

  /**
   * Per-thread scratch holding the probe's
   * {@code [pageKey, revision, populatedCount, fsstDictId, hasCompleteColumnCoverage]}.
   *
   * <p>
   * The dictionary id is the reason a bounded read can ever serve an FSST resource: on a monolith
   * page it sits in the tail, behind everything the probe is trying not to read, so those pages have
   * to decline; a chunked page carries it in the body prefix, which the probe passes through anyway.
   */
  protected static final ThreadLocal<long[]> PROBE_OUT = ThreadLocal.withInitial(() -> new long[6]);

  /**
   * Per-thread scratch for the probe's slot bitmap.
   *
   * <p>
   * Copied out before it reaches a page, since the page outlives the call: the chunk path previously
   * discarded the bitmap entirely, which left every chunk-read fragment unusable for the versioned
   * column merge.
   */
  protected static final ThreadLocal<long[]> PROBE_BITMAP =
      ThreadLocal.withInitial(() -> new long[PageLayout.BITMAP_WORDS]);

  /** Column-only pages answered from a bounded chunk read. */
  private static final LongAdder REGION_CHUNK_HITS = new LongAdder();

  /** Column-only pages the chunk read declined, leaving the whole page image to be read. */
  private static final LongAdder REGION_CHUNK_FALLBACKS = new LongAdder();

  /**
   * Number of column-only pages served from a bounded chunk read since the last
   * {@link #resetRegionChunkStats()}.
   *
   * <p>
   * Unconditional rather than gated behind a diagnostic flag, unlike the byte accounting in
   * {@code PageKind}. A chunk read costs two positional reads; a striped counter increment is three
   * orders of magnitude below that, so the measurement is free at this granularity — and a flag
   * nobody sets is precisely how this path came to be silently disabled twice. The chunk read
   * declines by returning {@code null} and letting the whole-page read answer, which is correct,
   * produces identical results, and is therefore invisible except as a slowdown. This counter and
   * {@link #regionChunkFallbacks()} are what make "is the fast path actually on" answerable — by a
   * test, and by an operator staring at a benchmark that regressed for no visible reason.
   */
  public static long regionChunkHits() {
    return REGION_CHUNK_HITS.sum();
  }

  /** Column-only reads that fell back to the whole page — see {@link #regionChunkHits()}. */
  public static long regionChunkFallbacks() {
    return REGION_CHUNK_FALLBACKS.sum();
  }

  /** Reset both chunk-read counters. */
  public static void resetRegionChunkStats() {
    REGION_CHUNK_HITS.reset();
    REGION_CHUNK_FALLBACKS.reset();
  }

  /** Record the outcome of one column-only read attempt; {@code page} is the chunk read's result. */
  protected static @Nullable RegionsOnlyPage recordChunkOutcome(final @Nullable RegionsOnlyPage page) {
    if (page == null) {
      REGION_CHUNK_FALLBACKS.increment();
    } else {
      REGION_CHUNK_HITS.increment();
    }
    return page;
  }

  /**
   * Decode a region table out of a partial page image.
   *
   * <p>
   * {@code headerImage} must start at the page's first byte; {@code regionImage} must start at the
   * region table (the offset {@code probeRegionTableOffset} reported). Returns {@code null} when the
   * requested regions do not fit in {@code regionImage}, which the caller answers by fetching more —
   * the table is self-describing, so running out of bytes is detected, never misread.
   */
  protected RegionsOnlyPage deserializeRegionTableFromChunk(ResourceConfiguration resourceConfiguration,
      MemorySegment regionImage, long pageKey, int revision, int populatedCount, long fsstSymbolTableId,
      int regionKindMask, int regionDeferMask, final long @Nullable [] slotBitmap,
      final boolean hasCompleteColumnCoverage) {
    try {
      return pagePersister.deserializeRegionTableAt(resourceConfiguration, new MemorySegmentBytesIn(regionImage),
          pageKey, revision, populatedCount, fsstSymbolTableId, regionKindMask, regionDeferMask, slotBitmap,
          hasCompleteColumnCoverage);
    } catch (final IndexOutOfBoundsException | IllegalStateException e) {
      // Ran off the end of the chunk: the caller re-reads with the full page.
      return null;
    }
  }

  @Override
  public PageReference readUberPageReference() {
    final PageReference reference = readCommittedUberPageReference();
    // A valid but unsupported primary must never fall back to an older compatible secondary.
    final StoreFeatures features = ((UberPage) reference.getPage()).getFeatures();
    features.requireReadable();
    storeFeatures = features;
    return reference;
  }

  protected final boolean permitsRevisionRecordHealing() {
    StoreFeatures features = storeFeatures;
    if (features == null) {
      features = ((UberPage) readUberPageReference().getPage()).getFeatures();
    }
    return !features.hasUnknownReadOnlyCompat();
  }

  public final UberPage readOpeningUberPage() {
    return (UberPage) readCommittedUberPageReference().getPage();
  }

  public final void setStoreFeatures(final StoreFeatures features) {
    storeFeatures = Objects.requireNonNull(features);
  }

  private PageReference readCommittedUberPageReference() {
    try {
      return readVerifiedBeacon(IOStorage.PRIMARY_BEACON_OFFSET);
    } catch (final UnsupportedStoreFeatureException unsupported) {
      throw unsupported;
    } catch (final Exception primaryException) {
      LOGGER.warn("Primary UberPage beacon at offset {} is corrupt, attempting secondary beacon at offset {}",
          IOStorage.PRIMARY_BEACON_OFFSET, IOStorage.SECONDARY_BEACON_OFFSET, primaryException);

      try {
        final PageReference ref = readVerifiedBeacon(IOStorage.SECONDARY_BEACON_OFFSET);
        LOGGER.info("Successfully recovered UberPage from secondary beacon at offset {}",
            IOStorage.SECONDARY_BEACON_OFFSET);
        return ref;
      } catch (final UnsupportedStoreFeatureException unsupported) {
        throw unsupported;
      } catch (final Exception secondaryException) {
        LOGGER.error("Both UberPage beacons are corrupt — unrecoverable");
        primaryException.addSuppressed(secondaryException);
        // Rethrowing the primary's exception as-is buried the fact that BOTH copies failed —
        // wrap with a headline stating it, keeping the primary as cause (secondary suppressed).
        throw new SirixIOException("Both UberPage beacon copies are corrupt — unrecoverable (primary: "
            + primaryException.getMessage() + "; secondary: " + secondaryException.getMessage() + ")",
            primaryException);
      }
    }
  }

  /**
   * Reads, integrity-checks, and deserializes one uber beacon slot:
   * {@code [u32 len][payload][u64 xxh3]}. The beacons have no parent reference to carry a page hash,
   * so before this trailer existed "valid" meant "deserialization didn't throw" — about three
   * effective bytes of validation on the root of the whole resource.
   */
  private PageReference readVerifiedBeacon(final long offset) {
    BEACON_READS.get()[0]++;
    final java.nio.ByteBuffer slot = readBeaconSlot(offset);
    // A data file truncated inside the first 4 beacon bytes must fail like every other corrupt
    // slot, not with a raw BufferUnderflowException from getInt().
    if (slot.remaining() < Integer.BYTES) {
      throw new SirixIOException("Truncated beacon slot at offset " + offset);
    }
    // The length prefix is written through the buffered page writer (platform byte order, like
    // every page record's prefix — the superblock's endianness check gates foreign hosts).
    slot.order(java.nio.ByteOrder.LITTLE_ENDIAN);
    final int len = slot.getInt();
    if (len <= 0 || len > IOStorage.BEACON_SLOT_BYTES - Integer.BYTES - Long.BYTES) {
      throw new SirixIOException("Implausible beacon length " + len + " at offset " + offset);
    }
    if (slot.remaining() < len + Long.BYTES) {
      throw new SirixIOException("Truncated beacon slot at offset " + offset);
    }
    final byte[] payload = new byte[len];
    slot.get(payload);
    // The slot remains little-endian for its framing fields, while the checksum trailer preserves
    // the established canonical big-endian bytes. Reverse once at the primitive boundary.
    final long storedHash = Long.reverseBytes(slot.getLong());
    final long actualHash = PageHasher.computeLong(payload);
    if (storedHash != actualHash) {
      throw new SirixIOException(
          "Beacon checksum mismatch at offset " + offset + " — torn or corrupted uber-page copy");
    }
    try {
      final PageReference ref = new PageReference();
      ref.setKey(offset);
      final UberPage page = (UberPage) deserialize(null, payload, ref);
      ref.setPage(page);
      return ref;
    } catch (final java.io.IOException e) {
      throw new SirixIOException(e);
    }
  }

  /**
   * Reads (at least) the {@code [u32 len][payload][u64 xxh3]} prefix of the beacon slot at the given
   * offset. Implementations may return the whole {@link IOStorage#BEACON_SLOT_BYTES} slot.
   */
  protected abstract java.nio.ByteBuffer readBeaconSlot(long offset);

  /**
   * The revision number advertised by the beacon slot at the given offset, or {@code -1} when the
   * slot is torn/corrupt/absent. Crash-recovery truncation uses this to detect (and repair) a slot
   * left advertising a revision the truncation just removed.
   */
  public final int beaconRevisionOrMinusOne(final long offset) {
    try {
      return ((UberPage) readVerifiedBeacon(offset).getPage()).getRevisionNumber();
    } catch (final RuntimeException e) {
      return -1;
    }
  }

  /** An empty-bootstrap repair must not discard even an otherwise readable store feature. */
  public final boolean isEmptyBootstrapBeacon(final long offset) {
    try {
      final UberPage page = (UberPage) readVerifiedBeacon(offset).getPage();
      return page.getRevisionNumber() == 0 && page.getFeatures().isEmpty();
    } catch (final RuntimeException failure) {
      return false;
    }
  }

  public ByteHandler getByteHandler() {
    return byteHandler;
  }
}
