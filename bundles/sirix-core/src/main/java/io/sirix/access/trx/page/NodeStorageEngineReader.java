/*
 * Copyright (c) 2011, University of Konstanz, Distributed Systems Group All rights reserved.
 * <p>
 * Redistribution and use in source and binary forms, with or without modification, are permitted
 * provided that the following conditions are met: * Redistributions of source code must retain the
 * above copyright notice, this list of conditions and the following disclaimer. * Redistributions
 * in binary form must reproduce the above copyright notice, this list of conditions and the
 * following disclaimer in the documentation and/or other materials provided with the distribution.
 * * Neither the name of the University of Konstanz nor the names of its contributors may be used to
 * endorse or promote products derived from this software without specific prior written permission.
 * <p>
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND ANY EXPRESS OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND
 * FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING,
 * BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS;
 * OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT,
 * STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.access.trx.page;

import io.sirix.utils.ReplayWorkDiagnostics;
import io.sirix.utils.ToStringHelper;
import io.sirix.access.DatabaseType;
import io.sirix.node.FsstSymbolTableNode;
import io.sirix.settings.StringCompressionType;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.access.trx.RevisionEpochTracker;
import io.sirix.access.trx.node.CommitCredentials;
import io.sirix.access.trx.node.IndexController;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineReader.RecordPageGuard;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.hot.reader.HOTReadIntent;
import io.sirix.index.hot.cache.HOTMiniPageCache.ReadScope;
import io.sirix.api.ResourceSession;
import io.sirix.cache.BufferManager;
import io.sirix.cache.Cache;
import io.sirix.cache.EmptyCache;
import io.sirix.index.hot.cache.HOTMiniPageCache;
import io.sirix.cache.IndexLogKey;
import io.sirix.cache.NamesCacheKey;
import io.sirix.cache.PageContainer;
import io.sirix.cache.PageGuard;
import io.sirix.cache.RevisionRootPageCacheKey;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.exception.SirixCorruptionException;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexType;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.index.projection.TrieLaneDictionaries;
import io.brackit.query.atomic.QNm;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathException;
import io.sirix.index.projection.SegmentScopedReadDictionaries;
import it.unimi.dsi.fastutil.ints.Int2LongMap;
import it.unimi.dsi.fastutil.ints.Int2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongIterator;
import it.unimi.dsi.fastutil.longs.LongSet;
import io.sirix.io.Reader;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.DeletedNode;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.delegates.NodeDelegate;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.index.name.NameHash;
import io.sirix.index.name.Names;
import io.sirix.node.NodeKind;
import io.sirix.node.RevisionReferencesNode;

import io.sirix.node.SegmentDictionaryDirectoryNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.node.interfaces.Node;
import io.sirix.node.json.ObjectNamedStringNode;
import io.sirix.node.json.StringNode;
import io.sirix.page.CASPage;
import io.sirix.page.ChunkedBodyConfig;
import io.sirix.page.DeweyIDPage;
import io.sirix.page.DocumentPageForms;
import io.sirix.page.FlyweightNodeFactory;
import io.sirix.cache.ProjectionBlobCache;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.page.HOTLeafEntry;
import io.sirix.index.hot.page.HOTProjectionRead;
import io.sirix.index.hot.page.HOTProjectionImage;
import io.sirix.index.hot.page.HOTMiniPage;
import io.sirix.page.IndirectPage;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.NamePage;
import io.sirix.page.OlderFragmentChecksums;
import io.sirix.page.OverflowPage;
import io.sirix.page.StoredOverflowPages;
import io.sirix.page.PageLayout;
import io.sirix.page.PageReference;
import io.sirix.page.PathPage;
import io.sirix.page.PathSummaryPage;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.ShapeTablePage;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.RowFormDiagnostics;
import io.sirix.page.row.RowRecord;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.page.pax.GlobalStringDictionaries;
import io.sirix.page.pax.RegionTable;
import io.sirix.page.pax.ResolvedGlobalStrings;
import io.sirix.page.pax.StringRegion;
import io.sirix.page.UberPage;
import io.sirix.page.ProjectionIndexPage;
import io.sirix.page.ValidTimeIndexPage;
import io.sirix.page.TemporalAggregateIndexPage;
import io.sirix.page.ChangeLogIndexPage;
import io.sirix.page.ValuePage;
import io.sirix.page.VectorPage;
import io.sirix.page.interfaces.KeyValuePage;
import io.sirix.page.interfaces.Page;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.settings.Constants;
import io.sirix.settings.DiagnosticSettings;
import io.sirix.settings.Fixed;
import io.sirix.settings.VersioningType;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.LongFunction;

import static io.sirix.utils.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Page read-only transaction. The only thing shared amongst transactions is the resource manager.
 * Everything else is exclusive to this transaction. It is required that only a single thread has
 * access to this transaction.
 */
public final class NodeStorageEngineReader implements StorageEngineReader {

  private static final Logger LOGGER = LoggerFactory.getLogger(NodeStorageEngineReader.class);

  /**
   * Enable path summary cache debugging.
   * 
   * @see DiagnosticSettings#PATH_SUMMARY_DEBUG
   */
  private static final boolean DEBUG_PATH_SUMMARY = DiagnosticSettings.PATH_SUMMARY_DEBUG;

  /**
   * The revision in the cache key of a value page. A writer never changes a stored value page in
   * place, and a missing sub-trie has no reference that somebody could fill in. The revisions that
   * share the page therefore share the cached one, unlike the container pages of trees.
   */
  private static final int SAME_FOR_EVERY_REVISION = 0;

  /**
   * The page a reader last resolved for one index: a hint, not a holder. The page is not guarded
   * through it, so every use takes a guard first. The slots of all indexes but the path summary are
   * filled in place, because a cursor that walks random keys replaces the entry on every move.
   */
  private static final class RecordPage {
    private int index;
    private long recordPageKey;
    private int revision;
    private PageReference pageReference;
    private @Nullable KeyValueLeafPage page;

    private void set(final int index, final long recordPageKey, final int revision, final PageReference pageReference,
        final KeyValueLeafPage page) {
      this.index = index;
      this.recordPageKey = recordPageKey;
      this.revision = revision;
      this.pageReference = pageReference;
      this.page = page;
    }

    private void clear() {
      pageReference = null;
      page = null;
    }
  }

  /**
   * Page reader exclusively assigned to this transaction.
   */
  private final Reader pageReader;

  /** Backend's preferred prefetch batch, resolved once — 0 disables all prefetch work. */
  private final int recordPagePrefetchBatch;

  /** Reusable scratch for {@link #prefetchRecordPages} — this reader is transaction-confined. */
  private PageReference @Nullable [] prefetchRefsScratch;

  /**
   * Reusable key-only references for {@link #hintUncachedFragments}: the backend copies the offsets
   * out of an advisory batch and never retains the array, so the same objects serve every chain this
   * transaction reads. Transaction-confined like the scratch above.
   */
  private PageReference @Nullable [] fragmentHintScratch;

  /**
   * Uber page this transaction is bound to.
   */
  private final UberPage uberPage;

  /**
   * {@link InternalResourceSession} reference.
   */
  final @Nullable InternalResourceSession<?, ?> resourceSession;

  /**
   * The revision number, this page trx is bound to.
   */
  private final int revisionNumber;

  /**
   * Determines if page reading transaction is closed or not.
   */
  private volatile boolean isClosed;

  private volatile @Nullable StorageEngineReader derivedIndexReader;

  /**
   * One-shot latch making {@link #close()} run exactly once. {@link #isClosed} is only set at the END
   * of the close body (so {@code assertNotClosed} guards stay quiet during cleanup), which used to
   * let a concurrent or reentrant second close pass the {@code !isClosed} check and deregister the
   * epoch-tracker ticket twice — poisoning the process-wide tracker (issue #1102). Compared and set on
   * entry; losers return immediately. A boolean, as in {@code AbstractNodeReadOnlyTrx}: every query opens readers.
   */
  @SuppressWarnings("unused")
  private volatile boolean closeInitiated;

  private static final VarHandle CLOSE_INITIATED_VH;
  private static final VarHandle GUARDED_PAGE_VH;
  private static final VarHandle ROWS_IN_HAND_VH;

  static {
    try {
      CLOSE_INITIATED_VH =
          MethodHandles.lookup().findVarHandle(NodeStorageEngineReader.class, "closeInitiated", boolean.class);
      GUARDED_PAGE_VH =
          MethodHandles.lookup().findVarHandle(NodeStorageEngineReader.class, "guardedPage", KeyValueLeafPage.class);
      ROWS_IN_HAND_VH =
          MethodHandles.lookup().findVarHandle(NodeStorageEngineReader.class, "rowsInHand", KeyValueLeafPage.class);
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /**
   * {@link ResourceConfiguration} instance.
   */
  private final ResourceConfiguration resourceConfig;

  /**
   * Caches in-memory reconstructed pages of a specific resource.
   */
  private final BufferManager resourceBufferManager;

  /**
   * Transaction intent log.
   */
  private final TransactionIntentLog trxIntentLog;

  private StorageEngineReader transactionView = this;

  /**
   * The transaction-ID.
   */
  private final int trxId;

  /**
   * The unique database ID for this transaction.
   */
  private final long databaseId;

  /**
   * The unique resource ID for this transaction.
   */
  private final long resourceId;

  /**
   * Epoch tracker ticket for session readers (for MVCC-aware eviction). Registered when the reader
   * opens, deregistered when it closes; absent for isolated tool readers.
   */
  private final RevisionEpochTracker.@Nullable Ticket epochTicket;

  /**
   * The page this reader holds one guard on, or {@code null}: the page of the record that
   * {@link #getRecord} or {@link #getRecordPage} handed out last, whose bytes that record may still
   * read. The guard has no object of its own; the field is the holder.
   * <p>
   * Guard lifecycle: - Acquired when a record page is resolved - Released when a DIFFERENT page is
   * resolved, here or for the node cursor ({@link #acquireDocumentPage}) - Released on transaction
   * close
   * <p>
   * Temporary record reads can retain a saved pin through {@link #preserveRecordPageGuard()}.
   * Otherwise only the current page is guarded. Node keys are primitives (copied from
   * MemorySegments), so old pages can be evicted after the reader moves away.
   */
  private @Nullable KeyValueLeafPage guardedPage;

  /** The rows of {@link #guardedPage}, once a record was read from them; whoever gives that page up forgets them. */
  private @Nullable RowPage guardedRows;

  /**
   * A page of rows whose columns were asked for. It has none, and its image was read to find that out; the load of the page that
   * comes next takes it from here. It is not opened yet, and this reader owns it.
   */
  private @Nullable KeyValueLeafPage rowsInHand;
  private long keyOfRowsInHand;
  /** {@link #takeInHand}, once columns were asked for; one for all pages. */
  private @Nullable Consumer<Page> keepRows;

  private void takeInHand(final Page page) {
    ROWS_IN_HAND_VH.setVolatile(this, (KeyValueLeafPage) page);
    if (closeInitiated) { // as holdPageGuard: publish, then look at the latch
      dropRowsInHand();
    }
  }

  /**
   * Cached name page of this revision.
   */
  private final RevisionRootPage rootPage;

  /** The shape table of the revision once somebody asked for it. */
  private @Nullable ShapeTable shapes;
  /** Gives the shapes of the page with a key, of every page that this reader opens; {@code null} for {@link #shapes()}. */
  // Sonar S3077: volatile publishes the function. The table that it gives synchronizes itself.
  @SuppressWarnings("java:S3077")
  private volatile @Nullable LongFunction<ShapeTable> shapesOfPages;
  /** Reads single records from pages of rows; the thread that uses the reader has it. */
  private @Nullable RowRecord rowRecord;

  /**
   * {@link NamePage} of this revision, resolved LAZILY through {@link #namePage()}.
   *
   * <p>
   * Loading it in the constructor made every transaction — including the many that only navigate
   * structure or read values — pay a page load plus the surrounding revision-root dereference at
   * open. Not final, and deliberately unsynchronised: a {@link NodeStorageEngineReader} is confined
   * to its transaction, and a benign double-resolve would return equal pages anyway.
   */
  private NamePage namePage;

  /**
   * This revision's name dictionaries, indexed by dictionary offset, memoized as they are reached
   * through {@link #alreadyBuiltNames(NodeKind)}. Sized to cover every offset
   * {@link NamePage#dictionaryOffset(NodeKind)} can return, and {@code null} before the first name.
   *
   * <p>
   * Entries are the shared, immutable {@code NamesCache} copies for this reader's revision, so
   * holding them for the reader's lifetime is a reference, not a copy.
   */
  private Names @Nullable [] namesByOffset;

  /** Marks a place of {@link #nameHashes} that is filled: the key 0 is a name's too. */
  private static final long NAME_HASH_PRESENT = 1L << Integer.SIZE;

  /**
   * The hashes of names this reader was asked for, as pairs of the marked key and the hash, with
   * {@link NameHash#PLACES} places for each dictionary. A committed revision does not change, so an
   * entry is never wrong. {@code null} until the first one.
   */
  private long @Nullable [] nameHashes;

  /**
   * Most recently read pages by type and index. Using specific fields instead of generic cache for
   * clear ownership and lifecycle. Index-aware: NAME can have multiple keyed-trie dictionaries.
   */
  private RecordPage mostRecentDocumentPage;
  private RecordPage mostRecentRecordToRevisionsPage;
  private RecordPage pathSummaryRecordPage;
  /** As {@link #mostRecentValuePages}, for the dictionaries of the name page. */
  private RecordPage @Nullable [] mostRecentNamePages;

  /**
   * The record page read last in each sub-trie of the value page, in the order of their numbers, or
   * {@code null} before the first of them is read. Most readers never read one.
   */
  private RecordPage @Nullable [] mostRecentValuePages;
  private RecordPage mostRecentDeweyIdPage;

  /**
   * PATH_SUMMARY pages this reader loaded through the write-transaction BYPASS, and only those.
   *
   * <p>
   * The bypass (see {@code getRecordPage}) deliberately caches nothing, so these instances are
   * transaction-private and this reader is their sole owner — unlike everything else that passes
   * through {@code pathSummaryRecordPage}, which can be a page the transaction-intent log owns.
   * Tracking them by identity is what makes teardown at {@link #close()} safe: the slot alone cannot
   * distinguish the two, and retiring a TIL-owned page here would free it before {@code log.close()}
   * runs.
   * </p>
   *
   * <p>
   * Needed because the slot can be cleared without anyone closing what was in it —
   * {@code invalidateMostRecentlyReadRecordPage} nulls it so the next read re-resolves through the
   * TIL, and a bypass page dropped that way became unreachable with its frame still allocated.
   * </p>
   */
  private @Nullable List<KeyValueLeafPage> bypassLoadedPathSummaryPages;

  /**
   * Size at which {@link #bypassLoadedPathSummaryPages} is compacted, doubling after each sweep.
   *
   * <p>
   * The list is a teardown backstop, not an ownership record: a page displaced from the
   * {@code pathSummaryRecordPage} slot is retired right there, and its entry here is dead weight
   * afterwards. Without a sweep the list is append-only, so a long write transaction holds one CLOSED
   * {@link KeyValueLeafPage} — records array, slot offsets and all — per bypass load, even though the
   * off-heap frame behind it was freed long ago. Compacting on a doubling threshold keeps the
   * amortized cost per load O(1): a sweep that frees less than half the list raises the bar before
   * the next one.
   */
  private int bypassLoadedPathSummaryPagesSweepAt = MIN_BYPASS_PAGE_SWEEP_SIZE;

  /**
   * Reusable IndexLogKey to avoid allocations on every getRecord/lookupSlot call. Safe to reuse
   * because this transaction is single-threaded (see class javadoc).
   *
   * <p>
   * NOT final: {@link #resolveGlobalStringsUnguarded} swaps {@link #dictionaryWalkKey} in for the
   * duration of a dictionary walk. See that method for why an audit of the callers is not the right
   * safety argument.
   * </p>
   */
  private IndexLogKey reusableIndexLogKey = new IndexLogKey(null, 0, 0, 0);

  /**
   * The key a trie-lane dictionary walk borrows, so the walk cannot rewrite the caller's.
   *
   * <p>
   * {@code ensureFsstSymbolTablesLoaded} met this hazard first and did not settle it by auditing
   * callers: it allocates its own key, and says why — "getRecord mutates that shared instance, [so]
   * the nested NAME lookups would rewrite it under the outer DOCUMENT lookup, which would then
   * silently read the NAME page and hand back the wrong record". A caller audit is true today and
   * silently false after the next caller is added, and its failure mode is a plausible WRONG RECORD
   * that no test would catch.
   * </p>
   *
   * <p>
   * A field rather than a per-call allocation because this runs once per converted page, not once per
   * reader. And a SWAP of the field rather than a key passed down, because the walk reaches
   * {@code getRecord} transitively — {@code PathSummaryReader}'s constructor calls it, three frames
   * down — so nothing short of taking the shared slot away covers it.
   * </p>
   */
  private @Nullable IndexLogKey dictionaryWalkKey;

  /**
   * Reusable MemorySegmentBytesIn to avoid allocations on every non-flyweight record deserialization.
   * Safe to reuse because this transaction is single-threaded (see class javadoc).
   */
  private final MemorySegmentBytesIn reusableBytesIn = new MemorySegmentBytesIn(MemorySegment.NULL);

  /**
   * The keyed trie reader for navigating the IndirectPage trie structure.
   */
  private final KeyedTrieReader keyedTrieReader = new KeyedTrieReader();

  /**
   * Standard constructor.
   *
   * @param trxId the transaction-ID.
   * @param resourceSession the resource manager
   * @param uberPage {@link UberPage} to start reading from
   * @param revision key of revision to read from uber page
   * @param reader to read stored pages for this transaction
   * @param resourceBufferManager caches in-memory reconstructed pages
   * @param trxIntentLog the transaction intent log (can be {@code null})
   * @throws SirixIOException if reading of the persistent storage fails
   */
  public NodeStorageEngineReader(final int trxId,
      final InternalResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> resourceSession,
      final UberPage uberPage, final int revision, final Reader reader, final BufferManager resourceBufferManager,
      final RevisionRootPageReader revisionRootPageReader, final @Nullable TransactionIntentLog trxIntentLog) {
    this(trxId, requireNonNull(resourceSession).getResourceConfig(), resourceSession, uberPage, revision, reader,
        resourceBufferManager, revisionRootPageReader, trxIntentLog);
  }

  /**
   * A reader of a committed revision whose {@linkplain ResourceSession#assertAccess(int) access} the
   * session has just checked, so opening it does not check a second time.
   *
   * @param trxId the transaction-ID
   * @param resourceSession the session that checked the access
   * @param uberPage the published uber page
   * @param revision the revision to read
   * @param reader reads the stored pages; the caller closes it if this method fails
   * @param resourceBufferManager the process-wide caches
   * @return the reader
   * @throws SirixIOException if reading the revision root fails
   */
  public static NodeStorageEngineReader ofCheckedRevision(final int trxId,
      final InternalResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> resourceSession,
      final UberPage uberPage, final int revision, final Reader reader, final BufferManager resourceBufferManager) {
    return new NodeStorageEngineReader(trxId, requireNonNull(resourceSession).getResourceConfig(), resourceSession,
        uberPage, revision, reader, resourceBufferManager, null, null);
  }

  public static NodeStorageEngineReader forTool(final ResourceConfiguration config, final UberPage uberPage,
      final Reader reader, final BufferManager buffers) {
    return new NodeStorageEngineReader(1, config, null, requireNonNull(uberPage), uberPage.getRevisionNumber(), reader,
        buffers, new RevisionRootPageReader(), null);
  }

  private NodeStorageEngineReader(final int trxId, final ResourceConfiguration config,
      final @Nullable InternalResourceSession<?, ?> resourceSession, final UberPage uberPage, final int revision,
      final Reader reader, final BufferManager resourceBufferManager,
      final @Nullable RevisionRootPageReader revisionRootPageReader,
      final @Nullable TransactionIntentLog trxIntentLog) {
    checkArgument(trxId > 0, "Transaction-ID must be >= 0.");
    this.trxId = trxId;
    this.resourceBufferManager = requireNonNull(resourceBufferManager);
    this.isClosed = false;
    this.resourceSession = resourceSession;
    this.resourceConfig = requireNonNull(config);
    this.pageReader = requireNonNull(reader);
    this.recordPagePrefetchBatch = this.pageReader.preferredPrefetchBatch();
    this.uberPage = requireNonNull(uberPage);
    this.trxIntentLog = trxIntentLog;

    // Extract database and resource IDs for use in composite cache keys
    this.databaseId = resourceConfig.getDatabaseId();
    this.resourceId = resourceConfig.getCacheIdentity();
    reader.bindCacheIdentity(databaseId, resourceId);
    // No initialization needed - using specific fields for most recent pages
    // (mostRecentDocumentPage, mostRecentNamePages[], etc. initialized to null)

    revisionNumber = revision;
    rootPage = revisionRootPageReader == null
        ? loadCommittedRoot(revision)
        : revisionRootPageReader.loadRevisionRootPage(this, revision);

    // Register with epoch tracker for MVCC-aware eviction
    this.epochTicket = resourceSession == null
        ? null
        : resourceSession.getRevisionEpochTracker().register(revision);
  }

  private Page loadPage(final PageReference reference) {
    Page page = reference.getPage();
    if (page != null) {
      return page;
    }

    if (trxIntentLog != null && reference.getLogKey() != Constants.NULL_ID_INT) {
      page = getFromTrxIntentLog(reference);
      if (page != null) {
        return page;
      }
      // Page was in TIL but has been cleared - need to reload from disk
      // logKey might still be set, so don't assert it's NULL_ID_INT
    }

    // if (trxIntentLog == null) {
    // REMOVED INCORRECT ASSERTION: logKey can be != NULL_ID_INT if page was in TIL then cleared
    // assert reference.getLogKey() == Constants.NULL_ID_INT;
    // Reader will fixup PageReference IDs during deserialization
    page = resourceBufferManager.getPageCache().get(reference, (_, _) -> readTriePage(reference));
    if (page != null) {
      reference.setPage(page);
    }
    return page;
    // }

    // if (reference.getKey() != Constants.NULL_ID_LONG || reference.getLogKey() !=
    // Constants.NULL_ID_INT) {
    // page = pageReader.read(reference, resourceConfig);
    // }
    //
    // if (page != null) {
    // putIntoPageCache(reference, page);
    // reference.setPage(page);
    // }
    // return page;
  }

  @Override
  public boolean hasTrxIntentLog() {
    return trxIntentLog != null;
  }

  @Override
  public StorageEngineReader getTransactionView() {
    assertNotClosed();
    return transactionView;
  }

  @Override
  public @Nullable StorageEngineReader getDerivedIndexReader() {
    assertNotClosed();
    if (trxIntentLog != null || resourceSession == null) {
      return null;
    }
    final StorageEngineReader current = derivedIndexReader;
    if (current != null && !current.isClosed()) {
      return current;
    }
    final StorageEngineReader opened = resourceSession.openDerivedIndexReader(this);
    derivedIndexReader = opened;
    if (closeInitiated) { // as holdPageGuard: publish, then look at the latch
      if (opened != null) {
        opened.close();
      }
      throw new IllegalStateException("Transaction is already closed.");
    }
    return opened;
  }

  void bindTransactionView(final StorageEngineWriter writer) {
    transactionView = requireNonNull(writer);
  }

  @Nullable
  private Page getFromTrxIntentLog(PageReference reference) {
    // Try to get it from the transaction log if it's present.
    final PageContainer cont = trxIntentLog.get(reference);
    return cont == null
        ? null
        : cont.getComplete();
  }

  @Override
  public int getTrxId() {
    assertNotClosed();
    return trxId;
  }

  @Override
  public long getDatabaseId() {
    assertNotClosed();
    return databaseId;
  }

  /** {@link #getResourceId()} of a reader that may be closed already. */
  long getCacheIdentity() {
    return resourceId;
  }

  @Override
  public long getResourceId() {
    assertNotClosed();
    return resourceId;
  }

  @Override
  public ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> getResourceSession() {
    assertNotClosed();
    return requireNonNull(resourceSession, "Tool readers have no resource session");
  }

  /**
   * Make sure that the transaction is not yet closed when calling this method.
   */
  void assertNotClosed() {
    assert !isClosed : "Transaction is already closed!";
  }

  /** Keep secondary-index records out of the generic keyed-trie route. */
  static void validateKeyedTrieRoute(final StorageEngineReader storageEngineReader, final IndexType indexType,
      final int index) {
    requireNonNull(storageEngineReader);
    requireNonNull(indexType);
    if (indexType == IndexType.DOCUMENT) { // before the others, because it is asked for each page
      return;
    }
    if (indexType == IndexType.PATH || indexType == IndexType.CAS || indexType == IndexType.PROJECTION
        || indexType == IndexType.VALIDTIME || indexType == IndexType.TEMPORAL_AGGREGATE
        || indexType == IndexType.CHANGE_LOG) {
      throw new IllegalArgumentException(indexType + " indexes use HOT storage");
    }
    if (indexType == IndexType.VALUE) {
      ValuePage.requireSubTrie(index);
      return;
    }
    if (indexType != IndexType.NAME) {
      return;
    }

    final ResourceSession<?, ?> resourceSession = storageEngineReader.getResourceSession();
    final DatabaseType databaseType;
    if (resourceSession instanceof JsonResourceSession) {
      databaseType = DatabaseType.JSON;
    } else if (resourceSession instanceof XmlResourceSession) {
      databaseType = DatabaseType.XML;
    } else {
      throw new IllegalStateException("Cannot determine the database type for NAME dictionary slot " + index
          + " from resource session " + resourceSession);
    }
    if (!NamePage.isNameDictionarySlot(databaseType, index)) {
      throw new IllegalArgumentException("NAME index " + index + " uses HOT storage");
    }
  }

  @Override
  @SuppressWarnings("unchecked")
  public <V extends DataRecord> V getRecord(final long recordKey, final IndexType indexType, final int index) {
    ReplayWorkDiagnostics.recordVisited(indexType);
    requireNonNull(indexType);
    assertNotClosed();
    if (indexType == IndexType.DOCUMENT && recordKey >= 0) {
      return (V) getDocumentRecord(recordKey, index);
    }
    validateKeyedTrieRoute(this, indexType, index);

    if (recordKey == Fixed.NULL_NODE_KEY.getStandardProperty()) {
      return null;
    }

    final long recordPageKey = pageKey(recordKey, indexType);

    // OPTIMIZATION: Reuse IndexLogKey instance to avoid allocation on every getRecord call
    reusableIndexLogKey.setIndexType(indexType)
                       .setRecordPageKey(recordPageKey)
                       .setIndexNumber(index)
                       .setRevisionNumber(revisionNumber);

    // $CASES-OMITTED$
    // One record key in, one record out: the load may stop after the page's metadata and expand
    // only the chunk this record lives in.
    final PageReferenceToPage pageReferenceToPage;
    switch (indexType) {
      case DOCUMENT, PATH_SUMMARY, NAME, VECTOR, VALUE ->
        pageReferenceToPage = getRecordPage(reusableIndexLogKey, true);
      case RECORD_TO_REVISIONS -> {
        pageReferenceToPage = getRecordPage(reusableIndexLogKey, true);
        if (pageReferenceToPage != null && pageReferenceToPage.page instanceof final KeyValueLeafPage page
            && page.holdsNodeHistoryRuns()) {
          final DataRecord history;
          try {
            history = getEncodedNodeHistory(page, recordKey);
          } catch (final RuntimeException undecodable) {
            throw UnreadablePage.named(resourceConfig, pageReferenceToPage.reference.getKey(), undecodable);
          }
          return (V) checkItemIfDeleted(history);
        }
      }
      default -> throw new IllegalStateException();
    }

    final KeyValueLeafPage page = pageOfRecord(pageReferenceToPage, recordKey, recordPageKey, indexType);

    // noinspection unchecked
    return page == null
        ? null
        : (V) readableRecord(page, recordKey, pageReferenceToPage.reference);
  }

  /** A record of a page that is held; one that cannot be decoded fails with an error that names the page (FMT-248). */
  private @Nullable DataRecord readableRecord(final KeyValueLeafPage page, final long recordKey,
      final PageReference reference) {
    try {
      return checkItemIfDeleted(getSlottedValue(page, recordKey));
    } catch (final RuntimeException undecodable) {
      throw UnreadablePage.named(resourceConfig, reference.getKey(), undecodable);
    }
  }

  /** {@link #readableRecord} for the page that the last lookup of a document page found. */
  private @Nullable DataRecord readableDocumentRecord(final KeyValueLeafPage page, final long recordKey) {
    return readableRecord(page, recordKey, requireNonNull(mostRecentDocumentPage).pageReference);
  }

  /** The copy of a record of a row, {@code null} if it is no record of the rows. */
  private @Nullable DataRecord readableRowRecord(final RowRecord row, final RowPage rows, final long recordKey,
      final boolean sameRow) {
    try {
      final int found = sameRow
          ? row.moveToKey(rows, recordKey)
          : row.moveToRow(rows, recordKey);
      if (found <= 0) {
        return null;
      }
      return resourceConfig.areDeweyIDsStored
          ? copyWithLabel(row)
          : copy(row);
    } catch (final RuntimeException undecodable) {
      throw UnreadablePage.named(resourceConfig, requireNonNull(mostRecentDocumentPage).pageReference.getKey(),
          undecodable);
    }
  }

  private @Nullable KeyValueLeafPage pageOfRecord(final @Nullable PageReferenceToPage found, final long recordKey,
      final long recordPageKey, final IndexType indexType) {
    if (found == null || found.page == null) {
      if (KeyValueLeafPage.DEBUG_MEMORY_LEAKS) {
        LOGGER.error("getRecord: no page for recordKey={} (recordPageKey={}, indexType={}, trxRev={}, found={})",
            recordKey, recordPageKey, indexType, revisionNumber, found);
      }
      return null;
    }
    return (KeyValueLeafPage) found.page;
  }

  /**
   * {@link #getRecord} for the document tree, apart from the other indexes because it is the hot one: neither the
   * route nor the exponent of the page key has to be looked up.
   */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private @Nullable DataRecord getDocumentRecord(final long recordKey, final int index) {
    final long recordPageKey = pageKeyDocument(recordKey);
    if (guardedPage != null) {
      final RowPage rowsOfPage = guardedRows;
      if (rowsOfPage != null && rowsOfPage.isPageOf(recordKey)) {
        // The page of the last record, whose rows nobody can take away: the rest was looked at when they were kept.
        final DataRecord record = readableRowRecord(requireNonNull(rowRecord), rowsOfPage, recordKey, true);
        if (record != null) {
          return record;
        }
      }
      final KeyValueLeafPage page = heldDocumentPage(recordPageKey);
      if (page != null) {
        keepRows(page);
        return readableDocumentRecord(page, recordKey);
      }
    }
    RowFormDiagnostics.pageLookup();
    KeyValueLeafPage page = documentPageInMemory(recordPageKey);
    if (page == null) {
      RowFormDiagnostics.longWayToPage();
      reusableIndexLogKey.setIndexType(IndexType.DOCUMENT)
                         .setRecordPageKey(recordPageKey)
                         .setIndexNumber(index)
                         .setRevisionNumber(revisionNumber);
      page = pageOfRecord(getRecordPage(reusableIndexLogKey, true), recordKey, recordPageKey, IndexType.DOCUMENT);
      if (page == null) {
        return null;
      }
    }
    if (page.holdsRows() && guardedPage == page) {
      final RowPage rows = keepRows(page);
      if (rows != null) {
        final DataRecord record = readableRowRecord(requireNonNull(rowRecord), rows, recordKey, false);
        if (record != null) {
          return record;
        }
      }
    }
    return readableDocumentRecord(page, recordKey);
  }

  /**
   * {@link #loadRecordPage} for a document page that is in memory with all indirect pages above it, without what that
   * asks for other indexes and other states of a page. The guard of this reader is on the page then.
   *
   * <p>
   * Each reader has a copy of its revision root that refers to no page in memory, so its first document page takes the long
   * way, and that one loads the symbol tables of the texts.
   *
   * @return the page, or {@code null} if it has to be found the long way: the writer has its own pages, and a page can
   *         be absent, not loaded, evicted, or in need of its global strings
   */
  private @Nullable KeyValueLeafPage documentPageInMemory(final long recordPageKey) {
    if (trxIntentLog != null) {
      return null;
    }
    final PageReference reference = documentPageReferenceInMemory(recordPageKey);
    // Once a page has its global strings it keeps them, so that can be asked before the page is held. A page that let itself
    // be held is not closed and has its records.
    if (reference == null || !(reference.getPage() instanceof KeyValueLeafPage page) || page.needsGlobalStringResolution()
        || !page.tryAcquireGuard()) {
      return null;
    }
    holdPageGuard(page);
    RecordPage recent = mostRecentDocumentPage;
    if (recent == null) {
      recent = new RecordPage();
      mostRecentDocumentPage = recent;
    }
    recent.set(-1, recordPageKey, revisionNumber, reference, page);
    return page;
  }

  /** The reference of a document page if all indirect pages above it are in memory, otherwise {@code null}. */
  private @Nullable PageReference documentPageReferenceInMemory(final long recordPageKey) {
    PageReference reference = rootPage.getIndirectDocumentIndexPageReference();
    final int[] exponents = Constants.INP_LEVEL_PAGE_COUNT_EXPONENT;
    final int levels = rootPage.getCurrentMaxLevelOfDocumentIndexIndirectPages();
    if (levels == 0) {
      return null;
    }
    long inLevel = recordPageKey;
    for (int level = exponents.length - levels; level < exponents.length; level++) {
      final long offset = inLevel >>> exponents[level];
      if (offset >= Constants.INP_REFERENCE_COUNT || !(reference.getPage() instanceof IndirectPage indirect)) {
        return null;
      }
      reference = indirect.referenceAt((int) offset);
      if (reference == null) {
        return null;
      }
      inLevel -= offset << exponents[level];
    }
    return reference;
  }

  /**
   * The document page of the last lookup if it is the one asked for and this reader still holds its guard: what
   * {@link #loadRecordPage} answers in that case, without the way there. A page that is held has gone that way once, so
   * its symbol tables are loaded.
   */
  private @Nullable KeyValueLeafPage heldDocumentPage(final long recordPageKey) {
    final RecordPage recent = mostRecentDocumentPage;
    final KeyValueLeafPage held = guardedPage;
    if (recent == null || held == null || recent.recordPageKey != recordPageKey || recent.revision != revisionNumber) {
      return null;
    }
    return held == recent.page && held.isReadable() && !held.needsGlobalStringResolution()
        ? held
        : null;
  }

  /**
   * Keep the rows of the page whose guard this reader holds, for the next record of it.
   *
   * @return the rows, or {@code null} if the page has slots now
   */
  private @Nullable RowPage keepRows(final KeyValueLeafPage held) {
    final RowPage rows = held.rows();
    if (rows != null) {
      if (rowRecord == null) {
        rowRecord = new RowRecord();
      }
      guardedRows = rows;
    }
    return rows;
  }

  @Override
  public DataRecord getValue(final KeyValuePage<? extends DataRecord> page, final long nodeKey) {
    final KeyValueLeafPage recordPage = (KeyValueLeafPage) page; // the only kind of record page
    return recordPage.holdsNodeHistoryRuns()
        ? getEncodedNodeHistory(recordPage, nodeKey)
        : getSlottedValue(recordPage, nodeKey);
  }

  /**
   * One node's history out of a page that holds it as runs (FMT-243). An entry the page does not hold
   * may live in an overflow page of its own.
   */
  private @Nullable DataRecord getEncodedNodeHistory(final KeyValueLeafPage page, final long nodeKey) {
    final DataRecord entry = page.readNodeHistory(nodeKey);
    if (entry != null || page.getReferencesMap().isEmpty()) {
      return entry;
    }
    final PageReference reference = page.getPageReference(nodeKey);
    return isReadableOverflowReference(reference)
        ? readOverflowRecord(reference, page, nodeKey)
        : null;
  }

  private DataRecord readOverflowRecord(final PageReference reference, final KeyValueLeafPage page,
      final long nodeKey) {
    final MemorySegment data = readOverflowPage(reference, page, nodeKey).getData();
    try {
      return getDataRecord(nodeKey, StorageEngineReader.recordPageOffset(nodeKey), requireStoredForm(data, nodeKey),
          page);
    } catch (final RuntimeException undecodable) {
      throw UnreadablePage.named(resourceConfig, reference.getKey(), undecodable);
    }
  }

  /** The record of an overflow page; the joined form of a history is one of memory only (FMT-244). */
  private static MemorySegment requireStoredForm(final MemorySegment recordSegment, final long nodeKey) {
    if (recordSegment.get(ValueLayout.JAVA_BYTE, 0) == NodeKind.REVISION_REFERENCES_NODE.getId()
        && (recordSegment.byteSize() == 1
            || recordSegment.get(ValueLayout.JAVA_BYTE, 1) == RevisionReferencesNode.JOINED_FORM)) {
      throw new IllegalStateException("The overflow page of node " + nodeKey + " holds a history in no stored form");
    }
    return recordSegment;
  }

  private @Nullable DataRecord getSlottedValue(final KeyValueLeafPage page, final long nodeKey) {
    final int offset = StorageEngineReader.recordPageOffset(nodeKey);
    final DataRecord cached = page.getRecord(offset);
    if (cached != null) {
      // Record was found in records[] cache. Ensure FSST symbol table is propagated
      // (needed when a cached page from the write transaction is reused by a read session
      // — the FSST table is built at commit time but records[] may already be populated)
      propagateFsstSymbolTableToRecord(cached, page);
      return cached;
    }
    // A fused overflow descriptor is intentionally a populated flyweight slot so page scans
    // can locate its field metadata. It is not a complete record: point reads must resolve the
    // authoritative same-key OverflowPage below. The slotted-page decoder performs that cold
    // descriptor check once; doing it here as well taxes every ordinary point read.
    final DataRecord dataRecord = getRecordFromSlottedPage(page, nodeKey, offset);
    if (dataRecord != null) {
      return dataRecord;
    }
    // Overflow page fallback
    final PageReference reference = page.getPageReference(nodeKey);
    if (isReadableOverflowReference(reference)) {
      return readOverflowRecord(reference, page, nodeKey);
    }
    if (KeyValueLeafPage.DEBUG_MEMORY_LEAKS) {
      LOGGER.error(
          "getValue miss: nodeKey={} offset={} on page {} (type={}, pageRev={}, trxRev={}, closed={}, orphaned={}, guards={}, slotPopulated={}, slottedPage={})",
          nodeKey, offset, page.getPageKey(), page.getIndexType(), page.getRevision(), revisionNumber, page.isClosed(),
          page.isOrphaned(), page.getGuardCount(), page.hasSlottedPageSlot(nodeKey), page.getSlottedPage());
    }
    return null;
  }

  /**
   * Get a record from a slotted page. Flyweight records (nodeKindId > 0) are created via
   * FlyweightNodeFactory and bound directly to page memory. Legacy records (nodeKindId == 0) are
   * deserialized from the heap bytes.
   */
  @SuppressWarnings({"unchecked", "rawtypes"})
  private DataRecord getRecordFromSlottedPage(final KeyValueLeafPage kvlPage, final long nodeKey, final int offset) {
    MemorySegment slottedPage = kvlPage.slottedPageIfPresent();
    if (slottedPage == null) {
      final RowPage rows = kvlPage.rows();
      if (rows != null) {
        return getRecordFromRows(kvlPage, rows, nodeKey, offset);
      }
      slottedPage = kvlPage.getSlottedPage();
    }
    if (!PageLayout.isSlotPopulated(slottedPage, offset)) {
      return null;
    }
    if (kvlPage.isFusedOverflowDescriptor(offset)) {
      return null;
    }
    // Before the kind is read and long before FlyweightNodeFactory binds onto the heap or the
    // DeweyID trailer is fetched out of it. The factory takes a bare segment and so cannot gate for
    // itself; ordering it here is what makes that safe.
    kvlPage.ensureChunkFor(offset);
    final int nodeKindId = PageLayout.getDirNodeKindId(slottedPage, offset);
    if (nodeKindId > 0) {
      // Flyweight format: create binding shell and bind to page memory (zero-copy read)
      final FlyweightNode fn =
          FlyweightNodeFactory.createAndBind(slottedPage, offset, nodeKey, resourceConfig.nodeHashFunction);
      // Propagate DeweyID from page to flyweight node (stored inline after record data).
      // setDeweyIDBytes stores raw bytes lazily — no SirixDeweyID parsing until getDeweyID().
      if (resourceConfig.areDeweyIDsStored && fn instanceof Node node) {
        final byte[] deweyIdBytes = kvlPage.getDeweyIdAsByteArray(offset);
        if (deweyIdBytes != null) {
          node.setDeweyIDBytes(deweyIdBytes);
        }
      }
      // Propagate FSST symbol table to flyweight string nodes for lazy decompression
      propagateFsstSymbolTableToRecord((DataRecord) fn, kvlPage);
      // Do NOT cache FlyweightNode in page's records[] — pages are shared between transactions.
      // A node that refers to slots cannot ask whether their page is still there, as one that refers to a row does.
      return kvlPage.holdsRows()
          ? freeOfPage((DataRecord) fn)
          : (DataRecord) fn;
    } else {
      // Legacy format in slotted page heap: deserialize normally
      final var data = kvlPage.getSlot(offset);
      if (data != null) {
        final var record = getDataRecord(nodeKey, offset, data, kvlPage);
        return record;
      }
      return null;
    }
  }

  /**
   * A node for the record that the reader of rows has moved to (FMT-272, rule 8). A reader of a revision is asked for a
   * field or two, so the node reads those when they are wanted. A write transaction makes each of its nodes free of the
   * page at once, and the reader of rows, which has just been there, gives everything for less. A node for a record that a
   * page of rows has in slots, because somebody asked for them or because it is from a slotted fragment, has everything at
   * once in both.
   */
  private DataRecord copy(final RowRecord currentRow) {
    return (DataRecord) (trxIntentLog == null
        ? FlyweightNodeFactory.createForRow(currentRow, resourceConfig.nodeHashFunction)
        : FlyweightNodeFactory.createFromRow(currentRow, resourceConfig.nodeHashFunction));
  }

  /** As {@link #copy}, of a page with labels; apart from it, so that the copy of a record without one stays a part of its caller. */
  private DataRecord copyWithLabel(final RowRecord currentRow) {
    final DataRecord node = copy(currentRow);
    ((Node) node).setDeweyIDBytes(trxIntentLog == null && ((FlyweightNode) node).isBound()
        ? RowPage.LABEL_OF_COPY
        : currentRow.label());
    return node;
  }

  /** The same record, which needs its page no longer. */
  private static @Nullable DataRecord freeOfPage(final @Nullable DataRecord dataRecord) {
    if (dataRecord instanceof FlyweightNode copy) {
      copy.unbind();
    }
    return dataRecord;
  }

  /**
   * A record of a page of rows (FMT-272, rules 2 and 8).
   *
   * @return {@code null} if the page itself does not have the record, and then its overflow page may
   */
  private @Nullable DataRecord getRecordFromRows(final KeyValueLeafPage page, final RowPage rows, final long nodeKey,
      final int offset) {
    RowFormDiagnostics.longWay();
    RowRecord currentRow = rowRecord;
    if (currentRow == null) {
      currentRow = new RowRecord();
      rowRecord = currentRow;
    }
    return switch (currentRow.moveTo(rows, offset)) {
      case RowRecord.NO_ROW -> {
        final KeyValueLeafPage rest = page.slottedRest();
        yield rest == null
            ? null
            : freeOfPage(getRecordFromSlottedPage(rest, nodeKey, offset));
      }
      case RowRecord.REMOVED -> new DeletedNode(
          new NodeDelegate(nodeKey, 0, resourceConfig.nodeHashFunction, 0, 0, (SirixDeweyID) null));
      case RowRecord.OVERFLOW -> null;
      default -> resourceConfig.areDeweyIDsStored
          ? copyWithLabel(currentRow)
          : copy(currentRow);
    };
  }

  private static final LongAdder OVERFLOW_PAGES_READ_UNPINNED = new LongAdder();

  /** Overflow pages read from storage without pinning their payload on the reference. */
  public static long overflowPagesReadUnpinned() {
    return OVERFLOW_PAGES_READ_UNPINNED.sum();
  }

  /** Written document carriers may be swizzled within the shared heap budget (MEM-204). */
  private OverflowPage readOverflowPage(final PageReference reference, final KeyValuePage<?> owner,
      final long recordKey) {
    if (reference.getPage() instanceof OverflowPage overflowPage) {
      return overflowPage;
    }
    final Page loadedPage = readPage(reference);
    if (!(loadedPage instanceof OverflowPage loaded)) {
      throw wrongKind(reference, loadedPage, "an overflow page");
    }
    if (owner instanceof KeyValueLeafPage leaf && owner.getIndexType() == IndexType.DOCUMENT) {
      final OverflowPage retained =
          StoredOverflowPages.GLOBAL.retain(reference, loaded, leaf, recordKey, databaseId, resourceId);
      if (reference.getPage() == retained) {
        return retained;
      }
      OVERFLOW_PAGES_READ_UNPINNED.increment();
      return retained;
    }
    OVERFLOW_PAGES_READ_UNPINNED.increment();
    return loaded;
  }

  /** Read one page; a page that cannot be read fails with an error that names it (FMT-248). */
  private Page readPage(final PageReference reference) {
    try {
      return pageReader.read(reference, resourceConfig);
    } catch (final RuntimeException failure) {
      throw UnreadablePage.named(resourceConfig, reference.getKey(), failure);
    }
  }

  /**
   * As {@link #readPage}, for a page whose reader may decline: see
   * {@link UnreadablePage#namedForTrie}.
   */
  private Page readTriePage(final PageReference reference) {
    try {
      return pageReader.read(reference, resourceConfig);
    } catch (final RuntimeException failure) {
      throw UnreadablePage.namedForTrie(resourceConfig, reference.getKey(), failure);
    }
  }

  private KeyValueLeafPage readRecordPage(final PageReference reference) {
    return recordPageOf(reference, readPage(reference));
  }

  private KeyValueLeafPage readRecordPageLazily(final PageReference reference) {
    final Page page;
    try {
      page = pageReader.readRecordPageLazily(reference, resourceConfig);
    } catch (final RuntimeException failure) {
      throw UnreadablePage.named(resourceConfig, reference.getKey(), failure);
    }
    return recordPageOf(reference, page);
  }

  private KeyValueLeafPage recordPageOf(final PageReference reference, final @Nullable Page page) {
    if (page instanceof KeyValueLeafPage recordPage) {
      return recordPage;
    }
    throw wrongKind(reference, page, "a record page");
  }

  private @Nullable RegionsOnlyPage readRegionsOnly(final PageReference reference, final int regionKindMask,
      final int regionDeferMask) {
    try {
      return pageReader.readRegionsOnly(reference, resourceConfig, regionKindMask, regionDeferMask);
    } catch (final RuntimeException failure) {
      throw UnreadablePage.named(resourceConfig, reference.getKey(), failure);
    }
  }

  /** Retires a page that decoded as another kind than its reference names and returns the failure. */
  private SirixIOException wrongKind(final PageReference reference, final @Nullable Page page, final String expected) {
    final SirixIOException failure = foreignKind(reference, page, expected);
    retireUnadoptedPage(page, failure);
    return failure;
  }

  /** As {@link #wrongKind}, for a page its caller retires. */
  private SirixIOException foreignKind(final PageReference reference, final @Nullable Page page,
      final String expected) {
    return UnreadablePage.failure(resourceConfig, reference.getKey(),
        "expected " + expected + " but found " + (page == null
            ? "nothing"
            : page.getClass().getSimpleName()),
        null);
  }

  /**
   * {@inheritDoc}
   *
   * <p>
   * Like index record overflow, projection side pages are deliberately <em>not</em> swizzled onto
   * their HOT-leaf reference. HOT cache weight accounts for the leaf's slot memory, not arbitrary
   * side-map byte arrays; swizzling a scan's segments would therefore bypass the configured cache
   * byte bound and regrow old generation after a bounded ingest. Projection scans use the coalesced
   * batch path for locality instead.
   * </p>
   */
  @Override
  public @Nullable OverflowPage readSideOverflowPage(final PageReference reference) {
    if (reference.getPage() instanceof OverflowPage segmentPage) {
      return segmentPage;
    }
    if (reference.getKey() == Constants.NULL_ID_LONG) {
      return null;
    }
    // The parent side persists a bare offset key (no page-kind tag, no hash — integrity lives
    // in the owning descriptor). A dangling/corrupted offset can decode as ANY page kind; turn
    // that into an attributable error instead of a ClassCastException deep in a scan.
    final var loadedPage = readPage(reference);
    if (!(loadedPage instanceof OverflowPage segmentPage)) {
      throw wrongKind(reference, loadedPage, "an overflow page");
    }
    return segmentPage;
  }

  /**
   * {@inheritDoc}
   *
   * <p>
   * Routes through the backend reader's COALESCED batch read (two preads per run of near-adjacent
   * offsets instead of two per segment) — the projection column fetch's dominant cost on warm caches
   * was the per-segment syscall pair.
   */
  @Override
  public OverflowPage[] readSideOverflowPageBatch(final long[] offsets) {
    final PageReference[] references = new PageReference[offsets.length];
    for (int i = 0; i < offsets.length; i++) {
      if (offsets[i] >= 0 && offsets[i] != Constants.NULL_ID_LONG) {
        final PageReference reference = new PageReference();
        reference.setKey(offsets[i]);
        references[i] = reference;
      }
    }
    final Page[] loadedPages;
    try {
      loadedPages = pageReader.read(references, resourceConfig);
    } catch (final RuntimeException failure) {
      throw nameUnreadable(references, failure);
    }
    final OverflowPage[] pages = new OverflowPage[offsets.length];
    for (int i = 0; i < loadedPages.length; i++) {
      final var loadedPage = loadedPages[i];
      if (loadedPage == null) {
        continue;
      }
      if (!(loadedPage instanceof OverflowPage segmentPage)) {
        final SirixIOException foreign = foreignKind(references[i], loadedPage, "an overflow page");
        retireUnadoptedPages(loadedPages, 0, foreign);
        throw foreign;
      }
      pages[i] = segmentPage;
    }
    return pages;
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private DataRecord getDataRecord(long key, int offset, MemorySegment data, KeyValuePage<? extends DataRecord> page) {
    reusableBytesIn.reset(data, 0);
    var record = resourceConfig.recordPersister.deserialize(reusableBytesIn, key, page.getDeweyIdAsByteArray(offset),
        resourceConfig);

    // Propagate FSST symbol table to string nodes for lazy decompression
    // Only KeyValueLeafPage has FSST symbol table support
    if (page instanceof KeyValueLeafPage kvPage) {
      propagateFsstSymbolTableToRecord(record, kvPage);
    }

    // Do NOT cache deserialized records in the page's records[] here.
    // Pages in the buffer manager are shared between transactions.
    // Caching creates shared mutable references that violate snapshot isolation:
    // a write transaction mutating the cached record would be visible to
    // read-only transactions reading from the same committed page.
    return record;
  }

  /**
   * Propagate FSST symbol table from page to string nodes. This enables lazy decompression when
   * getValue() is called.
   */
  private void propagateFsstSymbolTableToRecord(DataRecord record, KeyValueLeafPage page) {
    if (record == null || page == null) {
      return;
    }
    // Resolve for the PAGE first, whatever the record's type: flyweight string reads do not
    // decode through the record at all — they go through the page's own parsed-symbols cache
    // (KeyValueLeafPage#fsstSymbols), which treats a null table as "nothing is compressed" and
    // hands back the compressed payload as the value. Resolving here is what turns the page's
    // dictionary id into the bytes that cache parses.
    final byte[] fsstSymbolTable = resolveFsstSymbolTable(page);
    if (fsstSymbolTable == null || fsstSymbolTable.length == 0) {
      return;
    }
    if (record instanceof StringNode stringNode) {
      stringNode.setFsstSymbolTable(fsstSymbolTable);
    } else if (record instanceof ObjectNamedStringNode fusedNode) {
      // Fused field strings decode through the node's own table field, exactly like StringNode —
      // and since FSST reached the fused kind they are the records that actually carry
      // compressed payloads on JSON data.
      fusedNode.setFsstSymbolTable(fsstSymbolTable);
    }
  }

  /**
   * The symbol table this page's strings were encoded against, fetching it from the dictionary trie
   * the first time and caching it on the page.
   *
   * <p>
   * A page carries the table itself only in databases written before symbol tables moved into the
   * dictionary; since then it carries an id, and this is where that id becomes bytes. It cannot
   * happen at deserialization — that has no reader to walk the trie with — and it should not happen
   * eagerly, because most pages are never asked for a string.
   *
   * <p>
   * Resolution goes through this reader, so it lands on the revision this reader is positioned at.
   * That is the whole point of storing the tables as versioned records: a page written at revision N
   * names the table that existed at revision N, and copy-on-write keeps that record reachable no
   * matter how many times later revisions rebuild.
   *
   * @param page the page whose symbol table is wanted
   * @return the symbol table, or {@code null} if the page has none
   */
  /**
   * Resolve the symbol table of every fragment about to be combined.
   *
   * <p>
   * The versioning combine decodes each fragment's compressed strings through
   * {@code FsstAwareSlotCopier}, built from the fragment's table <em>bytes</em>. A fragment fresh off
   * disk carries only the dictionary id — and a copier built from {@code null} is inactive, which
   * would make the combine raw-copy still-compressed payloads into a target page that, by the
   * copier's own invariant, carries no table. Nothing would fail at that point; the strings would
   * simply read back as garbage later. So the ids are turned into bytes here, at the last moment
   * before the combine, where every caller funnels through.
   *
   * <p>
   * Costs nothing when FSST is off: no fragment carries an id, and the loop reduces to an instanceof
   * and a field check per fragment. Package-private for the writer's combine-for- modification, which
   * funnels through the same requirement.
   *
   * @param fragments the fragments about to be combined, oldest to newest
   */
  void resolveFsstSymbolTables(final List<? extends KeyValuePage<?>> fragments) {
    for (final KeyValuePage<?> fragment : fragments) {
      if (fragment instanceof KeyValueLeafPage kvl) {
        resolveFsstSymbolTable(kvl);
      }
    }
  }

  /**
   * All FSST symbol tables reachable from this reader's revision, keyed by dictionary id.
   * {@code null} until {@link #ensureFsstSymbolTablesLoaded()} runs; stays {@code null} forever when
   * the resource does not use FSST.
   */
  private Long2ObjectOpenHashMap<byte[]> fsstSymbolTablesById;

  /**
   * The database type of this reader's resource, which fixes the NamePage dictionary offsets in use.
   * The single derivation point for reader and writer alike — the two must never disagree, or tables
   * get stored under one offset and looked up under another.
   */
  DatabaseType databaseType() {
    return resourceSession instanceof JsonResourceSession
        ? DatabaseType.JSON
        : DatabaseType.XML;
  }

  /**
   * Materialise the revision's symbol tables from the dictionary trie, once per reader.
   *
   * <p>
   * Eager and whole rather than lazy and per-id, for a structural reason: the place that needs a
   * table most urgently — the fragment combine — runs <em>inside</em> the record-page cache's page
   * load, under that key's load lock, and walking the VALUE trie from there takes a second load lock
   * of the same cache, the stripe the VALUE key's hash falls on. So tables are fetched out here,
   * before the load begins, and resolution inside the load becomes a plain map lookup: the load never
   * takes a second load lock in an order the data decides. The dictionary is tiny — one table per
   * revision that rebuilt, a couple of kilobytes each — and a resource without FSST pays a single
   * field test.
   *
   * <p>
   * This is the same shape {@code Names} uses for the name dictionary itself: load the whole thing
   * through {@code getRecord} from outside any page load, then answer lookups from memory.
   */
  void ensureFsstSymbolTablesLoaded() {
    if (fsstSymbolTablesById != null || resourceConfig.stringCompressionType != StringCompressionType.FSST) {
      return;
    }
    final Long2ObjectOpenHashMap<byte[]> tables = new Long2ObjectOpenHashMap<>(4);
    final long latest = ValuePage.latestSymbolTable(getValuePage(getActualRevisionRootPage()));
    // Publish the (possibly still empty) map BEFORE walking the trie: the walk itself re-enters
    // getRecordPage, and re-running this guard there must be a no-op rather than a second walk.
    fsstSymbolTablesById = tables;
    // The walk gets its own key object. It MUST NOT go through getRecord: this method runs from
    // inside getRecordPage while the caller's reusableIndexLogKey is live, and getRecord mutates
    // that shared instance — the nested VALUE lookups would rewrite it under the outer DOCUMENT
    // lookup, which would then silently read the VALUE page and hand back the wrong record.
    final IndexLogKey walkKey = new IndexLogKey(IndexType.VALUE, 0, ValuePage.SYMBOL_TABLES, revisionNumber);
    // Ids are opaque — the only contract is positive, increasing, never reused — so every key up
    // to the high-water mark is probed and anything that is not a symbol table is skipped.
    for (long id = 1; id <= latest; id++) {
      walkKey.setRecordPageKey(pageKey(id, IndexType.VALUE));
      final PageReferenceToPage referenceToPage = getRecordPage(walkKey);
      if (referenceToPage == null || referenceToPage.page == null) {
        continue;
      }
      if (getValue((KeyValueLeafPage) referenceToPage.page, id) instanceof FsstSymbolTableNode symbolTable) {
        tables.put(id, symbolTable.getTable());
      }
    }
  }

  /**
   * The symbol table this page's strings were encoded against, from the pre-loaded dictionary.
   *
   * <p>
   * A page carries the table itself only when this commit's writer handed it over before
   * serialization; a page fresh off disk carries an id, and this is where the id becomes bytes. It
   * cannot happen at deserialization — no reader in scope — and the trie cannot be walked from here,
   * because this may run inside the record-page cache's page load, under that key's load lock (see
   * {@link #ensureFsstSymbolTablesLoaded()}).
   *
   * <p>
   * Resolution lands on the tables reachable from this reader's revision. That is the point of
   * storing them as versioned records: a page written at revision N names the table that existed at
   * revision N, appends never displace it, and copy-on-write keeps it reachable from every later
   * root.
   *
   * @param page the page whose symbol table is wanted
   * @return the symbol table, or {@code null} if the page has none
   */
  @Override
  public void ensureFsstSymbolTable(final KeyValueLeafPage page) {
    if (page != null) {
      ensureFsstSymbolTablesLoaded();
      resolveFsstSymbolTable(page);
    }
  }

  private byte[] resolveFsstSymbolTable(final KeyValueLeafPage page) {
    final byte[] cached = page.getFsstSymbolTable();
    if (cached != null) {
      return cached;
    }
    final long id = page.getFsstSymbolTableId();
    if (id == KeyValueLeafPage.NO_FSST_SYMBOL_TABLE_ID) {
      return null;
    }
    if (fsstSymbolTablesById == null) {
      // A page carrying an id can only come from an FSST-enabled writer, and every route to one
      // passes the DOCUMENT guard in getRecordPage that loads the dictionary. If this fires, a
      // new call path skipped that guard — fail here, at the cause, rather than hand back
      // plausible garbage from a missing table.
      throw new IllegalStateException("page " + page.getPageKey() + " references FSST symbol table " + id
          + " but the symbol-table dictionary was never loaded for this reader");
    }
    final byte[] table = fsstSymbolTablesById.get(id);
    if (table == null) {
      throw new IllegalStateException(
          "page " + page.getPageKey() + " references FSST symbol table " + id + ", which does not exist at revision "
              + getRevisionNumber() + " — its compressed strings cannot be decoded");
    }
    page.setFsstSymbolTable(table);
    return table;
  }


  // ==================== TRIE LANE (GLOBAL STRING DICTIONARIES) ====================

  /**
   * Guards against a resolution walking into another resolution.
   *
   * <p>
   * The dictionary walk re-enters {@link #getRecordPage(IndexLogKey, boolean)} for the NAME,
   * PROJECTION and PATH_SUMMARY pages it needs, and every one of those returns through the funnel
   * that starts a resolution. None of those page kinds carries a global tag today, so the recursion
   * would terminate on content — which is exactly the kind of termination argument that stops holding
   * when someone converts a new column. This makes it structural instead: a resolution in progress
   * refuses to start another, full stop.
   * </p>
   *
   * <p>
   * Plain {@code boolean} rather than a thread-local or an atomic: a {@code NodeStorageEngineReader}
   * belongs to one transaction on one thread, which is the same assumption
   * {@code reusableIndexLogKey} and {@code guardedPage} already make.
   * </p>
   */
  private boolean resolvingGlobalStrings;

  /**
   * This transaction's dictionary resolver, or {@link TrieLaneDictionaries#NONE}; built on demand.
   *
   * <p>
   * Transaction-scoped and it stays that way. It holds this reader, so nothing that outlives the
   * transaction may reference it — which is why a page is handed the BYTES it produces
   * ({@link ResolvedGlobalStrings}) and never this object.
   * </p>
   */
  private @Nullable GlobalStringDictionaries trieLaneDictionaries;

  /** Reused header parse for the resolution pass; one per reader, never handed out. */
  private StringRegion.@Nullable Header trieLaneHeaderScratch;

  /**
   * Turn a page's global-tag ids into bytes and leave them on the page.
   *
   * <p>
   * <b>The guard transfer is the load-bearing part.</b> The dictionary walk below re-enters
   * {@code getRecordPage} for NAME/PROJECTION pages, and every entry calls
   * {@link #closeCurrentPageGuard()} and repoints {@link #guardedPage} at the page it fetched. The
   * caller of the outer lookup is about to read THIS page's {@code MemorySegment} believing it is
   * guarded, so an unprotected walk would let the sweeper free the frame under a live read — a
   * use-after-free, not a wrong value, and therefore invisible to every correctness witness. So a
   * guard is taken before the walk and handed to {@code guardedPage} afterwards: the count never
   * dips, and the field ends up where the caller needs it.
   * </p>
   *
   * <p>
   * {@code setMostRecentPage} needs no such care — it stores per-{@link IndexType} fields, so a NAME
   * or PROJECTION fetch cannot displace the DOCUMENT entry. Nor does {@code reusableIndexLogKey}:
   * {@code getRecord} stops reading it the moment {@code getRecordPage} returns, and
   * {@link #acquireDocumentPage} never fills it.
   * </p>
   */
  private void resolveGlobalStrings(final KeyValueLeafPage page) {
    if (!page.tryAcquireGuard()) {
      // CLOSED or ORPHANED, so there is no page to resolve against and no frame to protect. Every
      // caller of getRecordPage re-checks the page it got (tryAcquireGuard, or getSlottedPage() !=
      // null) and gives up on exactly this condition, so returning here hands the caller a page it
      // was going to reject anyway rather than inventing a failure of our own.
      return;
    }
    try {
      resolveGlobalStringsUnguarded(page);
    } finally {
      closeCurrentPageGuard();
      // Adopts the guard taken above rather than acquiring a fresh one, so there is no instant in
      // which this page is held by nobody.
      holdPageGuard(page);
    }
  }

  private void resolveGlobalStringsUnguarded(final KeyValueLeafPage page) {
    if (resolvingGlobalStrings) {
      return;
    }
    resolvingGlobalStrings = true;
    // Take the shared key away from the walk for its duration. Every nested lookup -- including the
    // getRecord inside PathSummaryReader's constructor, three frames down -- then mutates the walk's
    // own key, and the caller's survives by construction rather than by an audit that the next
    // caller invalidates. See dictionaryWalkKey.
    if (dictionaryWalkKey == null) {
      dictionaryWalkKey = new IndexLogKey(null, 0, 0, 0);
    }
    final IndexLogKey callersKey = reusableIndexLogKey;
    reusableIndexLogKey = dictionaryWalkKey;
    try {
      page.setResolvedGlobalStrings(buildGlobalStringTable(page));
    } finally {
      reusableIndexLogKey = callersKey;
      resolvingGlobalStrings = false;
    }
  }

  /**
   * Parse the page's string-region header and hand the whole thing to
   * {@link ResolvedGlobalStrings#resolve}.
   *
   * <p>
   * The split is deliberate: this owns the SITE (a header scratch belonging to one reader, and the
   * caller's guard discipline), while what a resolution IS lives beside the table it produces — where
   * a test can drive the real walk against a stub dictionary rather than restate it.
   * </p>
   */
  private ResolvedGlobalStrings buildGlobalStringTable(final KeyValueLeafPage page) {
    final RegionTable regions = page.getRegionTable();
    final MemorySegment stringPayload = regions == null
        ? null
        : regions.payload(RegionTable.KIND_STRING);
    if (stringPayload == null || stringPayload.byteSize() == 0) {
      return ResolvedGlobalStrings.NONE;
    }
    StringRegion.Header header = trieLaneHeaderScratch;
    if (header == null) {
      header = new StringRegion.Header();
      trieLaneHeaderScratch = header;
    }
    header.parseInto(stringPayload);
    // The resolver is built only once we are here, which is only reached for a page that already
    // said it carries a global tag: a resource with no rank-ordered dictionary never enumerates its
    // index definitions.
    return ResolvedGlobalStrings.resolve(header, stringPayload, trieLaneDictionaries(), page.getPageKey());
  }

  /**
   * This transaction's resolver, built on first use from the resource's projection definitions.
   *
   * <p>
   * Two things have to be joined to answer "which dictionary does this tag resolve against". The
   * projection's metadata blob holds the dictionary anchor per COLUMN; the path summary turns a
   * column's declared path into the path node keys a string region tags with. Neither alone is the
   * map, and the {@code Handle} the query side uses carries only relative path STRINGS, so the
   * definitions are read here — the same source {@code ProjectionIndexRowExtractor} resolves against
   * when it builds rows.
   * </p>
   *
   * <p>
   * A field path may resolve to SEVERAL path node keys (the same shape under different roots), so the
   * map is many-to-one and every one of those keys gets the column's anchor. The reverse — one key
   * claimed by two columns with different dictionaries — is ambiguous, and such a key is dropped
   * rather than guessed at: a page naming a dictionary the map does not agree with is refused loudly
   * by {@link #buildGlobalStringTable}, which is the correct outcome for a question with two answers.
   * </p>
   */
  /**
   * Whether this resource's DOCUMENT pages may carry dictionary ids, and must therefore be expanded
   * on the LAZY route. The answer is a property of the revision on disk, not of a JVM flag: a
   * database converted under either lane must be read lazily by every later JVM whatever its flags
   * say.
   *
   * <p>
   * Answered from ONE reference on the value page — does this revision have a projection value
   * dictionary at all — and deliberately not from the resolver. This runs INSIDE a page lookup, and
   * building the resolver reads: the trie lane walks the path summary, and the segment lane reads the
   * directory record through the trie of those values. A record read nested in a document lookup
   * leaves the outer lookup reading ITS record out of the nested read's state, which surfaces as a
   * dictionary record handed back for a document node key. The resolver is built where values are
   * actually resolved ({@link #buildGlobalStringTable}), which is outside any lookup and is where the
   * trie lane has always read its dictionary records.
   * </p>
   *
   * <p>
   * Conservative in the safe direction: a resource that has a dictionary but no converted page reads
   * lazily for nothing, which costs chunk framing on a point lookup. The other error — eager
   * expansion of a page that does carry ids — is a page that cannot be read at all.
   * </p>
   */
  private boolean documentPagesUseTheTrieLane() {
    final byte known = dictionaryIdsOfDocumentPages;
    if (known != NOT_KNOWN) {
      return known == MAY_BE_THERE;
    }
    // While a write transaction is open, YES unconditionally. The dictionary sub-trie of a load in
    // progress lives in the revision being BUILT, which this reader — the writer's own — does not see
    // through its committed revision root, so asking the value page would answer no for the whole load
    // and refuse the first converted page the writer reads back. The cost of the conservative answer
    // is chunk framing on the writer's own reads; the cost of the wrong one is a load that dies.
    if (hasTrxIntentLog()) {
      return true;
    }
    final boolean mayCarry = ValuePage.hasProjectionValues(getValuePage(getActualRevisionRootPage()));
    // Cached only here, where the revision is finished and the answer cannot change.
    dictionaryIdsOfDocumentPages = mayCarry
        ? MAY_BE_THERE
        : ARE_NOT_THERE;
    return mayCarry;
  }

  private static final byte NOT_KNOWN = 0;
  private static final byte MAY_BE_THERE = 1;
  private static final byte ARE_NOT_THERE = 2;

  /**
   * Memo for {@link #documentPagesUseTheTrieLane}; one value-page reference check per reader. A byte
   * lies beside the booleans, where a reference made each reader eight bytes larger.
   */
  private byte dictionaryIdsOfDocumentPages;

  /**
   * A LIVE resolver installed by a lane that is still filling its dictionaries, or {@code null}.
   *
   * <p>
   * Outranks both persisted routes for as long as it is set, and must: a load commits more than once,
   * and every commit before the last writes pages whose ids name a dictionary that is sealed only at
   * the final one. Those pages are read back by the writer itself, and the persisted routes have
   * nothing to answer with yet.
   * </p>
   */
  private volatile @Nullable GlobalStringDictionaries liveLaneDictionaries;

  void installLiveLaneDictionaries(final @Nullable GlobalStringDictionaries live) {
    this.liveLaneDictionaries = live;
    // Whatever was memoised described a resource without this lane's dictionaries.
    this.trieLaneDictionaries = null;
    this.dictionaryIdsOfDocumentPages = NOT_KNOWN;
  }

  private GlobalStringDictionaries trieLaneDictionaries() {
    final GlobalStringDictionaries live = liveLaneDictionaries;
    if (live != null) {
      return live;
    }
    final GlobalStringDictionaries cached = trieLaneDictionaries;
    if (cached != null) {
      return cached;
    }
    // SEGMENT-scoped dictionaries first: a page written under them anchors on its SEGMENT, which the
    // per-column anchors cannot describe. A resource uses one lane or the other, never both, because
    // both are decided by the load that wrote the pages.
    GlobalStringDictionaries resolver = segmentLaneDictionaries();
    if (resolver == null) {
      final Int2LongMap anchors = collectTrieLaneAnchors();
      resolver = anchors.isEmpty()
          ? TrieLaneDictionaries.NONE
          : new TrieLaneDictionaries(this, anchors);
    }
    trieLaneDictionaries = resolver;
    return resolver;
  }

  /**
   * The SEGMENT-scoped resolver when this revision holds a segment dictionary directory, else
   * {@code null}.
   */
  private @Nullable GlobalStringDictionaries segmentLaneDictionaries() {
    // ONE record, at a key this reader does not have to be told, keyed by the TAG the page carries.
    // Everything else a resolver could be built from — which projection index wrote the page, that
    // index's column numbering, the field paths behind those columns — is knowledge the page does not
    // carry and the reader would have to reconstruct. Reached only from buildGlobalStringTable, which
    // is outside any page lookup: this reads a record through the VALUE trie, and the lazy gate that
    // runs inside a lookup deliberately does not.
    if (!ValuePage.hasProjectionValues(getValuePage(getActualRevisionRootPage()))) {
      return null;
    }
    final DataRecord stored = ValuePage.projectionValue(SegmentDictionaryDirectoryNode.DIRECTORY_KEY, this);
    if (!(stored instanceof SegmentDictionaryDirectoryNode directory)) {
      return null; // no lane ever sealed here — the trie lane's own anchors decide from here on
    }
    return new SegmentScopedReadDictionaries(this, directory);
  }


  private Int2LongMap collectTrieLaneAnchors() {
    final Int2LongMap anchors = new Int2LongOpenHashMap();
    final IndexController<?, ?> indexController = resourceSession.getRtxIndexController(revisionNumber);
    if (indexController == null) {
      return anchors;
    }
    PathSummaryReader pathSummary = null;
    for (final IndexDef indexDef : indexController.getIndexes().getIndexDefs()) {
      if (!indexDef.isProjectionIndex()) {
        continue;
      }
      final byte[] blob = ProjectionIndexHOTStorage.readMetadataBlob(this, indexDef.getID());
      if (blob == null) {
        continue;
      }
      final long[] columnAnchors = ProjectionIndexMetadata.parse(blob).valueDictionaryHeaderKeys();
      if (columnAnchors == null || !anyPositive(columnAnchors)) {
        continue;
      }
      if (pathSummary == null) {
        // Reuses THIS reader rather than opening one: openPathSummary synchronizes on the session
        // and creates a second NodeStorageEngineReader, and we are inside a page lookup. It is
        // deliberately NOT closed -- PathSummaryReader.close() closes the reader it was given, which
        // here is this transaction's own; PathSummaryWriter uses the same arrangement with the
        // writer.
        //
        // NOT cheap, and it is worth being accurate about which part: getInstance always constructs a
        // new PathSummaryReader. What the buffer manager caches is the PathSummaryData inside it, and
        // on a miss -- or on ANY write transaction, since the constructor rebuilds whenever
        // hasTrxIntentLog() is true -- construction walks the whole path summary in level order and
        // allocates a StructNode[maxNrOfNodes + 1] plus two maps. Bounded, because the resolver it
        // feeds is memoised for this reader's life, so a resource pays it at most once. Not free.
        pathSummary = PathSummaryReader.getInstance(this, resourceSession);
      }
      final List<Path<QNm>> fieldPaths = indexDef.getProjectionFields();
      if (columnAnchors.length != fieldPaths.size()) {
        // The blob's anchors and the definition's field paths are paired BY POSITION, and
        // ProjectionIndexMetadata already enforces that its own arrays agree. If these two disagree,
        // the pairing is not trustworthy at any index -- a shorter loop would silently pair the
        // surviving prefix and drop the tail. Skip the definition entirely: it contributes no
        // anchors, so every page tagging with one of its path classes is refused loudly at
        // resolution, which is the fail-safe direction AND says out loud that something is wrong.
        LOGGER.warn(
            "trie lane: projection index {} has {} dictionary anchors but {} declared field paths;"
                + " its anchors are not usable and pages using them will be refused",
            indexDef.getID(), columnAnchors.length, fieldPaths.size());
        continue;
      }
      for (int column = 0; column < columnAnchors.length; column++) {
        if (columnAnchors[column] <= 0L) {
          continue;
        }
        addAnchorsForColumn(anchors, pathSummary, fieldPaths.get(column), columnAnchors[column]);
      }
    }
    return anchors;
  }

  private static boolean anyPositive(final long[] values) {
    for (final long value : values) {
      if (value > 0L) {
        return true;
      }
    }
    return false;
  }

  private void addAnchorsForColumn(final Int2LongMap anchors, final PathSummaryReader pathSummary,
      final Path<QNm> fieldPath, final long dictionaryKey) {
    final LongSet pathClasses;
    try {
      pathClasses = pathSummary.getPCRsForPath(fieldPath);
    } catch (final PathException unresolvable) {
      // A declared path this revision's summary cannot parse contributes no anchor. Every page that
      // tags with one of its keys is then refused at resolution, which is the conservative answer:
      // the alternative is to resolve against a dictionary we could not confirm belongs to the tag.
      LOGGER.debug("trie lane: field path {} does not resolve at revision {}", fieldPath, revisionNumber, unresolvable);
      return;
    }
    for (final LongIterator keys = pathClasses.iterator(); keys.hasNext();) {
      final long pathNodeKey = keys.nextLong();
      if (pathNodeKey <= 0L || pathNodeKey > Integer.MAX_VALUE) {
        // String-region tags are ints. A path node key outside that range cannot be a tag, so it
        // cannot name a page this map has to answer for.
        continue;
      }
      final int tag = (int) pathNodeKey;
      final long previous = anchors.getOrDefault(tag, 0L);
      if (previous == 0L) {
        anchors.put(tag, dictionaryKey);
      } else if (previous != dictionaryKey) {
        // Two columns claim the same path class with different dictionaries. There is no right
        // answer, so there is no answer: drop the tag and let resolution refuse any page that uses
        // it, rather than pick one and return values that are plausible for the wrong column.
        anchors.remove(tag);
        LOGGER.warn("trie lane: path class {} is claimed by two dictionaries ({} and {}); tag disabled", tag, previous,
            dictionaryKey);
      }
    }
  }

  // ==================== FLYWEIGHT CURSOR SUPPORT ====================

  /**
   * Resolve the document page that holds a node key and take one guard on it for the caller: what a
   * move of the node cursor to another page needs, and nothing else. The caller finds the slot
   * itself.
   *
   * <p>
   * <b>What the caller gets.</b> A live page with exactly one guard that belongs to the caller, who
   * MUST release it with {@link PageGuard#release}. Nothing is allocated for a page that is in
   * memory: the guard has no object, and the most-recent entry is filled in place. The page is ready
   * to expand its chunks: a page of the rank-ordered lane has its global strings resolved here,
   * because expansion happens outside this method and cannot do it.
   * </p>
   *
   * <p>
   * <b>A page can go away at every step.</b> The page a reference still points to may have been
   * closed or orphaned by eviction. {@link KeyValueLeafPage#tryAcquireGuard}
   * decides that atomically; a page it refuses is unhooked from the reference, and the page is taken
   * from the buffer manager, which loads it again when it must. So a page that disappears costs a
   * second look and never reads as an absent node.
   * </p>
   *
   * <p>
   * For a reader without a transaction-intent log only: this lookup does not ask the log.
   * </p>
   *
   * <p>
   * This reader's own guard is given up only after the new page is held. A lookup that finds no page
   * or throws leaves the caller without a guard.
   * </p>
   *
   * @param nodeKey the key of a document node; not negative
   * @return the page, guarded once for the caller, or {@code null} if the revision has no such page
   */
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The failure
  // is rethrown.
  @SuppressWarnings("java:S1181")
  public @Nullable KeyValueLeafPage acquireDocumentPage(final long nodeKey) {
    // A writer copies pages whole and must not meet one that is expanded in part; its cursor resolves
    // pages through the writer and never comes here.
    assert trxIntentLog == null : "the document page of a write transaction is resolved by its writer";
    assertNotClosed();
    checkArgument(nodeKey >= 0, "nodeKey must not be negative!");
    final long recordPageKey = nodeKey >> Constants.NDP_NODE_COUNT_EXPONENT;

    // The page this reader resolved last: a cursor comes back to it after a record read.
    final RecordPage mostRecent = mostRecentDocumentPage;
    PageReference reference = null;
    KeyValueLeafPage page = null;
    if (mostRecent != null && mostRecent.page != null && mostRecent.recordPageKey == recordPageKey
        && mostRecent.page.tryAcquireGuard()) {
      reference = mostRecent.pageReference;
      page = mostRecent.page;
    }

    if (page == null) {
      // Most often all indirect pages are in memory, and then the way needs no request of its own.
      reference = documentPageReferenceInMemory(recordPageKey);
      if (reference == null) {
        reference = keyedTrieReader.getReferenceToLeafOfSubtree(this, uberPage,
            rootPage.getIndirectDocumentIndexPageReference(), recordPageKey, -1, IndexType.DOCUMENT, rootPage);
        if (reference == null) {
          return null;
        }
      }
      page = acquireOrLoadDocumentPage(reference, recordPageKey);
      if (page == null) {
        return null;
      }
    }

    // From here on the caller's guard is held and has to be given back if anything fails.
    try {
      if (page.needsGlobalStringResolution()) {
        // The walk reads other pages through this reader and moves its guard to them. The page
        // itself stays held by the guard taken above.
        resolveGlobalStringsUnguarded(page);
      }
      setMostRecentPage(IndexType.DOCUMENT, -1, recordPageKey, revisionNumber, reference, page);
      closeCurrentPageGuard();
    } catch (final RuntimeException | Error failure) {
      PageGuard.release(page);
      throw failure;
    }
    return page;
  }

  /**
   * The page a reference points to, guarded once for the caller, or {@code null} if there is none. A
   * page that gives a guard has its frame: only {@code close()} takes the frame away, and it refuses
   * later guards first.
   */
  private @Nullable KeyValueLeafPage acquireOrLoadDocumentPage(final PageReference reference,
      final long recordPageKey) {
    final KeyValueLeafPage hooked = (KeyValueLeafPage) reference.getPage();
    if (hooked != null) {
      // Atomic against close(), which is the only thing that takes the frame away: a page that lets
      // itself be guarded has one. A check before or after the acquire would race the close.
      if (hooked.tryAcquireGuard()) {
        return hooked;
      }
      // Only the instance that was refused: another thread may have hooked a live one in meanwhile.
      reference.clearPageIfSame(hooked);
    }
    // Before the load, see loadRecordPage: a combine decodes strings under the page's load lock.
    ensureFsstSymbolTablesLoaded();
    return loadAndGuardRecordPage(reference, recordPageKey, IndexType.DOCUMENT, true);
  }

  /**
   * Method to check if an {@link DataRecord} is deleted.
   *
   * @param toCheck node to check
   * @return the {@code node} if it is valid, {@code null} otherwise
   */
  <V extends DataRecord> V checkItemIfDeleted(final @Nullable V toCheck) {
    if (toCheck instanceof DeletedNode) {
      return null;
    }

    return toCheck;
  }

  @Override
  public String getName(final int nameKey, final NodeKind nodeKind) {
    assertNotClosed();
    final Names names = alreadyBuiltNames(nodeKind);
    if (names != null) {
      return names.getName(nameKey);
    }
    return namePage().getName(nameKey, nodeKind, this);
  }

  @Override
  public byte[] getRawName(final int nameKey, final NodeKind nodeKind) {
    assertNotClosed();
    final Names names = alreadyBuiltNames(nodeKind);
    if (names != null) {
      return names.getRawName(nameKey);
    }
    return namePage().getRawName(nameKey, nodeKind, this);
  }

  @Override
  public long getNameHash(final int nameKey, final NodeKind nodeKind) {
    assertNotClosed();
    final int dictionary = NamePage.dictionaryOffset(nodeKind);
    if (trxIntentLog != null || dictionary < 0) {
      return namePage().getNameHash(nameKey, nodeKind, this);
    }
    long[] known = nameHashes;
    if (known == null) {
      known = new long[NamePage.DICTIONARIES * NameHash.PLACES * 2];
      nameHashes = known;
    }
    final int place = (dictionary * NameHash.PLACES + NameHash.place(nameKey)) * 2;
    final long present = NAME_HASH_PRESENT | Integer.toUnsignedLong(nameKey);
    if (known[place] == present) {
      return known[place + 1];
    }
    final Names names = alreadyBuiltNames(nodeKind);
    final long hash = names != null
        ? names.getNameHash(nameKey)
        : namePage().getNameHash(nameKey, nodeKind, this);
    known[place] = present;
    known[place + 1] = hash;
    return hash;
  }

  /**
   * This revision's name dictionary for {@code nodeKind}, but ONLY if reaching it costs nothing —
   * otherwise {@code null}, and the caller resolves it the long way through {@link #namePage()}.
   *
   * <p>
   * Index roots use revision-scoped page-cache keys. This dictionary shortcut additionally avoids
   * loading the metadata page on a warm dictionary hit. Without either cache,
   * {@code NamePage.jsonObjectKeys} starts null in every transaction, and the first name a serializer
   * emits pays for the page underneath it.
   *
   * <p>
   * The dictionary itself has no such problem: {@code NamesCache} is keyed by
   * {@code (database, resource, REVISION, offset)} and holds an immutable copy. The dictionary is
   * safe to reach directly, and the page is only needed to build it — on a miss, or for a writer.
   *
   * <p>
   * Write transactions always take the long way. A writer's uncommitted names live in its
   * transaction-intent log, not in a committed revision's dictionary, and {@code NamePage.getNames}
   * already refuses the shared cache for exactly that reason.
   *
   * <p>
   * The per-reader memo makes this one cache probe per dictionary per transaction rather than one per
   * name: it also keeps a {@code NamesCacheKey} from being allocated on a path the serializer walks
   * once per named node.
   *
   * @param nodeKind the kind whose names are wanted
   * @return the dictionary, or {@code null} if it must be built through the name page
   */
  private @Nullable Names alreadyBuiltNames(final NodeKind nodeKind) {
    if (trxIntentLog != null) {
      return null;
    }
    final int offset = NamePage.dictionaryOffset(nodeKind);
    // NO_DICTIONARY, or an offset this array was not sized for: the name page stays the authority.
    // getName in particular answers ARRAY and OBJECT with synthetic literals and no dictionary at
    // all, and the path summary asks it for exactly those.
    if (offset < 0 || offset >= NamePage.DICTIONARIES) {
      return null;
    }
    final Names memo = namesByOffset == null
        ? null
        : namesByOffset[offset];
    if (memo != null) {
      return memo;
    }
    final Names cached =
        resourceBufferManager.getNamesCache().get(new NamesCacheKey(databaseId, resourceId, revisionNumber, offset));
    if (cached != null) {
      if (namesByOffset == null) {
        namesByOffset = new Names[NamePage.DICTIONARIES];
      }
      namesByOffset[offset] = cached;
    }
    return cached;
  }

  @Override
  public ShapeTable shapes() {
    ShapeTable table = shapes;
    if (table == null) {
      assertNotClosed();
      table = shapes(rootPage);
      shapes = table;
    }
    return table;
  }

  /**
   * Read the shapes of the pages from here on instead of from the revision that this reader is bound
   * to: a writer reads back pages that name shapes which it has just added.
   *
   * @param source gives the shapes of the page with a key
   */
  void readShapesFrom(final LongFunction<ShapeTable> source) {
    shapesOfPages = source;
  }

  private ShapeTable shapesOfPage(final PageReference reference) {
    final LongFunction<ShapeTable> source = shapesOfPages;
    return source == null
        ? shapes()
        : source.apply(reference.getKey());
  }

  /** Read a page, or take it if it is the one that {@link #getRecordPageRegionsOnly} has read already. */
  private KeyValueLeafPage readOrTakeRows(final PageReference reference) {
    if (rowsInHand != null && keyOfRowsInHand == reference.getKey()) {
      final KeyValueLeafPage rows = takeRowsInHand();
      if (rows != null) {
        return rows;
      }
    }
    return readRecordPage(reference);
  }

  /** A session may close this reader on another thread: one exchange decides who has the page. */
  private @Nullable KeyValueLeafPage takeRowsInHand() {
    return rowsInHand == null
        ? null
        : (KeyValueLeafPage) ROWS_IN_HAND_VH.getAndSet(this, (KeyValueLeafPage) null);
  }

  /** Give back a page of rows that nobody came for. */
  private void dropRowsInHand() {
    final KeyValueLeafPage rows = (KeyValueLeafPage) ROWS_IN_HAND_VH.getAndSet(this, (KeyValueLeafPage) null);
    if (rows != null) {
      rows.close();
    }
  }

  private @Nullable RegionsOnlyPage readRegionsOrKeepRows(final PageReference reference, final int regionKindMask,
      final int regionDeferMask) {
    if (rowsInHand != null) {
      dropRowsInHand();
    }
    keyOfRowsInHand = reference.getKey();
    if (keepRows == null) {
      keepRows = this::takeInHand;
    }
    try {
      return pageReader.readRegionsOnly(reference, resourceConfig, regionKindMask, regionDeferMask, keepRows);
    } catch (final RuntimeException failure) {
      throw UnreadablePage.named(resourceConfig, reference.getKey(), failure);
    }
  }

  /**
   * A record page as a reader needs it. One that is stored as rows is checked and opened with the shapes
   * of this revision (FMT-272, rule 3) before a cache or another thread sees it; if it is damaged it is
   * closed, and the error leaves this method.
   */
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The failure
  // is rethrown.
  @SuppressWarnings("java:S1181")
  private @Nullable KeyValueLeafPage opened(final @Nullable Page page, final PageReference reference) {
    final KeyValueLeafPage recordPage = (KeyValueLeafPage) page;
    if (recordPage != null && recordPage.needsShapes()) {
      final ShapeTable table;
      try {
        table = shapesOfPage(reference);
      } catch (final RuntimeException | Error failure) {
        recordPage.close();
        throw failure;
      }
      try {
        recordPage.openRows(table);
      } catch (final RuntimeException damaged) {
        throw UnreadablePage.named(resourceConfig, reference.getKey(), damaged);
      }
    }
    return recordPage;
  }

  /** The shape table that a revision root names. */
  ShapeTable shapes(final RevisionRootPage root) {
    return shapes(resourceShapes(), root);
  }

  private ShapeTable shapes(final ResourceShapes tables, final RevisionRootPage root) {
    return tables.table(root.getShapeTableReference(), pageReader, resourceConfig);
  }

  private ResourceShapes resourceShapes() {
    return resourceSession == null
        ? new ResourceShapes()
        : resourceSession.getShapes();
  }

  /** What the writers of the resource have learned about the form of its document pages. */
  DocumentPageForms.Guess guessOfForms() {
    return resourceShapes().guess();
  }

  /** Adds shapes to the table that a revision root names. */
  ShapeAppender shapeAppender(final RevisionRootPage root) {
    final ResourceShapes tables = resourceShapes();
    return tables.appender(root.getShapeTableReference(), shapes(tables, root));
  }

  /**
   * Get revision root page belonging to revision key.
   *
   * @param revisionKey key of revision to find revision root page for
   * @return revision root page of this revision key
   * @throws SirixIOException if something odd happens within the creation process
   */
  @Override
  public RevisionRootPage loadRevRoot(final int revisionKey) {
    // Pipelined async commit: revision N's root exists canonically in memory after phase 1 but
    // is neither published (lastCommittedUberPage) nor recorded in the revisions file until the
    // background hardening completes. Only writer readers with intent logs may use the pending
    // slot; ordinary readers, including callback views, must resolve a durable root.
    final RevisionRootPage pendingRevisionRoot = trxIntentLog == null
        ? null
        : resourceSession.getPendingRevisionRoot(revisionKey);
    if (pendingRevisionRoot != null) {
      return pendingRevisionRoot;
    }
    if (resourceSession != null) {
      resourceSession.assertAccess(revisionKey);
    } else {
      checkArgument(revisionKey >= 0 && revisionKey <= uberPage.getRevisionNumber(),
          "Revision is outside the tool view");
    }
    if (trxIntentLog == null) {
      return loadCommittedRoot(revisionKey);
    } else {
      if (revisionKey == 0 && uberPage.getRevisionRootReference() != null) {
        final var revisionRootPageReference = uberPage.getRevisionRootReference();
        final var pageContainer = trxIntentLog.get(revisionRootPageReference);
        assert pageContainer != null;
        return (RevisionRootPage) pageContainer.getModified();
      }
      return readRevisionRootPage(revisionKey);
    }
  }

  private RevisionRootPage readRevisionRootPage(final int revision) {
    try {
      return pageReader.readRevisionRootPage(revision, resourceConfig);
    } catch (final RuntimeException failure) {
      final long offset;
      try {
        offset = pageReader.getRevisionFileData(revision).offset();
      } catch (final RuntimeException noSuchRecord) {
        throw failure; // the record of the revision is at fault, not a page
      }
      throw UnreadablePage.named(resourceConfig, offset, failure);
    }
  }

  private RevisionRootPage loadCommittedRoot(final int revision) {
    final Cache<RevisionRootPageCacheKey, RevisionRootPage> cache = resourceBufferManager.getRevisionRootPageCache();
    final var cacheKey = new RevisionRootPageCacheKey(databaseId, resourceId, revision);
    return cache.get(cacheKey, (_, _) -> readRevisionRootPage(revision));
  }

  @Override
  public NamePage getNamePage(final RevisionRootPage revisionRoot) {
    assertNotClosed();
    return (NamePage) getIndexRootPage(revisionRoot, revisionRoot.getNamePageReference());
  }

  /**
   * This revision's {@link NamePage}, loaded on first use. {@code RevisionRootPageReader.getNamePage}
   * delegates straight back to {@link #getNamePage(RevisionRootPage)}, so resolving it here is
   * exactly what the constructor used to do eagerly — just deferred to the first caller that actually
   * needs a name.
   *
   * @return the name page of this reader's revision
   */
  private NamePage namePage() {
    NamePage page = namePage;
    if (page == null) {
      page = getNamePage(rootPage);
      namePage = page;
    }
    return page;
  }

  @Override
  public PathSummaryPage getPathSummaryPage(final RevisionRootPage revisionRoot) {
    assertNotClosed();
    return (PathSummaryPage) getIndexRootPage(revisionRoot, revisionRoot.getPathSummaryPageReference());
  }

  @Override
  public PathPage getPathPage(final RevisionRootPage revisionRoot) {
    assertNotClosed();
    return (PathPage) getIndexRootPage(revisionRoot, revisionRoot.getPathPageReference());
  }

  @Override
  public CASPage getCASPage(final RevisionRootPage revisionRoot) {
    assertNotClosed();
    return (CASPage) getIndexRootPage(revisionRoot, revisionRoot.getCASPageReference());
  }

  @Override
  public DeweyIDPage getDeweyIDPage(final RevisionRootPage revisionRoot) {
    assertNotClosed();
    return (DeweyIDPage) getIndexRootPage(revisionRoot, revisionRoot.getDeweyIdPageReference());
  }

  @Override
  public VectorPage getVectorPage(final RevisionRootPage revisionRoot) {
    assertNotClosed();
    return (VectorPage) getIndexRootPage(revisionRoot, revisionRoot.getVectorPageReference());
  }

  @Override
  public @Nullable ValuePage getValuePage(final RevisionRootPage revisionRoot) {
    assertNotClosed();
    final PageReference reference = revisionRoot.getValuePageReference();
    if (reference == null) {
      return null;
    }
    final boolean stored =
        reference.getLogKey() == Constants.NULL_ID_INT && reference.getKey() != Constants.NULL_ID_LONG;
    return (ValuePage) (stored && databaseId != 0
        ? getStoredPage(revisionRoot, reference, SAME_FOR_EVERY_REVISION)
        : getPage(reference));
  }

  @Override
  public ProjectionIndexPage getProjectionIndexPage(final RevisionRootPage revisionRoot) {
    assertNotClosed();
    final PageReference ref = revisionRoot.getProjectionIndexPageReference();
    // Lazily seed a new page when the reference has neither an in-memory nor a durable target.
    if (ref.getPage() == null && ref.getKey() == Constants.NULL_ID_LONG && ref.getLogKey() == Constants.NULL_ID_INT) {
      final ProjectionIndexPage fresh = new ProjectionIndexPage();
      ref.setPage(fresh);
      return fresh;
    }
    return (ProjectionIndexPage) getIndexRootPage(revisionRoot, ref);
  }

  @Override
  public ValidTimeIndexPage getValidTimeIndexPage(final RevisionRootPage revisionRoot) {
    assertNotClosed();
    final PageReference ref = revisionRoot.getValidTimeIndexPageReference();
    // Lazily seed a new page when the reference has neither an in-memory nor a durable target.
    if (ref.getPage() == null && ref.getKey() == Constants.NULL_ID_LONG && ref.getLogKey() == Constants.NULL_ID_INT) {
      final ValidTimeIndexPage fresh = new ValidTimeIndexPage();
      ref.setPage(fresh);
      return fresh;
    }
    return (ValidTimeIndexPage) getIndexRootPage(revisionRoot, ref);
  }

  @Override
  public TemporalAggregateIndexPage getTemporalAggregateIndexPage(final RevisionRootPage revisionRoot) {
    assertNotClosed();
    final PageReference ref = revisionRoot.getTemporalAggregateIndexPageReference();
    // Lazily seed a new page when the reference has neither an in-memory nor a durable target.
    if (ref.getPage() == null && ref.getKey() == Constants.NULL_ID_LONG && ref.getLogKey() == Constants.NULL_ID_INT) {
      final TemporalAggregateIndexPage fresh = new TemporalAggregateIndexPage();
      ref.setPage(fresh);
      return fresh;
    }
    return (TemporalAggregateIndexPage) getIndexRootPage(revisionRoot, ref);
  }

  @Override
  public ChangeLogIndexPage getChangeLogIndexPage(final RevisionRootPage revisionRoot) {
    assertNotClosed();
    final PageReference ref = revisionRoot.getChangeLogIndexPageReference();
    // Lazily seed a new page when the reference has neither an in-memory nor a durable target.
    if (ref.getPage() == null && ref.getKey() == Constants.NULL_ID_LONG && ref.getLogKey() == Constants.NULL_ID_INT) {
      final ChangeLogIndexPage fresh = new ChangeLogIndexPage();
      ref.setPage(fresh);
      return fresh;
    }
    return (ChangeLogIndexPage) getIndexRootPage(revisionRoot, ref);
  }

  @Override
  public BufferManager getBufferManager() {
    return resourceBufferManager;
  }

  /**
   * Set the page if it is not set already.
   *
   * @param reference page reference
   * @throws SirixIOException if an I/O error occurs
   */
  private Page getPage(final PageReference reference) {
    var page = loadPage(reference);
    reference.setPage(page);
    return page;
  }

  /** Committed index metadata is isolated by revision; TIL-backed reads never enter this cache. */
  private Page getIndexRootPage(final RevisionRootPage revisionRoot, final PageReference reference) {
    if (trxIntentLog != null || reference.getKey() == Constants.NULL_ID_LONG || databaseId == 0) {
      return getPage(reference);
    }
    return getStoredPage(revisionRoot, reference, revisionRoot.getRevision());
  }

  /** A stored container page, by a detached key with the revision that the cached page belongs to. */
  private Page getStoredPage(final RevisionRootPage revisionRoot, final PageReference reference,
      final int cacheRevision) {
    final Page swizzled = reference.getPage();
    if (swizzled != null) {
      return swizzled;
    }
    final PageReference cacheKey = reference.revisionCacheKey(cacheRevision);
    if (resourceBufferManager.getPageCache().get(cacheKey) == null) {
      readWithNeighbours(revisionRoot, reference);
    }
    final Page page = resourceBufferManager.getPageCache().get(cacheKey, (_, _) -> readPage(reference));
    reference.setPage(page);
    return page;
  }

  /** FMT-277: pages under one revision root that lie at most so far from each other come with one read. */
  private static final long NEIGHBOUR_BYTES = 4096;

  static boolean areNeighbours(final PageReference one, final PageReference other) {
    return Math.abs(one.getKey() - other.getKey()) <= NEIGHBOUR_BYTES;
  }

  /**
   * Put a page under a revision root into memory together with those of its group that its commit wrote
   * next to it (FMT-277): path summary and names, or values and shapes, each with the uppermost inner
   * page of the document tree. Nothing happens if there is no such page, or if one cannot be read.
   */
  private void readWithNeighbours(final RevisionRootPage root, final PageReference wanted) {
    final PageReference summary = root.getPathSummaryPageReference();
    final PageReference names = root.getNamePageReference();
    final PageReference values = root.getValuePageReference();
    if (trxIntentLog != null || databaseId == 0 || pageReader.returnsSharedPages()
        || wanted != summary && wanted != names && wanted != values) {
      return;
    }
    final boolean ofValues = wanted == values;
    final PageReference shapes = ofValues
        ? root.getShapeTableReference()
        : null;
    // Without inner pages this reference names a document page, which the record page caches own.
    final PageReference documents = root.getCurrentMaxLevelOfDocumentIndexIndirectPages() == 0
        ? null
        : root.getIndirectDocumentIndexPageReference();
    final PageReference[] group = {wanted, documents, ofValues
        ? shapes
        : wanted == names
            ? summary
            : names};
    int size = 0;
    for (final PageReference candidate : group) {
      if (candidate == wanted || candidate != null && candidate.getKey() != Constants.NULL_ID_LONG
          && candidate.getPage() == null && areNeighbours(candidate, wanted)
          && (candidate == shapes
              ? !resourceShapes().has(candidate)
              : resourceBufferManager.getPageCache().get(cacheKeyUnder(root, candidate)) == null)) {
        group[size++] = candidate;
      }
    }
    if (size < 2) {
      return;
    }
    final PageReference[] batch = Arrays.copyOf(group, size);
    final Page[] pages;
    try {
      pages = pageReader.read(batch, resourceConfig);
    } catch (final RuntimeException reportedByTheReadThatNeedsThePage) {
      return;
    }
    if (pages == null) {
      return; // a partial implementation of the storage
    }
    for (int i = 0; i < size; i++) {
      final Page page = pages[i];
      if (batch[i] == shapes) {
        keepShapes(shapes, page);
      } else {
        resourceBufferManager.getPageCache().get(cacheKeyUnder(root, batch[i]), (_, _) -> page);
      }
    }
  }

  private void keepShapes(final PageReference head, final Page page) {
    try {
      if (page instanceof final ShapeTablePage newest) {
        resourceShapes().read(head, newest, pageReader, resourceConfig);
      }
    } catch (final RuntimeException reportedByTheReadThatNeedsTheTable) {
      // An older page of the table is damaged. Names and texts do not need it.
    }
  }

  @Override
  public void readPathSummaryWithNames() {
    if (trxIntentLog != null || databaseId == 0 || pageReader.returnsSharedPages()
        || resourceBufferManager.getRecordPageCache() instanceof EmptyCache<?, ?>) {
      return;
    }
    try {
      final PageReference summary = getLeafPageReference(0, 0, IndexType.PATH_SUMMARY);
      if (summary == null || !isRecordPageMissing(summary)) {
        return;
      }
      final NamePage names = getNamePage(rootPage);
      final List<PageReference> leaves = new ArrayList<>(1 + NamePage.DICTIONARIES);
      leaves.add(summary);
      for (int dictionary = 0; dictionary < NamePage.DICTIONARIES; dictionary++) {
        final PageReference leaf = names.hasNames(dictionary)
            ? getLeafPageReference(0, dictionary, IndexType.NAME)
            : null;
        if (leaf != null && areNeighbours(leaf, summary) && isRecordPageMissing(leaf)) {
          leaves.add(leaf);
        }
      }
      if (leaves.size() > 1) {
        readRecordPagesTogether(leaves);
      }
    } catch (final RuntimeException reportedByTheReadThatNeedsThePage) {
      // Every page that was read has an owner or is closed.
    }
  }

  private boolean isRecordPageMissing(final PageReference reference) {
    if (reference.getKey() == Constants.NULL_ID_LONG || reference.getPage() != null) {
      return false;
    }
    final PageReference lookup =
        LOOKUP_REF.get().setKey(reference.getKey()).setDatabaseId(databaseId).setResourceId(resourceId);
    return isMissing(resourceBufferManager.getRecordPageCache(), lookup)
        && isMissing(resourceBufferManager.getRecordPageFragmentCache(), lookup);
  }

  private static boolean isMissing(final Cache<PageReference, KeyValueLeafPage> cache, final PageReference lookup) {
    final KeyValueLeafPage cached = cache.getAndGuard(lookup);
    if (cached == null) {
      return true;
    }
    cached.releaseGuard();
    return false;
  }

  /** Put record pages into the caches where a load looks for them, and then their older fragments. */
  private void readRecordPagesTogether(final List<PageReference> leaves) {
    final List<PageReference> newest = new ArrayList<>(leaves.size());
    final List<PageReference> older = new ArrayList<>();
    for (final PageReference leaf : leaves) {
      newest.add(new PageReference(leaf).setDatabaseId(databaseId).setResourceId(resourceId));
    }
    adoptRecordPages(newest, false, (reference, page) -> {
      if (isStoredInFragments(reference) && page.size() != Constants.NDP_NODE_COUNT) {
        addMissingFragments(reference, page.getOlderFragmentChecksums(), older);
      }
    });
    if (!older.isEmpty()) {
      adoptRecordPages(older, true, (_, _) -> {
      });
    }
  }

  private boolean isStoredInFragments(final PageReference reference) {
    return resourceConfig.versioningType != VersioningType.FULL && !reference.getPageFragments().isEmpty();
  }

  private void addMissingFragments(final PageReference reference, final long[] checksums,
      final List<PageReference> missing) {
    final List<PageFragmentKey> fragments = reference.getPageFragments();
    for (int i = 0; i < fragments.size(); i++) {
      final PageFragmentKey fragment = fragments.get(i);
      if (isMissing(resourceBufferManager.getRecordPageFragmentCache(),
          LOOKUP_REF.get().setKey(fragment.key()).setDatabaseId(databaseId).setResourceId(resourceId))) {
        missing.add(new PageReference().setToFragment(fragment, checksums[i])
                                       .setDatabaseId(databaseId)
                                       .setResourceId(resourceId));
      }
    }
  }

  /**
   * Read pages with one request and hand each to its cache: a page that is stored whole to the one of
   * complete pages, a fragment to the other.
   *
   * @param areOlder whether these are older fragments, whose references do not show it
   * @param each called with every page while it is guarded
   */
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The failure
  // is rethrown.
  @SuppressWarnings("java:S1181")
  private void adoptRecordPages(final List<PageReference> references, final boolean areOlder,
      final BiConsumer<PageReference, KeyValueLeafPage> each) {
    final PageReference[] batch = references.toArray(new PageReference[0]);
    final Page[] loaded = readDurableBatch(batch);
    int owned = 0;
    try {
      while (owned < batch.length) {
        final PageReference reference = batch[owned];
        if (!(loaded[owned] instanceof final KeyValueLeafPage page)) {
          throw foreignKind(reference, loaded[owned], "a record page");
        }
        final Cache<PageReference, KeyValueLeafPage> cache =
            areOlder || isStoredInFragments(reference)
                ? resourceBufferManager.getRecordPageFragmentCache()
                : resourceBufferManager.getRecordPageCache();
        final KeyValueLeafPage cached = cache.getOrLoadAndGuard(reference, _ -> page);
        owned++;
        try {
          if (cached != page) {
            page.close(); // another reader was faster
          }
          each.accept(reference, cached);
        } finally {
          cached.releaseGuard();
        }
      }
    } catch (final RuntimeException | Error failure) {
      closeUnhandedPages(loaded, owned, batch.length, failure);
      throw failure;
    }
  }

  /** The key under which the page cache has a page that a committed revision root names. */
  private static PageReference cacheKeyUnder(final RevisionRootPage root, final PageReference reference) {
    if (reference == root.getIndirectDocumentIndexPageReference()) {
      return reference;
    }
    return reference.revisionCacheKey(reference == root.getValuePageReference()
        ? SAME_FOR_EVERY_REVISION
        : root.getRevision());
  }

  @Override
  public UberPage getUberPage() {
    assertNotClosed();
    return uberPage;
  }

  public record PageReferenceToPage(PageReference reference, Page page) {
  }

  /**
   * Prefetch a page into the cache without blocking on the result.
   * <p>
   * This method loads the specified page into the buffer cache so that subsequent accesses to nodes
   * on that page will be cache hits.
   * <p>
   * Called by prefetching axes (e.g., PrefetchingDescendantAxis) to asynchronously load pages that
   * will be needed soon.
   *
   * @param recordPageKey the page key to prefetch
   * @param indexType the index type (typically DOCUMENT)
   */
  @Override
  public PageReferenceToPage getRecordPage(IndexLogKey indexLogKey) {
    return getRecordPage(indexLogKey, false);
  }

  /**
   * Fetch the page holding a record page key, saying whether the caller wants one record or all of
   * them.
   *
   * <p>
   * <b>The one policy decision behind chunk-lazy loading.</b> A point lookup opens a page to answer
   * for a single slot; on a chunk-framed body the reader can stop after the page's metadata and
   * expand only the chunk that slot lives in, which is most of a millisecond it does not spend. A
   * scan reads every slot, so laziness would buy it nothing and cost it a gate per record — hence the
   * default on the one-argument form above, which is what every scan operator calls.
   *
   * <p>
   * The request is honoured only where it is safe and worth it: a single-fragment page (per the
   * plan's A6 — an N-fragment chain is combined, and combine consumes whole pages), loaded by a READ
   * transaction. Anything else is served eagerly and counted as such.
   *
   * <p>
   * <b>Why a write transaction never asks.</b> It reads a record in order to change it, and changing
   * it copies the whole page: the writer's copy-on-write asks {@code getPageFragments} for the very
   * page its own {@code moveTo} just put in the cache, and hands it to a combine that reads every
   * slot. Laziness there buys a single record's decode and pays for the whole page twice over. This
   * is not a hypothetical — the versioned sweep's FULL-versioning arm tripped the combine's
   * assert-not-lazy guard on exactly that path before the intent-log test was added here.
   *
   * @param pointLookup whether this load is resolving one record key rather than feeding a scan
   */
  PageReferenceToPage getRecordPage(final IndexLogKey indexLogKey, final boolean pointLookup) {
    final PageReferenceToPage referenceToPage = loadRecordPage(indexLogKey, pointLookup);
    // THE trie-lane resolution site, and the only one. Three properties put it here and nowhere
    // else:
    //
    // * It is BEFORE the first chunk attaches. getRecordPage hands back a page; expansion happens
    // later, in ensureChunkFor/getSlot. Nothing between the two can expand.
    // * It is OUTSIDE every page load. The FSST precedent cannot host this work for exactly
    // that reason -- resolveFsstSymbolTables runs INSIDE getOrLoadAndGuard's loader, under the
    // key's load lock, where walking a trie would take a second load lock of the same cache.
    // FSST escapes by pre-loading every table; an 18M-entry dictionary cannot be pre-loaded.
    // * It is the funnel for every route that GOES THROUGH THE CACHES. It is not literally every
    // route: readRecordPageFromExactReference -> readDetachedRecord surfaces a page and calls
    // ensureChunkFor without passing here, and the most-recently-read fast paths above return
    // pages this hook has already seen but a future one might not.
    //
    // That last point is why the injector's refusal must stay a THROW and must never become a null
    // return or a degrade. The refusal is what turns a missed route from a page with silently absent
    // values into a loud failure naming the page -- it is the safety net under this hook's coverage,
    // not merely a guard against corrupt input. Anyone softening it removes the net.
    //
    // The predicate is two field reads on a page that does not use the lane, which is every page of
    // every resource that has no rank-ordered dictionary.
    if (referenceToPage != null && referenceToPage.page instanceof KeyValueLeafPage leaf
        && leaf.needsGlobalStringResolution()) {
      resolveGlobalStrings(leaf);
    }
    return referenceToPage;
  }

  private PageReferenceToPage loadRecordPage(final IndexLogKey indexLogKey, final boolean pointLookup) {
    assertNotClosed();
    checkArgument(indexLogKey.getRecordPageKey() >= 0, "recordPageKey must not be negative!");
    validateKeyedTrieRoute(this, indexLogKey.getIndexType(), indexLogKey.getIndexNumber());
    // Laziness has two clauses of different standing. "trxIntentLog == null" is a CORRECTNESS rule
    // (a writer's copy-on-write hands the page to a combine that reads every slot; see the javadoc
    // above). "pointLookup" is a PERFORMANCE heuristic -- a scan reads every slot, so laziness buys
    // it nothing and costs a gate per record. A resource whose DOCUMENT pages use the trie lane
    // overrides the heuristic: such a page can only be expanded after the global-string resolution
    // in getRecordPage(IndexLogKey, boolean), i.e. lazily -- an eager expansion trips
    // PageKind.refuseGlobalTagsOnEagerPath -- and a scan that gets a lazy page expands it itself
    // (PageScanIterator calls ensureAllChunks), so the one-chunk gate is paid once per page.
    // A lane resource's DOCUMENT pages are lazy on EVERY route, a write transaction's included.
    //
    // The comment above called "trxIntentLog == null" a correctness rule, citing the combine that
    // reads every slot. The assertion it points at says otherwise in its own javadoc: noFragmentIsLazy
    // is "not a gate -- combine reaches the heap only through accessors that expand for themselves,
    // so a lazy fragment here would produce the right answer. It would just produce it the expensive
    // way". It guards a PERFORMANCE promise, not correctness, and the two comments disagreed.
    //
    // For a lane resource the eager path is not slower, it is IMPOSSIBLE: expanding a converted page
    // eagerly trips PageKind.refuseGlobalTagsOnEagerPath, so a write transaction could not read one
    // at all. Measured before this line existed: a write transaction reached 1,024 of 20,000 records
    // -- exactly one page -- and moveTo reported "not found" for the rest, which is why incremental
    // maintenance failed with "inconsistent persistent units" far from its cause.
    //
    // The performance the assertion protects is preserved in practice: the lane requires
    // targetChunkBytes=16384, at which a record page is essentially ONE chunk, so "one chunk at a
    // time" is one chunk. Measured with -ea and a combine counter: every combine on a lane resource
    // saw lazy=0 fragments, because the read path materializes before the combine reaches them.
    final boolean lazyEligible = (indexLogKey.getIndexType() == IndexType.DOCUMENT && documentPagesUseTheTrieLane())
        || (trxIntentLog == null && pointLookup);

    // Symbol tables must be in hand BEFORE the page load below runs: a document page's fragments
    // are combined inside the loader, under that key's load lock, combining decodes FSST strings,
    // and fetching a table walks the NAME trie through the same cache — a second load lock of it,
    // on whichever stripe the NAME key's hash falls, taken while the first is held. Only document
    // pages carry string slots, and the NAME-trie reads this triggers re-enter here with indexType
    // NAME, so the guard cannot recurse.
    if (indexLogKey.getIndexType() == IndexType.DOCUMENT) {
      ensureFsstSymbolTablesLoaded();
    }

    // First: Check cached pages.
    if (indexLogKey.getIndexType() == IndexType.PATH_SUMMARY && isMostRecentlyReadPathSummaryPage(indexLogKey)) {
      var page = pathSummaryRecordPage.page;

      // tryAcquireGuard is synchronized — atomically checks CLOSED_BIT +
      // ORPHANED_BIT and increments guardCount. Split acquireGuard +
      // isClosed races with close() under severe-pressure eviction. A page
      // that gives a guard has its records, see acquireOrLoadDocumentPage.
      closeCurrentPageGuard();
      if (page.tryAcquireGuard()) {
        holdPageGuard(page);
        return new PageReferenceToPage(pathSummaryRecordPage.pageReference, page);
      }
      pathSummaryRecordPage = null;
    }

    // Check the most recent page for this type/index
    var cachedPage = getMostRecentPage(indexLogKey.getIndexType(), indexLogKey.getIndexNumber(),
        indexLogKey.getRecordPageKey(), indexLogKey.getRevisionNumber());
    if (cachedPage != null) {
      var page = cachedPage.page;

      // Same page as the guard we already hold: the overwhelmingly common case in a sequential
      // scan, where consecutive records live on the page just read. Releasing the guard only to
      // immediately re-acquire it costs two atomics PER RECORD, and leaves a window in which the
      // sweeper could take the page away between the two. Reuse the guard we are already holding
      // instead.
      if (guardedPage == page && page.isReadable()) {
        return new PageReferenceToPage(cachedPage.pageReference, page);
      }

      closeCurrentPageGuard();
      if (page.tryAcquireGuard()) {
        holdPageGuard(page);
        return new PageReferenceToPage(cachedPage.pageReference, page);
      }
      // The refused page stays remembered until the page found below takes its place. It is refused
      // again if none is found.
    }

    // Second: Traverse trie.
    final var pageReferenceToRecordPage = getLeafPageReference(indexLogKey.getRecordPageKey(),
        indexLogKey.getIndexNumber(), requireNonNull(indexLogKey.getIndexType()));

    if (pageReferenceToRecordPage == null) {
      return null;
    }

    // Third: Try to get in-memory instance.
    var page = getInMemoryPageInstance(indexLogKey, pageReferenceToRecordPage);
    if (page != null && !page.isClosed()) {
      assert page instanceof KeyValueLeafPage;
      setMostRecentlyReadRecordPage(indexLogKey, pageReferenceToRecordPage, (KeyValueLeafPage) page);
      return new PageReferenceToPage(pageReferenceToRecordPage, page);
    }

    // Fourth: Try to get from resource buffer manager.
    if (trxIntentLog == null || indexLogKey.getIndexType() != IndexType.PATH_SUMMARY) {
      if (DEBUG_PATH_SUMMARY && indexLogKey.getIndexType() == IndexType.PATH_SUMMARY) {
        LOGGER.debug("\n[PATH_SUMMARY-DECISION] Using normal cache (read-only trx):");
        LOGGER.debug("  - recordPageKey: {}", indexLogKey.getRecordPageKey());
        LOGGER.debug("  - revision: {}", indexLogKey.getRevisionNumber());
      }

      page = getFromBufferManager(indexLogKey, pageReferenceToRecordPage, lazyEligible);

      if (DEBUG_PATH_SUMMARY && indexLogKey.getIndexType() == IndexType.PATH_SUMMARY
          && page instanceof KeyValueLeafPage kvp) {
        LOGGER.debug("[PATH_SUMMARY-NORMAL]   -> Got page from cache: pageKey={}, revision={}", kvp.getPageKey(),
            kvp.getRevision());
      }

      // CRITICAL: Handle case where page doesn't exist (e.g., temporal queries accessing non-existent
      // revisions)
      if (page == null) {
        // Page doesn't exist for this revision/index - this can happen with temporal queries
        // Return null to signal page not found (caller should handle gracefully)
        return null;
      }

      assert page instanceof KeyValueLeafPage;
      setMostRecentlyReadRecordPage(indexLogKey, pageReferenceToRecordPage, (KeyValueLeafPage) page);
      return new PageReferenceToPage(pageReferenceToRecordPage, page);
    }

    // PATH_SUMMARY bypass for write transactions - REQUIRED due to cache key limitations
    // RecordPageCache uses PageReference (key + logKey) as cache key, which doesn't include revision.
    // Different revisions of the same page can have the same PageReference → cache returns wrong
    // revision.
    // Bypass loads directly from disk to avoid stale cached pages.
    if (DEBUG_PATH_SUMMARY) {
      LOGGER.debug("\n[PATH_SUMMARY-DECISION] Using bypass (write trx):");
      LOGGER.debug("  - recordPageKey: {}", indexLogKey.getRecordPageKey());
      LOGGER.debug("  - revision: {}", indexLogKey.getRevisionNumber());
    }

    // Bypass load for a write transaction's path summary: combined, hence eager (A6).
    if (lazyEligible) {
      ChunkedBodyConfig.recordEagerFallback();
    }
    var loadedPage =
        (KeyValueLeafPage) loadDataPageFromDurableStorageAndCombinePageFragments(pageReferenceToRecordPage);

    if (loadedPage == null) {
      return null;
    }

    // Add to cache
    if (trxIntentLog == null) {
      resourceBufferManager.getRecordPageCache().put(pageReferenceToRecordPage, loadedPage);
    }

    if (!loadedPage.acquireGuard()) {
      throw new IllegalStateException("Cannot guard page " + loadedPage.getPageKey()
          + ": page is orphaned or closed (revision " + loadedPage.getRevision() + ")");
    }
    holdPageGuard(loadedPage);

    if (indexLogKey.getIndexType() == IndexType.PATH_SUMMARY && trxIntentLog != null) {
      if (bypassLoadedPathSummaryPages == null) {
        bypassLoadedPathSummaryPages = new ArrayList<>(MIN_BYPASS_PAGE_SWEEP_SIZE);
      } else if (bypassLoadedPathSummaryPages.size() >= bypassLoadedPathSummaryPagesSweepAt) {
        dropClosedBypassLoadedPathSummaryPages();
      }
      bypassLoadedPathSummaryPages.add(loadedPage);
    }

    setMostRecentlyReadRecordPage(indexLogKey, pageReferenceToRecordPage, loadedPage);

    return new PageReferenceToPage(pageReferenceToRecordPage, loadedPage);
  }

  @Override
  public void prefetchPageSpans(final PageReference[] references, final int count) {
    if (recordPagePrefetchBatch != 0 && trxIntentLog == null) {
      pageReader.prefetch(references, count);
    }
  }

  @Override
  public int recordPagePrefetchBatch() {
    // A write transaction reads through its intent log, so prefetchRecordPages below is an
    // unconditional no-op for it — advertising the backend's batch would make callers size
    // windows and pay per-window work for warm-ups that can never happen.
    return trxIntentLog != null
        ? 0
        : recordPagePrefetchBatch;
  }

  @Override
  public void prefetchRecordPages(final long[] recordPageKeys, final int count, final IndexType indexType) {
    assertNotClosed();
    requireNonNull(recordPageKeys);
    requireNonNull(indexType);
    checkArgument(count <= recordPageKeys.length, "count %s exceeds recordPageKeys.length %s", count,
        recordPageKeys.length);
    // Capability gate first: a backend without the batching primitive must not pay the
    // per-page trie resolution and cache probes below. Write transactions read through the
    // intent log (in-memory, uncommitted) — nothing to warm there either.
    if (recordPagePrefetchBatch == 0 || count <= 0 || trxIntentLog != null) {
      return;
    }
    final var recordPageCache = resourceBufferManager.getRecordPageCache();
    final var recordPageFragmentCache = resourceBufferManager.getRecordPageFragmentCache();
    // This reader is transaction-confined (one thread), so the scratch is reused across
    // windows instead of allocating a PageReference[] per call.
    PageReference[] refs = prefetchRefsScratch;
    if (refs == null || refs.length < count) {
      refs = new PageReference[count];
      prefetchRefsScratch = refs;
    }
    int n = 0;
    for (int i = 0; i < count; i++) {
      if (recordPageKeys[i] < 0) {
        continue;
      }
      final PageReference reference = getLeafPageReference(recordPageKeys[i], 0, indexType);
      if (!worthPrefetching(reference, recordPageCache, recordPageFragmentCache)) {
        continue;
      }
      refs[n++] = reference;
    }
    if (n > 0) {
      // Best-effort for ordinary I/O failures: the warm-up is a hint, so a declined batch
      // must not fail the scan that asked for it — those pages read normally instead. Any
      // OTHER failure means the backend is reporting corrupted state (e.g. a ring it could
      // not drain, whose stale completions would be mis-attributed to later reads); that must
      // reach the caller rather than let the scan keep reading.
      try {
        pageReader.prefetch(refs, n);
      } catch (final SirixIOException e) {
        LOGGER.debug("Page prefetch declined: {}", e.getMessage());
      } finally {
        // Never let the scratch outlive the call as a GC root for the pages it named.
        Arrays.fill(refs, 0, n, null);
      }
    }
  }

  /**
   * Whether warming this reference can save a device read.
   *
   * <p>
   * Skipped are: a reference the trie does not resolve, swizzled OPEN pages (a closed swizzle is
   * stale — the sweeper evicted it and the next read goes to the device after all), combined pages
   * resident in the buffer pool, and first fragments resident in the fragment cache (versioned
   * resources serve the staged offset from there).
   */
  private static boolean worthPrefetching(final @Nullable PageReference reference,
      final Cache<PageReference, KeyValueLeafPage> recordPageCache,
      final Cache<PageReference, KeyValueLeafPage> recordPageFragmentCache) {
    if (reference == null || reference.getKey() == Constants.NULL_ID_LONG) {
      return false;
    }
    final Page swizzled = reference.getPage();
    if (swizzled != null && !swizzled.isClosed()) {
      return false;
    }
    final KeyValueLeafPage cached = recordPageCache.get(reference);
    if (cached != null && !cached.isClosed()) {
      return false;
    }
    final KeyValueLeafPage cachedFragment = recordPageFragmentCache.get(reference);
    return cachedFragment == null || cachedFragment.isClosed();
  }

  @Override
  public @Nullable RegionsOnlyPage getRecordPageRegionsOnly(final IndexLogKey indexLogKey, final int regionKindMask,
      final int regionDeferMask) {
    assertNotClosed();
    // A write transaction reads through its intent log, where pages are uncommitted and live only
    // in memory — there is no on-disk image to read columns from.
    if (trxIntentLog != null) {
      return null;
    }
    if (indexLogKey.getIndexType() != IndexType.DOCUMENT || indexLogKey.getRecordPageKey() < 0) {
      return null;
    }

    final PageReference reference =
        getLeafPageReference(indexLogKey.getRecordPageKey(), indexLogKey.getIndexNumber(), indexLogKey.getIndexType());
    if (reference == null || reference.getKey() == Constants.NULL_ID_LONG) {
      return null;
    }

    // Already materialized? Then its regions are in hand and re-reading the image would be
    // strictly more work. A returned wrapper retains the region table before snapshotting page
    // metadata, so the native payload remains valid even if the sweeper closes the page immediately
    // afterwards.
    //
    // A cached page WITHOUT a usable region table (one the writer built in memory and never
    // deserialized, or one whose regions a mutation invalidated) falls through to the disk read
    // rather than giving up: the committed image on disk carries the columns either way, and
    // silently declining here would switch the whole fast path off exactly when a resource's
    // pages happen to be resident.
    final KeyValueLeafPage cached = resourceBufferManager.getRecordPageCache().get(reference);
    if (cached != null) {
      if (cached.holdsRows()) {
        return null; // rows have no columns of their own, and the caller reads the page itself
      }
      final RegionTable regions = cached.getRegionTable();
      // Serve from the cache only when the resident table actually holds every kind that was
      // asked for. A writer-built page typically carries the number and field-name columns and
      // nothing else, so answering a string query from it returned a table with neither sketch nor
      // dictionary; the caller then re-read, landed here again, got the same table again, and gave
      // up to the record path — two lookups spent to reach the slow answer, and the sketch never
      // usable on a resident page. Falling through instead reads the committed image, which has
      // the columns.
      if (regions != null && !regions.isEmpty() && satisfies(regions, regionKindMask)) {
        final RegionsOnlyPage served = serveFromCached(cached, indexLogKey.getRecordPageKey(), regions, regionKindMask);
        if (served != null) {
          return served;
        }
      }
    }

    if (resourceConfig.versioningType != VersioningType.FULL && !reference.getPageFragments().isEmpty()) {
      // Multi-fragment page. If a RECONSTRUCTED page is resident, its merged slots hold every
      // requested column in ONE coordinate space — derive the missing kinds right here and serve.
      // This is what lets a cross-column (fused) predicate run on versioned data at all: the
      // per-fragment merge has no shared record alignment, but the reconstruction IS the
      // alignment, the same way a positional engine materializes a row group before scanning it.
      // Single-fragment pages above deliberately prefer the committed image instead; here there is
      // no image to fall through to, so deriving is strictly better than the null it replaced.
      if (cached != null) {
        // A requested string column needs the FSST symbol table resolved FIRST: the derivation
        // refuses — retryably — rather than install a column missing every still-compressed slot,
        // because a partial dictionary sketch turns "not on this page" into a wrong exact answer.
        if ((regionKindMask & (RegionTable.maskOf(RegionTable.KIND_STRING)
            | RegionTable.maskOf(RegionTable.KIND_STRING_DICT_SKETCH))) != 0) {
          ensureFsstSymbolTable(cached);
        }
        // The ensure pins the page itself only if something is actually missing; in the steady
        // state this is two volatile reads and no lock. The packaging below is guard-free either
        // way — see serveFromCached.
        cached.ensureRegionsFor(regionKindMask);
        final RegionTable derived = cached.getRegionTable();
        if (derived != null && !derived.isEmpty() && satisfies(derived, regionKindMask)) {
          final RegionsOnlyPage served =
              serveFromCached(cached, indexLogKey.getRecordPageKey(), derived, regionKindMask);
          if (served != null) {
            return served;
          }
        }
      }
      // Not resident (or underivable): hand back the fragments — one column set per commit — and
      // let the caller merge. Only the caller knows whether it can merge the column it wants; a
      // null here just means "use the records".
      return null;
    }
    final RegionsOnlyPage page = readRegionsOrKeepRows(reference, regionKindMask, regionDeferMask);
    requireChecksumsOfHead(reference, page);
    requireRequestedColumns(indexLogKey, reference, page);
    if (page != null && !page.hasCompleteColumnCoverage()) {
      page.close();
      return null;
    }
    return page;
  }

  /**
   * Package a resident page's regions as a {@link RegionsOnlyPage}, or {@code null} when the page
   * closed mid-read.
   *
   * <p>
   * One definition for both cached branches above, so the two paths cannot drift structurally — and
   * LOCK-FREE, because this is the hottest serve path and N workers re-reading one resident page must
   * not serialize on its monitor. The region payloads are backed by reference-counted native storage
   * and stay valid until the returned wrapper is closed; everything else read here is snapshotted
   * seqlock-style and validated instead of pinned. The snapshot covers the slot bitmap (a copy out of
   * POOLED slotted memory that eviction may recycle) and the FSST symbol-table id (which
   * {@code close()} clears — packaging the cleared id beside an FSST-encoded dictionary would make
   * every literal probe miss). {@code close()} sets its flag before it releases the segment or clears
   * the binding, so a clear flag read AFTER the snapshot — the full fence keeps the order — proves
   * every snapshotted read saw live data. The copy {@link KeyValueLeafPage#getSlotBitmap} returns is
   * already fresh and never null, which is why it is passed through without another defensive clone.
   */
  private static @Nullable RegionsOnlyPage serveFromCached(final KeyValueLeafPage cached, final long recordPageKey,
      final RegionTable regions, final int regionKindMask) {
    // Overflow values are absent from PAX. Returning the resident table would either miss a value
    // that matches the predicate or resurrect an older inline value during fragment merging.
    if (!cached.getReferencesMap().isEmpty()) {
      return null;
    }
    // Pin the table before touching page state. Page close publishes its CLOSED bit and releases its
    // ownership; tryRetain either wins first (keeping the arena valid through this snapshot) or
    // observes zero and sends the caller to the committed image. No stale arena can be resurrected.
    if (!regions.tryRetain()) {
      return null;
    }
    boolean transferred = false;
    try {
      final long[] slotBitmap = cached.getSlotBitmap();
      final int revision = cached.getRevision();
      final int populatedCount = cached.getCachedPopulatedCount();
      final long fsstSymbolTableId = cached.getFsstSymbolTableId();
      final boolean valueKindsRead = cached.readValueKinds(regions, regionKindMask);
      VarHandle.fullFence();
      if (cached.isClosed()) {
        return null; // mid-close: the snapshot may be of recycled memory — the fallback serves
      }
      if (valueKindsRead) {
        KeyValueLeafPage.noteValueKinds(regions);
      }
      final RegionsOnlyPage served =
          new RegionsOnlyPage(recordPageKey, revision, populatedCount, fsstSymbolTableId, regions, slotBitmap, true);
      transferred = true;
      return served;
    } finally {
      if (!transferred) {
        regions.close();
      }
    }
  }

  /**
   * Whether {@code regions} holds every kind named in {@code kindMask}.
   *
   * <p>
   * A mask bit for a kind the page genuinely does not have (no strings on the page, say) makes this
   * false and costs one image read that finds the same absence. That is the right trade: the
   * alternative is handing back a table that silently lacks what the caller asked for, which reads as
   * "this page has no such column" and is indistinguishable from the truth.
   */
  private static boolean satisfies(final RegionTable regions, final int kindMask) {
    for (int kind = 0; kind < RegionTable.KIND_COUNT; kind++) {
      if ((kindMask & (1 << kind)) == 0) {
        continue;
      }
      // An accelerator's absence is not a miss: every reader of one already falls back, and pages
      // written before it existed will never have it. Requiring it would send an existing database
      // back to a full image read on every page of every query.
      if (RegionTable.isOptionalAccelerator((byte) kind)) {
        continue;
      }
      if (regions.payload((byte) kind) == null) {
        return false;
      }
    }
    return true;
  }

  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  @Override
  public RegionsOnlyPage @Nullable [] getRecordPageFragmentRegions(final IndexLogKey indexLogKey,
      final int regionKindMask, final boolean rowsToo) {
    assertNotClosed();
    if (trxIntentLog != null || indexLogKey.getIndexType() != IndexType.DOCUMENT
        || indexLogKey.getRecordPageKey() < 0) {
      return null;
    }
    final PageReference reference =
        getLeafPageReference(indexLogKey.getRecordPageKey(), indexLogKey.getIndexNumber(), indexLogKey.getIndexType());
    if (reference == null || reference.getKey() == Constants.NULL_ID_LONG) {
      return null;
    }
    final var fragmentKeys = reference.getPageFragments();
    if (fragmentKeys.isEmpty() || resourceConfig.versioningType == VersioningType.FULL) {
      return null; // not a multi-fragment page — the single-page entry point serves it
    }
    // Newest first, and the chain read WHOLE — exactly what getPageFragments hands to
    // combineRecordPages. Capping it here would be a silent undercount: a slot living only in a
    // fragment past the cap would vanish from the merge, where the record path would still find
    // it. The bounds below are corruption guards, not a policy: a chain longer than the restore
    // window goes to the record path, which refuses it (VER-307).
    final int count = 1 + fragmentKeys.size();
    if (count > MAX_FRAGMENT_CHAIN || count > resourceConfig.maxNumberOfRevisionsToRestore) {
      return null;
    }
    if (rootPage.getShapeTableReference() != null) {
      final KeyValueLeafPage cached = resourceBufferManager.getRecordPageCache().get(reference);
      if (cached != null && cached.holdsRows() || reference.takeFragmentsScanned()) {
        return null; // it is put together already
      }
    }
    final RegionsOnlyPage[] fragments = new RegionsOnlyPage[count];
    // Every fragment offset is known here; hint them together so their (partial) reads below find
    // the bytes in the page cache instead of each waiting its own device round trip.
    final PageReference[] fragmentRefs = new PageReference[count - 1];
    for (int i = 1; i < count; i++) {
      fragmentRefs[i - 1] =
          new PageReference().setKey(fragmentKeys.get(i - 1).key()).setDatabaseId(databaseId).setResourceId(resourceId);
    }
    hintDurableReferences(fragmentRefs, count - 1);
    try {
      for (int step = 0; step < count; step++) {
        // The head comes first, for it has the checksums of the others (FMT-249). For a caller that cannot read rows the oldest comes
        // next: if that has rows, the columns of the others are not read.
        final int i = rowsToo || step == 0
            ? step
            : count - step;
        final PageReference fragmentReference = i == 0
            ? reference
            : fragmentRefs[i - 1];
        final RegionsOnlyPage fragment = readRegionsOrKeepRows(fragmentReference, regionKindMask, 0);
        final KeyValueLeafPage rows = takeRowsInHand();
        if (rows != null) {
          if (i == 0) {
            takeChecksums(fragmentRefs, requireChecksumsOfHead(reference, rows).getOlderFragmentChecksums());
          }
          if (!rowsToo || !rows.getReferencesMap().isEmpty()) {
            keepFragmentOfRows(opened(rows, reference), fragmentReference);
            closeRegionFragments(fragments);
            return null;
          }
          fragments[i] = ofRows(rows, reference);
          if (i == count - 1) {
            reference.setFragmentsScanned();
          }
        } else {
          if (i == 0) {
            requireChecksumsOfHead(reference, fragment);
          }
          fragments[i] = fragment;
          if (fragment == null || !fragment.hasSlotBitmap() || !fragment.hasCompleteColumnCoverage()) {
            closeRegionFragments(fragments);
            return null;
          }
          if (i == 0) {
            // Null after a bounded read, which happens only while nothing is verified.
            takeChecksums(fragmentRefs, fragment.olderFragmentChecksums());
          }
        }
      }
      requireRequestedColumns(indexLogKey, reference, fragments[0]);
      return fragments;
    } catch (final RuntimeException | Error failure) {
      try {
        closeRegionFragments(fragments);
      } catch (final RuntimeException | Error cleanupFailure) {
        addSuppressedSafely(failure, cleanupFailure);
      }
      throw failure;
    }
  }

  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The failure
  // is rethrown.
  @SuppressWarnings("java:S1181")
  private RegionsOnlyPage ofRows(final KeyValueLeafPage rows, final PageReference reference) {
    try {
      return RegionsOnlyPage.ofRows(rows, shapesOfPage(reference));
    } catch (final RuntimeException | Error failure) {
      rows.close();
      throw failure;
    }
  }

  /** Put a fragment of rows where the page is put together from, which is what comes next. */
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The failure
  // is rethrown.
  @SuppressWarnings("java:S1181")
  private void keepFragmentOfRows(final KeyValueLeafPage page, final PageReference reference) {
    final PageReference key =
        new PageReference().setKey(reference.getKey()).setDatabaseId(databaseId).setResourceId(resourceId);
    key.copyHashFrom(reference);
    final KeyValueLeafPage kept;
    try {
      kept = resourceBufferManager.getRecordPageFragmentCache().getOrLoadAndGuard(key, _ -> page);
    } catch (final RuntimeException | Error failure) {
      page.close();
      throw failure;
    }
    if (kept != null) {
      kept.releaseGuard();
    }
    if (kept != page) {
      page.close();
    }
  }

  /** Give the older fragments the checksums that the head has for them. */
  private static void takeChecksums(final PageReference[] fragmentRefs, final long @Nullable [] checksums) {
    if (checksums != null) {
      for (int i = 0; i < fragmentRefs.length; i++) {
        fragmentRefs[i].setHash(checksums[i]);
      }
    }
  }

  /** Refuse the columns of a head whose checksum list is not the one of its reference (FMT-249). */
  private void requireChecksumsOfHead(final PageReference reference, final @Nullable RegionsOnlyPage head) {
    if (head == null) {
      return;
    }
    try {
      OlderFragmentChecksums.requireOfHead(reference, head.olderFragmentChecksumCount());
    } catch (final RuntimeException refused) {
      head.close();
      throw UnreadablePage.named(resourceConfig, reference.getKey(), refused);
    }
  }

  /**
   * {@link OlderFragmentChecksums#requireOfHead}, with a refusal that names the resource (FMT-248).
   */
  private void requireChecksumList(final PageReference reference, final long @Nullable [] checksums) {
    try {
      OlderFragmentChecksums.requireOfHead(reference, checksums);
    } catch (final SirixCorruptionException refused) {
      throw UnreadablePage.named(resourceConfig, reference.getKey(), refused);
    }
  }

  /** Refuse a freshly read head whose checksum list is not the one of its reference (FMT-249). */
  private @Nullable KeyValueLeafPage requireChecksumsOfHead(final PageReference reference,
      final @Nullable KeyValueLeafPage page) {
    if (page == null) {
      return null;
    }
    try {
      requireChecksumList(reference, page.getOlderFragmentChecksums());
    } catch (final RuntimeException refused) {
      page.close();
      throw refused;
    }
    return page;
  }

  private static void closeRegionFragments(final RegionsOnlyPage[] fragments) {
    Throwable first = null;
    for (final RegionsOnlyPage fragment : fragments) {
      if (fragment == null) {
        continue;
      }
      try {
        fragment.close();
      } catch (final RuntimeException | Error failure) {
        if (first == null) {
          first = failure;
        } else if (first != failure) {
          first.addSuppressed(failure);
        }
      }
    }
    rethrowUnchecked(first);
  }

  @Override
  public byte @Nullable [] fsstSymbolTable(final long id) {
    if (id <= 0 || resourceConfig.stringCompressionType != StringCompressionType.FSST) {
      return null;
    }
    ensureFsstSymbolTablesLoaded();
    final var tables = fsstSymbolTablesById;
    return tables == null
        ? null
        : tables.get(id);
  }

  /**
   * Refuses to serve a page whose fragment chain is longer than any versioning strategy produces — a
   * corruption guard on a length read from disk, not a cap on the merge.
   */
  private static final int MAX_FRAGMENT_CHAIN = 64;

  /**
   * Accounting for versioned page reconstruction, off unless {@code -Dsirix.versioning.diag=true}. A
   * cold analytical scan pays this only on the pages that span commits, so the interesting quantities
   * are how many such pages there are, how many fragments each needs, and how the time splits between
   * decoding those fragments and merging them — none of which a wall clock or a sampling profile
   * separates on its own.
   */
  private static final boolean VERSIONING_DIAG = Boolean.getBoolean("sirix.versioning.diag");

  private static final LongAdder COMBINES = new LongAdder();
  private static final LongAdder FRAGMENTS_LOADED = new LongAdder();
  private static final LongAdder COMBINE_NANOS = new LongAdder();

  /**
   * Thread time spent fetching a page's fragments — the reads and their decodes — as opposed to
   * merging them. The merge is CPU the scan can spread across workers; a fragment fetch blocks the
   * worker that wants the page, which is a different kind of cost and has to be measured separately.
   */
  private static final LongAdder FRAGMENT_FETCH_NANOS = new LongAdder();

  /** Thread time fetching fragments (read + decode) across reconstructions. */
  public static long versioningFragmentFetchNanos() {
    return FRAGMENT_FETCH_NANOS.sum();
  }

  /** Pages reconstructed from more than their own fragment since the last reset. */
  public static long versioningCombines() {
    return COMBINES.sum();
  }

  /** Fragments loaded across those reconstructions. */
  public static long versioningFragmentsLoaded() {
    return FRAGMENTS_LOADED.sum();
  }

  /** CPU time inside {@code combineRecordPages} — the merge alone, without the fragment decodes. */
  public static long versioningCombineNanos() {
    return COMBINE_NANOS.sum();
  }

  public static void resetVersioningDiag() {
    COMBINES.reset();
    FRAGMENTS_LOADED.reset();
    COMBINE_NANOS.reset();
    FRAGMENT_FETCH_NANOS.reset();
  }

  /** Smallest list size worth sweeping, and the floor the doubling threshold resets to. */
  private static final int MIN_BYPASS_PAGE_SWEEP_SIZE = 32;

  /**
   * Drop every already-retired page from {@link #bypassLoadedPathSummaryPages} and re-arm the sweep
   * threshold at twice what survived. Compacts in place — no iterator, no lambda, no intermediate
   * list — because this runs on the page-load path.
   */
  private void dropClosedBypassLoadedPathSummaryPages() {
    final List<KeyValueLeafPage> pages = bypassLoadedPathSummaryPages;
    final int size = pages.size();
    int live = 0;
    for (int i = 0; i < size; i++) {
      final KeyValueLeafPage page = pages.get(i);
      if (!page.isClosed()) {
        pages.set(live++, page);
      }
    }
    for (int i = size - 1; i >= live; i--) {
      pages.remove(i);
    }
    bypassLoadedPathSummaryPagesSweepAt = Math.max(MIN_BYPASS_PAGE_SWEEP_SIZE, live << 1);
  }

  private boolean isMostRecentlyReadPathSummaryPage(IndexLogKey indexLogKey) {
    return pathSummaryRecordPage != null && pathSummaryRecordPage.recordPageKey == indexLogKey.getRecordPageKey()
        && pathSummaryRecordPage.index == indexLogKey.getIndexNumber()
        && pathSummaryRecordPage.revision == indexLogKey.getRevisionNumber();
  }

  /**
   * Get the most recent page for a given index type and index number.
   */
  @Nullable
  private RecordPage getMostRecentPage(IndexType indexType, int index, long recordPageKey, int revision) {
    final RecordPage candidate = indexType == IndexType.PATH_SUMMARY
        ? pathSummaryRecordPage
        : mostRecentEntry(indexType, index);

    // Verify it matches the requested page
    if (candidate != null && candidate.page != null && candidate.recordPageKey == recordPageKey
        && candidate.revision == revision) {
      return candidate;
    }
    return null;
  }

  /**
   * Invalidate the most-recently-read record page for the given index (async CoW, #1077).
   *
   * <p>
   * On the synchronous path this cache self-invalidates: {@code TransactionIntentLog.put} closes the
   * superseded page instance, so the next read's {@code tryAcquireGuard} on the cached instance fails
   * and the lookup falls through to the trie/TIL. On the ASYNC path the superseded instance is the
   * frozen snapshot page, which must stay open for the background flush — the guard succeeds and
   * every read for the rest of the epoch keeps returning the frozen (stale) instance while writes go
   * into the CoW copy. For a hot page like the one holding a parent whose {@code firstChildKey}
   * advances with each insert, that split durably corrupts the sibling chain: each new node links to
   * the stale first child, orphaning everything inserted after the epoch boundary. The writer calls
   * this after CoW-ing a frozen container so the next read re-resolves through the TIL.
   */
  void invalidateMostRecentlyReadRecordPage(final IndexType indexType, final int index) {
    clearMostRecentPage(indexType, index);
  }

  /** Forget the most recent page of an index, so that the next read resolves it again. */
  private void clearMostRecentPage(final IndexType indexType, final int index) {
    if (indexType == IndexType.PATH_SUMMARY) {
      pathSummaryRecordPage = null;
      return;
    }
    final RecordPage entry = mostRecentEntry(indexType, index);
    if (entry != null) {
      entry.clear();
    }
  }

  /** Remember the page an index was read from last, in the entry the index already has. */
  private void setMostRecentPage(final IndexType indexType, final int index, final long recordPageKey,
      final int revision, final PageReference pageReference, final KeyValueLeafPage page) {
    RecordPage entry = mostRecentEntry(indexType, index);
    if (entry == null) {
      entry = new RecordPage();
      installMostRecentEntry(indexType, index, entry);
    }
    entry.set(index, recordPageKey, revision, pageReference, page);

    // Lifecycle note: the replaced slot page is deliberately NOT closed here. Most-recent
    // slots hold UNGUARDED references to SHARED cache instances — other transactions hold the
    // same instance in their own slots or are mid-lookup on it, and guardCount carries no
    // ownership information, so "not in cache anymore" never implies "closeable by me".
    // A reader-side close here stole in-flight guards and freed pages under concurrent
    // readers (use-after-free: sporadic 500s/NPEs and silent "node not found" under mixed
    // read/write load). The CACHE owns shared-page lifecycle: eviction closes unguarded
    // pages, and put()-replacement orphans the old instance so the last releaseGuard()
    // tears it down. Stale slot references are revalidated via tryAcquireGuard on use.
  }

  /** The entry of an index other than the path summary, or {@code null} if it has none yet. */
  private @Nullable RecordPage mostRecentEntry(final IndexType indexType, final int index) {
    return switch (indexType) {
      case DOCUMENT -> mostRecentDocumentPage;
      case RECORD_TO_REVISIONS -> mostRecentRecordToRevisionsPage;
      case NAME -> mostRecentNamePages == null
          ? null
          : mostRecentNamePages[index];
      case DEWEYID_TO_RECORDID -> mostRecentDeweyIdPage;
      case VALUE -> mostRecentValuePages == null
          ? null
          : mostRecentValuePages[index];
      default -> null;
    };
  }

  /** Give an index its entry; an index that keeps no most recent page ignores it. */
  private void installMostRecentEntry(final IndexType indexType, final int index, final RecordPage entry) {
    switch (indexType) {
      case DOCUMENT -> mostRecentDocumentPage = entry;
      case RECORD_TO_REVISIONS -> mostRecentRecordToRevisionsPage = entry;
      case NAME -> {
        if (mostRecentNamePages == null) {
          mostRecentNamePages = new RecordPage[NamePage.DICTIONARIES];
        }
        mostRecentNamePages[index] = entry;
      }
      case DEWEYID_TO_RECORDID -> mostRecentDeweyIdPage = entry;
      case VALUE -> {
        if (mostRecentValuePages == null) {
          mostRecentValuePages = new RecordPage[ValuePage.SUB_TRIES];
        }
        mostRecentValuePages[index] = entry;
      }
      default -> { // the other pages have no place of their own
      }
    }
  }

  /**
   * Load a page from the buffer manager's cache, or from storage if not cached.
   * <p>
   * Uses atomic compute() to prevent race conditions between cache lookup and guard acquisition.
   * Guards are acquired inside the compute block to ensure the page cannot be evicted before this
   * transaction has protected it.
   *
   * @param indexLogKey the index log key for lookup
   * @param pageReferenceToRecordPage reference to the page
   * @return the loaded page, or null if not found
   */
  @Nullable
  private Page getFromBufferManager(IndexLogKey indexLogKey, PageReference pageReferenceToRecordPage,
      boolean pointLookup) {
    if (DEBUG_PATH_SUMMARY && indexLogKey.getIndexType() == IndexType.PATH_SUMMARY && LOGGER.isDebugEnabled()) {
      LOGGER.debug("Path summary cache lookup: key={}, revision={}", pageReferenceToRecordPage.getKey(),
          indexLogKey.getRevisionNumber());
    }

    final KeyValueLeafPage page = loadAndGuardRecordPage(pageReferenceToRecordPage,
        indexLogKey.getRecordPageKey(), indexLogKey.getIndexType(), pointLookup);
    if (page != null) {
      holdPageGuard(page);
    }
    return page;
  }

  /**
   * Take a record page from the record-page cache, or load it into the cache, and hook it into its
   * reference.
   *
   * @param pageReferenceToRecordPage reference to the page
   * @param recordPageKey the key of the page that the reference stands for
   * @param indexType the index that the page belongs to
   * @param pointLookup whether a complete stored page may keep its records compressed until read
   * @return the page with one guard that belongs to the caller, or {@code null} if there is none
   */
  private @Nullable KeyValueLeafPage loadAndGuardRecordPage(final PageReference pageReferenceToRecordPage,
      final long recordPageKey, final IndexType indexType, final boolean pointLookup) {
    final ResourceConfiguration config = resourceConfig;

    // Fast path 1 — FULL versioning always stores a complete page (no
    // fragments). Fast path 2 — SLIDING_SNAPSHOT / INCREMENTAL /
    // DIFFERENTIAL with no historic fragments (typical for reads on the
    // most recent revision, which is the analytical-scan common case).
    // In both cases skip the RecordPageFragmentCache + combineRecordPages
    // round-trip and load straight into RecordPageCache. Profile showed
    // combineRecordPages at ~50% inclusive CPU before this change.
    final boolean singleFragmentFastPath = pageReferenceToRecordPage.getKey() != Constants.NULL_ID_LONG
        && (config.versioningType == VersioningType.FULL || pageReferenceToRecordPage.getPageFragments().isEmpty());
    if (singleFragmentFastPath) {
      // The only site that loads lazily. One fragment, so no combine will consume this page whole,
      // and a point lookup wants exactly one of its records — see getRecordPage(IndexLogKey,
      // boolean). The loader runs on this thread under the cache's load lock for the key, so a
      // page another thread is already loading is never loaded twice with two different policies:
      // whoever wins the lock decides, and the loser reads whatever that produced. Both answers are
      // correct; they differ only in when the records get expanded.
      KeyValueLeafPage page = resourceBufferManager.getRecordPageCache()
                                                   .getOrLoadAndGuard(pageReferenceToRecordPage, pointLookup
                                                       ? ref -> opened(requireChecksumsOfHead(ref, readRecordPageLazily(ref)), ref)
                                                       : ref -> opened(requireChecksumsOfHead(ref, readOrTakeRows(ref)), ref));

      if (page != null) {
        requireRequestedPage(recordPageKey, indexType, pageReferenceToRecordPage, page);
        pageReferenceToRecordPage.setPage(page);
      }
      return page;
    }

    // Other versioning types with fragment history: load fragments → combine → cache. Always
    // eager: combine reads every slot of every fragment, so a lazy fragment would expand all its
    // chunks anyway and pay the framing for it (plan amendment A6).
    if (pointLookup) {
      ChunkedBodyConfig.recordEagerFallback();
    }
    KeyValueLeafPage page =
        resourceBufferManager.getRecordPageCache()
                             .getOrLoadAndGuard(pageReferenceToRecordPage,
                                 ref -> (KeyValueLeafPage) loadDataPageFromDurableStorageAndCombinePageFragments(ref));

    if (page != null) {
      requireRequestedPage(recordPageKey, indexType, pageReferenceToRecordPage, page);
      pageReferenceToRecordPage.setPage(page);
    }
    return page;
  }

  /**
   * FMT-245: the page behind a reference is the one the path to it stands for. Two integer
   * comparisons for each page a transaction resolves.
   *
   * @param requested what the path stands for
   * @param reference the reference the page was read through
   * @param page the page, guarded by this call's caller; the guard is released before a refusal
   */
  private void requireRequestedPage(final long recordPageKey, final IndexType indexType, final PageReference reference,
      final KeyValueLeafPage page) {
    if (page.getPageKey() != recordPageKey || page.getIndexType() != indexType) {
      final SirixIOException refusal =
          foreignPage(recordPageKey, indexType, reference, page.getIndexType(), page.getPageKey());
      releaseFragmentGuardAfterFailure(page, refusal);
      throw refusal;
    }
  }

  /** FMT-245 for a page read without its records; columns are decoded from document pages alone. */
  private void requireRequestedColumns(final IndexLogKey requested, final PageReference reference,
      final @Nullable RegionsOnlyPage page) {
    if (page != null && page.getPageKey() != requested.getRecordPageKey()) {
      final long found = page.getPageKey();
      page.close();
      throw foreignPage(requested.getRecordPageKey(), requested.getIndexType(), reference, IndexType.DOCUMENT, found);
    }
  }

  private SirixIOException foreignPage(final long recordPageKey, final IndexType indexType, final PageReference reference,
      final IndexType foundType, final long foundKey) {
    return UnreadablePage.failure(resourceConfig, reference.getKey(), "Expected record page " + recordPageKey
        + " of index type " + indexType + " but found record page " + foundKey + " of index type " + foundType, null);
  }

  private void setMostRecentlyReadRecordPage(IndexLogKey indexLogKey, PageReference pageReference,
      KeyValueLeafPage recordPage) {
    // Single-guard: Guard is already managed by caller (getFromBufferManager/getInMemoryPageInstance)
    // No additional guard management needed here

    if (indexLogKey.getIndexType() == IndexType.PATH_SUMMARY) {
      if (pathSummaryRecordPage != null) {
        if (DEBUG_PATH_SUMMARY && recordPage != null) {
          LOGGER.debug(
              "[PATH_SUMMARY-REPLACE] Replacing old pathSummaryRecordPage: oldPageKey={}, newPageKey={}, trxIntentLog={}",
              pathSummaryRecordPage.page.getPageKey(), recordPage.getPageKey(), (trxIntentLog != null));
        }

        // A reader leaves its old page to the cache. It gave the guard back, so the page may be closed by now, and the
        // cache may hold another copy of it.
        if (trxIntentLog != null) {
          // Write transaction: Bypassed PATH_SUMMARY pages should NOT be in cache
          // But if bypass is disabled for testing, they might be cached
          // Remove from cache before closing to prevent "closed page in cache" errors
          pathSummaryRecordPage.pageReference.setPage(null);
          // resourceBufferManager.getRecordPageCache().remove(pathSummaryRecordPage.pageReference);

          if (!pathSummaryRecordPage.page.isClosed()) {
            if (DEBUG_PATH_SUMMARY) {
              LOGGER.debug("[PATH_SUMMARY-REPLACE]   -> Write trx: Closing bypassed page pageKey={}, revision={}",
                  pathSummaryRecordPage.page.getPageKey(), pathSummaryRecordPage.page.getRevision());
            }
            // retire(), not close(): a bypassed page is transaction-private (write transactions skip
            // caching PATH_SUMMARY), so nothing else can free it — and close() alone returns early
            // while a guard is held, without orphaning, leaving the frame pinned once the field
            // below is overwritten.
            pathSummaryRecordPage.page.retire();
          }
        }
      }

      final RecordPage entry = new RecordPage();
      entry.set(indexLogKey.getIndexNumber(), indexLogKey.getRecordPageKey(), indexLogKey.getRevisionNumber(),
          pageReference, recordPage);
      pathSummaryRecordPage = entry;
    } else {
      setMostRecentPage(indexLogKey.getIndexType(), indexLogKey.getIndexNumber(), indexLogKey.getRecordPageKey(),
          indexLogKey.getRevisionNumber(), pageReference, recordPage);
    }
  }

  /**
   * Load a page from storage and combine with historical fragments for versioning.
   * <p>
   * This method handles the versioning reconstruction by loading the current page fragment and
   * combining it with previous revisions according to the configured versioning strategy (e.g.,
   * incremental, differential, full).
   *
   * @param pageReferenceToRecordPage reference to the page to load
   * @return the combined page, or null if no page exists at this reference
   */
  @Nullable
  private Page loadDataPageFromDurableStorageAndCombinePageFragments(PageReference pageReferenceToRecordPage) {
    if (pageReferenceToRecordPage.getKey() == Constants.NULL_ID_LONG) {
      return null;
    }

    final long reconstructStart = VERSIONING_DIAG
        ? System.nanoTime()
        : 0L;
    final var result = getPageFragments(pageReferenceToRecordPage);
    if (result.pages().isEmpty()) {
      return null;
    }
    if (VERSIONING_DIAG) {
      FRAGMENT_FETCH_NANOS.add(System.nanoTime() - reconstructStart);
    }

    final int maxRevisionsToRestore = resourceConfig.maxNumberOfRevisionsToRestore;
    final VersioningType versioningApproach = resourceConfig.versioningType;

    try {
      // Retire the old swizzled page before replacing it with the combined one. retire(), not
      // close(): close() alone RETURNS EARLY on a guarded page without orphaning it, so once the
      // setPage below overwrites the only reference to it, nothing can ever free its frame. That is
      // one of the two page-lifetime leaks the -Dsirix.debug.memory.leaks census surfaced.
      //
      // Guarded by the cache-ownership check for the same reason as
      // NodeStorageEngineWriter.closeOrphanedPage: when the swizzled instance IS the cache's, the
      // cache keeps handing it to other transactions, and retiring it would free it under them.
      final Page oldSwizzledPage = pageReferenceToRecordPage.getPage();
      if (oldSwizzledPage instanceof KeyValueLeafPage oldKvp && !oldKvp.isClosed()
          && resourceBufferManager.getRecordPageCache().get(pageReferenceToRecordPage) != oldKvp) {
        oldKvp.retire();
      }

      resolveFsstSymbolTables(result.pages());
      final long combineStart = VERSIONING_DIAG
          ? System.nanoTime()
          : 0L;
      final Page completePage = combineRecordPages(versioningApproach, result.pages(), maxRevisionsToRestore,
          pageReferenceToRecordPage);
      if (VERSIONING_DIAG) {
        COMBINE_NANOS.add(System.nanoTime() - combineStart);
        COMBINES.increment();
        FRAGMENTS_LOADED.add(result.pages().size());
      }
      pageReferenceToRecordPage.setPage(completePage);
      assert !completePage.isClosed();

      return completePage;
    } finally {
      // Release guards on all fragments after combining
      for (KeyValuePage<DataRecord> fragment : result.pages()) {
        KeyValueLeafPage kvPage = (KeyValueLeafPage) fragment;
        kvPage.releaseGuard();
        assert kvPage.getGuardCount() >= 0 : "Guard count should never be negative";
      }
      // Fragments remain in cache for reuse by other transactions.
      // ClockSweeper handles eviction based on memory pressure and access patterns.
    }
  }

  /**
   * The page a reader sees out of its fragments, newest first. Node history is merged in its encoded
   * form, which gives the same answer under every versioning strategy: the strategies differ in which
   * fragments they hand over, and the newest entry wins in each of them (FMT-243).
   */
  private Page combineRecordPages(final VersioningType versioningApproach, final List<KeyValuePage<DataRecord>> pages,
      final int maxRevisionsToRestore, final PageReference reference) {
    if (pages.getFirst() instanceof final KeyValueLeafPage newest) {
      if (newest.holdsNodeHistoryRuns()) {
        return KeyValueLeafPage.mergeNodeHistory(pages, revisionNumber);
      }
      boolean rows = false;
      for (int i = 0; i < pages.size(); i++) {
        rows |= ((KeyValueLeafPage) pages.get(i)).holdsRows();
      }
      if (rows) {
        versioningApproach.requireCompleteChain(pages, maxRevisionsToRestore);
        return KeyValueLeafPage.mergeRows(pages, revisionNumber, shapesOfPage(reference));
      }
    }
    return versioningApproach.combineRecordPages(pages, maxRevisionsToRestore, this);
  }

  KeyValueLeafPage readRecordPageFromExactReference(final PageReference pageReference) {
    assertNotClosed();
    checkArgument(pageReference.getKey() != Constants.NULL_ID_LONG, "Page reference must have a durable key");
    ensureFsstSymbolTablesLoaded();

    final PageFragmentsResult result = getOwnedPageFragments(pageReference);
    try {
      resolveFsstSymbolTables(result.pages());
      return (KeyValueLeafPage) combineRecordPages(resourceConfig.versioningType, result.pages(),
          resourceConfig.maxNumberOfRevisionsToRestore, pageReference);
    } finally {
      for (final KeyValuePage<DataRecord> page : result.pages()) {
        ((KeyValueLeafPage) page).close();
      }
    }
  }

  PageFragmentsResult getOwnedPageFragments(final PageReference pageReference) {
    assertNotClosed();
    checkArgument(pageReference.getKey() != Constants.NULL_ID_LONG, "Page reference must have a durable key");
    final List<KeyValuePage<DataRecord>> pages = new ArrayList<>(1 + pageReference.getPageFragments().size());
    try {
      final KeyValueLeafPage latestPage = readOwnedRecordPage(pageReference);
      pages.add(latestPage);
      final long[] olderFragmentChecksums = latestPage.getOlderFragmentChecksums();
      requireChecksumList(pageReference, olderFragmentChecksums);
      if (resourceConfig.versioningType != VersioningType.FULL && latestPage.size() != Constants.NDP_NODE_COUNT) {
        readOwnedFragmentChain(pageReference.getPageFragments(), olderFragmentChecksums, pages);
        pages.subList(1, pages.size()).sort(Comparator.comparingInt(KeyValuePage<DataRecord>::getRevision).reversed());
      }
      // Resolve BEFORE materializing, but ONLY where a resolver can actually answer. The combine
      // refuses a page whose values are still dictionary ids, and rightly: it runs where no reader is
      // reachable. This route is not that route — it is the writer reading one of its own pages back,
      // and it holds a reader — so the resolution happens here, which is what the combine's refusal
      // asks the write side to do.
      //
      // Gated on a LIVE lane, and not on "the page has global tags", because those are different
      // questions. A live lane holds the values in memory and can always answer. Every other route
      // answers from something persisted, and during a load that something does not exist yet: a
      // trie-lane build's anchors live in slot-0 metadata that is a tombstone until the load
      // finishes, so resolving here would fail on a page that was never going to be resolved on this
      // path at all. Left alone, such a page reaches the combine's own refusal, exactly as before.
      if (liveLaneDictionaries != null) {
        for (final KeyValuePage<DataRecord> fragment : pages) {
          if (fragment instanceof KeyValueLeafPage kvlPage && kvlPage.hasGlobalStringTags()) {
            resolveGlobalStrings(kvlPage);
          }
        }
      }
      materializeFragments(pages);
      return new PageFragmentsResult(pages, new ArrayList<>(pageReference.getPageFragments()), pageReference.getKey());
    } catch (final RuntimeException | Error failure) {
      for (final KeyValuePage<DataRecord> page : pages) {
        try {
          ((KeyValueLeafPage) page).close();
        } catch (final Throwable closeFailure) {
          if (closeFailure != failure) {
            failure.addSuppressed(closeFailure);
          }
        }
      }
      throw failure;
    }
  }

  /**
   * The older fragments of an owned page, appended to {@code pages} (the caller sorts them). Every
   * key is known up front, so the chain is hinted as one batch and then read either in ONE coalesced
   * batch (the eager route, exactly the per-fragment {@code pageReader.read} it replaces) or, on the
   * trie lane, one by one through the lazy route — lazy expansion is load-bearing there (see
   * {@link #readOwnedRecordPage}), and the batch API has no lazy form, so that route keeps its reads
   * and gains only the overlap from the hint. Pages the batch read but this method could not hand
   * over are closed here; pages already in {@code pages} are the caller's to close on failure.
   *
   * @param checksums the list of the owned page: one checksum for each of {@code fragments}
   */
  private void readOwnedFragmentChain(final List<PageFragmentKey> fragments, final long @Nullable [] checksums,
      final List<KeyValuePage<DataRecord>> pages) {
    final int count = fragments.size();
    if (count == 0) {
      return;
    }
    final PageReference[] references = new PageReference[count];
    for (int i = 0; i < count; i++) {
      references[i] = new PageReference().setToFragment(fragments.get(i), checksums[i])
                                         .setDatabaseId(databaseId)
                                         .setResourceId(resourceId);
    }
    hintDurableReferences(references, count);
    if (documentPagesUseTheTrieLane()) {
      for (int i = 0; i < count; i++) {
        pages.add(readOwnedRecordPage(references[i]));
      }
      return;
    }
    final Page[] loaded = readDurableBatch(references);
    int handed = 0;
    try {
      for (; handed < count; handed++) {
        if (!(loaded[handed] instanceof KeyValueLeafPage recordPage)) {
          throw foreignKind(references[handed], loaded[handed], "a record page");
        }
        pages.add(recordPage);
      }
    } catch (final RuntimeException | Error failure) {
      closeUnhandedPages(loaded, handed, count, failure);
      throw failure;
    }
  }

  KeyValueLeafPage readRecordPageForRewrite(final PageReference reference) {
    final KeyValueLeafPage page = readOwnedRecordPage(reference);
    try {
      if (page.needsGlobalStringResolution()) {
        preserveDictionaryEncoding(page);
      }
      ensureFsstSymbolTable(page);
      page.ensureAllChunks();
      return page;
    } catch (final RuntimeException | Error failure) {
      page.retire();
      throw failure;
    }
  }

  void preserveDictionaryEncoding(final KeyValueLeafPage page) {
    final RegionTable regions = page.getRegionTable();
    final MemorySegment strings = regions == null
        ? null
        : regions.payload(RegionTable.KIND_STRING);
    if (strings == null) {
      page.setGlobalStringDictionaries(null);
      return;
    }
    final StringRegion.Header header = new StringRegion.Header();
    header.parseInto(strings);
    final ResolvedGlobalStrings resolved = buildGlobalStringTable(page);
    page.setResolvedGlobalStrings(resolved);
    page.setGlobalStringDictionaries(resolved.encodingView(header));
  }

  private KeyValueLeafPage readOwnedRecordPage(final PageReference sourceReference) {
    final PageReference directReference =
        new PageReference().setKey(sourceReference.getKey()).setDatabaseId(databaseId).setResourceId(resourceId);
    directReference.copyHashFrom(sourceReference);
    // Lazily whenever this resource's pages may carry dictionary ids. A converted page expanded
    // eagerly is refused outright — no reader is reachable from deserialization, so its values cannot
    // be produced — and this route is one of the three a document page arrives through. The gate is
    // one check of the value page reference; see documentPagesUseTheTrieLane.
    return opened(documentPagesUseTheTrieLane()
        ? readRecordPageLazily(directReference)
        : readRecordPage(directReference), directReference);
  }

  @Nullable
  DataRecord readDetachedRecord(final KeyValueLeafPage page, final long recordKey) {
    if (page.holdsNodeHistoryRuns()) {
      return checkItemIfDeleted(getEncodedNodeHistory(page, recordKey));
    }
    final int offset = StorageEngineReader.recordPageOffset(recordKey);
    DataRecord record = null;
    final MemorySegment slottedPage = page.slottedPageIfPresent();
    if (slottedPage == null && page.holdsRows()) {
      return checkItemIfDeleted(freeOfPage(getSlottedValue(page, recordKey)));
    }
    if (slottedPage != null && PageLayout.isSlotPopulated(slottedPage, offset)
        && !page.isFusedOverflowDescriptor(offset)) {
      page.ensureChunkFor(offset);
      if (PageLayout.getDirNodeKindId(slottedPage, offset) > 0) {
        record = getRecordFromSlottedPage(page, recordKey, offset);
      } else {
        final MemorySegment slot = page.getSlot(offset);
        if (slot != null) {
          record = deserializeDetachedRecord(slot.toArray(ValueLayout.JAVA_BYTE), recordKey, offset, page);
        }
      }
    }
    if (record == null) {
      final PageReference overflowReference = page.getPageReference(recordKey);
      if (isReadableOverflowReference(overflowReference)) {
        final byte[] data = readOverflowPage(overflowReference, page, recordKey).getDataBytes();
        try {
          requireStoredForm(MemorySegment.ofArray(data), recordKey);
          record = deserializeDetachedRecord(data, recordKey, offset, page);
        } catch (final RuntimeException undecodable) {
          throw UnreadablePage.named(resourceConfig, overflowReference.getKey(), undecodable);
        }
      }
    }
    if (record == null) {
      record = page.getRecord(offset);
    }
    return checkItemIfDeleted(withoutPage(record));
  }

  /** The record itself, or its copy if it refers to a page, whose memory can be another page's soon. */
  private static @Nullable DataRecord withoutPage(final @Nullable DataRecord dataRecord) {
    return dataRecord instanceof FlyweightNode node && node.isBound()
        ? node.toSnapshot()
        : dataRecord;
  }

  private DataRecord deserializeDetachedRecord(final byte[] data, final long recordKey, final int offset,
      final KeyValueLeafPage page) {
    final DataRecord record = resourceConfig.recordPersister.deserialize(new ByteArrayBytesIn(data), recordKey,
        page.getDeweyIdAsByteArray(offset), resourceConfig);
    propagateFsstSymbolTableToRecord(record, page);
    return record;
  }

  private static boolean isReadableOverflowReference(final @Nullable PageReference reference) {
    return reference != null
        && (reference.getPage() instanceof OverflowPage || reference.getKey() != Constants.NULL_ID_LONG);
  }

  @Nullable
  private Page getInMemoryPageInstance(IndexLogKey indexLogKey, PageReference pageReferenceToRecordPage) {
    Page page = pageReferenceToRecordPage.getPage();

    if (page != null) {
      // Don't cache PATH_SUMMARY pages from write transactions (bypassed pages)
      // Reason: Different revisions share same PageReference → cache collisions
      if (trxIntentLog == null || indexLogKey.getIndexType() != IndexType.PATH_SUMMARY) {
        var kvLeafPage = ((KeyValueLeafPage) page);
        if (DEBUG_PATH_SUMMARY && indexLogKey.getIndexType() == IndexType.PATH_SUMMARY) {
          LOGGER.debug("[PATH_SUMMARY-SWIZZLED] Found swizzled page: pageKey={}, revision={}", kvLeafPage.getPageKey(),
              kvLeafPage.getRevision());
        }

        // tryAcquireGuard is atomic with close(): split acquire + isClosed
        // races under severe-pressure eviction.
        // Before the previous guard is given back, so that one exchange does for both.
        if (!kvLeafPage.tryAcquireGuard()) {
          closeCurrentPageGuard();
          pageReferenceToRecordPage.setPage(null);
          return null;
        }
        holdPageGuard(kvLeafPage);
      }
      return page;
    }

    return null;
  }

  @Override
  public @Nullable PageReference getLeafPageReference(final long recordPageKey, final int indexNumber,
      final IndexType indexType) {
    validateKeyedTrieRoute(this, indexType, indexNumber);
    final PageReference pageReferenceToSubtree = getPageReference(rootPage, indexType, indexNumber);
    if (pageReferenceToSubtree == null) {
      return null;
    }
    return getReferenceToLeafOfSubtree(pageReferenceToSubtree, recordPageKey, indexNumber, indexType, rootPage);
  }

  @Nullable
  PageReference getLeafPageReference(final PageReference pageReferenceToSubtree, final long recordPageKey,
      final int indexNumber, final IndexType indexType, final RevisionRootPage revisionRootPage) {
    validateKeyedTrieRoute(this, indexType, indexNumber);
    return getReferenceToLeafOfSubtree(pageReferenceToSubtree, recordPageKey, indexNumber, indexType, revisionRootPage);
  }

  /**
   * Result of loading page fragments, including pages, original fragment keys, and storage key for
   * pages[0].
   */
  record PageFragmentsResult(List<KeyValuePage<DataRecord>> pages, List<PageFragmentKey> originalKeys,
      long storageKeyForFirstFragment) {
  }

  /**
   * Dereference key/value page reference and get all page fragments from revision-trees.
   * <p>
   * For versioning systems (incremental, differential), a complete page may be composed of multiple
   * fragments from different revisions. This method loads all required fragments and returns them in
   * order for combining.
   *
   * @param pageReference reference pointing to the first (most recent) page fragment
   * @return result containing all page fragments and their original keys
   * @throws SirixIOException if an I/O error occurs during loading
   */
  PageFragmentsResult getPageFragments(final PageReference pageReference) {
    assert pageReference != null;
    final ResourceConfiguration config = resourceConfig;

    // FULL versioning fast path: Page IS complete - use RecordPageCache directly
    // This bypasses the fragment cache since there are no fragments to combine
    if (config.versioningType == VersioningType.FULL) {
      final var pageReferenceWithKey =
          new PageReference().setKey(pageReference.getKey()).setDatabaseId(databaseId).setResourceId(resourceId);
      // Copy hash for checksum verification
      pageReferenceWithKey.copyHashFrom(pageReference);

      KeyValueLeafPage page = resourceBufferManager.getRecordPageCache()
                                                   .getOrLoadAndGuard(pageReferenceWithKey,
                                                       key -> opened(readOrTakeRows(key), key));

      if (page != null && !page.isClosed()) {
        try {
          requireChecksumList(pageReference, page.getOlderFragmentChecksums());
          page.refuseUnresolvedGlobalTags(
              "the FULL-versioning fragment load, which may run under the record-page cache's load lock");
          page.ensureAllChunks();
          return new PageFragmentsResult(Collections.singletonList(page), Collections.emptyList(),
              pageReference.getKey());
        } catch (final RuntimeException | Error failure) {
          releaseFragmentGuardAfterFailure(page, failure);
          throw failure;
        }
      }
      return new PageFragmentsResult(Collections.emptyList(), Collections.emptyList(), pageReference.getKey());
    }

    // Other versioning types: load fragments from RecordPageFragmentCache
    // Save original fragment keys before any mutations
    final var originalPageFragments = new ArrayList<>(pageReference.getPageFragments());
    // Sized by the chain, never by the window: a window may be far larger than any chain (VER-307).
    final List<KeyValuePage<DataRecord>> pages = new ArrayList<>(1 + originalPageFragments.size());
    final long originalStorageKey = pageReference.getKey();
    final var pageReferenceWithKey =
        new PageReference().setKey(originalStorageKey).setDatabaseId(databaseId).setResourceId(resourceId);
    // Copy hash for checksum verification of the first fragment
    pageReferenceWithKey.copyHashFrom(pageReference);

    // Every key of the chain is known before the first byte is read, so the older fragments that are
    // not resident go to the device NOW and their round trips overlap the first fragment's read below
    // instead of following it one after another. Advisory: a backend without the primitive skips it,
    // and the only speculation is the rare complete newest fragment, whose chain is then hinted but
    // never read.
    if (!originalPageFragments.isEmpty()) {
      hintUncachedFragments(originalPageFragments);
    }

    // Load first fragment atomically with guard
    KeyValueLeafPage page = resourceBufferManager.getRecordPageFragmentCache()
                                                 .getOrLoadAndGuard(pageReferenceWithKey,
                                                     key -> opened(readRecordPage(key), key));

    assert page != null && !page.isClosed();
    pages.add(page);

    try {
      final long[] olderFragmentChecksums = page.getOlderFragmentChecksums();
      requireChecksumList(pageReference, olderFragmentChecksums);
      if (originalPageFragments.isEmpty() || page.size() == Constants.NDP_NODE_COUNT) {
        page.refuseUnresolvedGlobalTags(
            "the single-fragment load, which may run under the record-page cache's load lock");
        page.ensureAllChunks();
        return new PageFragmentsResult(pages, originalPageFragments, originalStorageKey);
      }

      // Load additional fragments for versioning reconstruction: one batch for every miss.
      pages.addAll(getPreviousPageFragments(originalPageFragments, olderFragmentChecksums));
      materializeFragments(pages);
      return new PageFragmentsResult(pages, originalPageFragments, originalStorageKey);
    } catch (final RuntimeException | Error failure) {
      // A refused materialization hands out no list: release every guard it would have transferred.
      for (int i = 0, size = pages.size(); i < size; i++) {
        releaseFragmentGuardAfterFailure((KeyValueLeafPage) pages.get(i), failure);
      }
      throw failure;
    }
  }

  /** Release an undelivered fragment guard while preserving the original failure. */
  private static void releaseFragmentGuardAfterFailure(final KeyValueLeafPage page, final Throwable failure) {
    try {
      page.releaseGuard();
    } catch (final Throwable releaseFailure) {
      addSuppressedSafely(failure, releaseFailure);
    }
  }

  /**
   * Make sure every fragment about to be combined holds its records rather than its chunks.
   *
   * <p>
   * <b>Why this is here and not at the load.</b> Whether a page was loaded lazily is a property of
   * the page, not of the caller that finds it: the record-page cache is shared, so a page a read
   * transaction opened for one slot is the same instance a later writer's copy-on-write pulls out of
   * the cache and hands to a combine. Declining laziness at the load site cannot cover that — the two
   * callers are different transactions, possibly minutes apart. Asking here, where the fragments are
   * handed to a consumer that reads every slot of every one of them, makes the invariant true by
   * construction instead of by prediction. On an eagerly decoded page it is a single volatile read;
   * on a lazy one it does exactly the work the combine was about to demand anyway.
   *
   * <p>
   * The assert-not-lazy guards in {@code VersioningType} stay, and they stay meaningful: they now
   * cover a combine reached by some future path that does not come through here.
   */
  private static void materializeFragments(final List<KeyValuePage<DataRecord>> pages) {
    for (int i = 0, size = pages.size(); i < size; i++) {
      if (pages.get(i) instanceof KeyValueLeafPage kvlPage) {
        // KNOWN CONSTRAINT, refused loudly rather than discovered as garbage. This may run inside
        // the record-page cache's page load, under that key's load lock, and resolving a trie-lane
        // tag means walking the dictionary through that same cache -- a second load lock of it, on
        // whichever stripe that key's hash falls, taken while the first is held, where every other
        // path takes the cache's locks in one order: load lock, then eviction lock, then bin lock.
        // So a fragment carrying global tags cannot be resolved here by any means, and the honest
        // answer is to say so. In practice a page only reaches this path once it HAS fragment
        // history, which a freshly built resource has for no page at all; the write side is where
        // that has to be decided, not here.
        kvlPage.refuseUnresolvedGlobalTags(
            "the versioning combine, which may run under the record-page cache's load lock (a dictionary walk "
                + "from there would take a second load lock of the same cache)");
        kvlPage.ensureAllChunks();
      }
    }
  }

  /**
   * Load the older fragments of a chain, newest first.
   *
   * <p>
   * Every key is known before the first read, so the chain is loaded in TWO passes rather than one
   * read per fragment: a guarded probe of the fragment cache for every key, then ONE
   * {@link Reader#read(PageReference[], ResourceConfiguration)} for every miss — the backend
   * coalesces adjacent fragments into ranged reads and hints the whole batch before the first pread,
   * so the misses' device round trips overlap instead of queueing behind each other. Each loaded page
   * is then adopted through the same atomic cache-or-store as before, the loser of an adoption race
   * is closed, and the result is sorted by revision exactly as the per-fragment loop sorted it.
   *
   * <p>
   * Reads happen on THIS thread with the reader this transaction already owns: borrowing a reader per
   * fragment took a storage-wide monitor twice per fragment (measured at 19.07 ms of thread time per
   * reconstructed page against 0.92 ms to merge it), and hopping to another thread bought nothing for
   * a caller that blocks on the result anyway.
   *
   * <p>
   * On failure every guard this call took is released and every page the batch read but nobody
   * adopted is closed; the caller never sees a partial list.
   *
   * @param checksums the list of the newest fragment: one checksum for each of {@code pageFragments}
   */
  private List<KeyValuePage<DataRecord>> getPreviousPageFragments(final List<PageFragmentKey> pageFragments,
      final long @Nullable [] checksums) {
    final int count = pageFragments.size();
    final Cache<PageReference, KeyValueLeafPage> fragmentCache = resourceBufferManager.getRecordPageFragmentCache();
    final List<KeyValuePage<DataRecord>> result = new ArrayList<>(count);
    // Misses keep a fresh PageReference each: the cache stores it as the entry's stable key.
    PageReference[] misses = null;
    PageFragmentKey[] missKeys = null;
    int missCount = 0;
    try {
      final PageReference lookup = LOOKUP_REF.get();
      for (int i = 0; i < count; i++) {
        final PageFragmentKey fragment = pageFragments.get(i);
        lookup.setKey(fragment.key()).setDatabaseId(databaseId).setResourceId(resourceId);
        // Guarded probe with the thread-local lookup key: the map never stores the passed-in key.
        final KeyValueLeafPage cached = fragmentCache.getAndGuard(lookup);
        if (cached != null) {
          assert fragment.revision() == cached.getRevision()
              : "Revision mismatch: key=" + fragment.revision() + ", page=" + cached.getRevision();
          result.add(cached);
          continue;
        }
        if (misses == null) {
          misses = new PageReference[count - i];
          missKeys = new PageFragmentKey[count - i];
        }
        misses[missCount] = new PageReference().setToFragment(fragment, checksums[i])
                                               .setDatabaseId(databaseId)
                                               .setResourceId(resourceId);
        missKeys[missCount++] = fragment;
      }
      if (missCount > 0) {
        adoptFragmentBatch(fragmentCache, misses, missKeys, missCount, result);
      }
    } catch (final RuntimeException | Error failure) {
      for (int i = 0, size = result.size(); i < size; i++) {
        try {
          ((KeyValueLeafPage) result.get(i)).releaseGuard();
        } catch (final Throwable releaseFailure) {
          addSuppressedSafely(failure, releaseFailure);
        }
      }
      throw failure;
    }
    result.sort(Comparator.<KeyValuePage<DataRecord>, Integer>comparing(KeyValuePage::getRevision).reversed());
    return result;
  }

  /**
   * One coalesced read for every cache miss of a chain, then per-page adoption. Pages the batch read
   * but this method did not adopt (a failure part way) are closed here, so nothing leaks a slot.
   */
  private void adoptFragmentBatch(final Cache<PageReference, KeyValueLeafPage> fragmentCache,
      final PageReference[] misses, final PageFragmentKey[] missKeys, final int missCount,
      final List<KeyValuePage<DataRecord>> result) {
    final PageReference[] batch = missCount == misses.length
        ? misses
        : Arrays.copyOf(misses, missCount);
    final Page[] loaded = readDurableBatch(batch);
    int adopted = 0;
    try {
      for (; adopted < missCount; adopted++) {
        final Page loadedPage = loaded[adopted];
        if (!(loadedPage instanceof KeyValueLeafPage fragment)) {
          throw foreignKind(misses[adopted], loadedPage, "a record page");
        }
        assert missKeys[adopted].revision() == fragment.getRevision()
            : "Revision mismatch: key=" + missKeys[adopted].revision() + ", page=" + fragment.getRevision();
        // Atomic cache-or-store with guard (handles the race with other threads). If another thread
        // won, its instance is cached and guarded for us. When the cache answered from its up-front
        // probe the loader never ran, so the cache never saw ours and the close below is the only
        // release of its frame (production builds have no Cleaner fallback). Only when the loader ran
        // has the cache retired ours already — in the "published meanwhile wins" block of
        // ShardedPageCache.getOrLoadAndGuard when a mapping was published before the insert, or on
        // the miss path when the loaded page could not be guarded, which answers null here — and the
        // close is then a second, idempotent teardown.
        final KeyValueLeafPage cached = fragmentCache.getOrLoadAndGuard(misses[adopted], _ -> fragment);
        if (cached != fragment) {
          try {
            fragment.close();
          } catch (final Throwable loserCloseFailure) {
            if (cached != null) {
              try {
                cached.releaseGuard();
              } catch (final Throwable guardReleaseFailure) {
                addSuppressedSafely(loserCloseFailure, guardReleaseFailure);
              }
            }
            throw loserCloseFailure;
          }
        }
        // Never null: a non-null loader is answered with null only when the cache cannot guard the
        // page it loaded, and this one was just read and is private to this call, so no other holder
        // can have closed or orphaned it before the cache guards it. The sibling adoptions do check,
        // because their page arrives from a caller and may already be closed (adoptCanonicalHOTLeaf),
        // or because a cache without guard support leaves their answer null (adoptChainFragment).
        result.add(cached);
      }
    } catch (final RuntimeException | Error failure) {
      closeUnhandedPages(loaded, adopted, missCount, failure);
      throw failure;
    }
  }

  /**
   * The backend's batched read for a chain's durable references. A backend that answers the batch
   * form with nothing at all — a partial implementation, a test double stubbing only the scalar read
   * — gets the scalar reads the batch replaced, one per reference, so it still serves every load it
   * served before; a misaligned answer is a backend fault and is reported as one, with whatever it
   * returned retired rather than leaked. Real backends take neither branch: the contract is one page
   * per reference, input-aligned.
   */
  private Page[] readDurableBatch(final PageReference[] references) {
    return readNamedBatch(references, false);
  }

  /**
   * {@link #readDurableBatch(PageReference[], boolean)}, naming the page a failed batch cannot read.
   */
  private Page[] readNamedBatch(final PageReference[] references, final boolean hotFragments) {
    try {
      return readDurableBatch(references, hotFragments);
    } catch (final RuntimeException failure) {
      throw nameUnreadable(references, failure);
    }
  }

  private Page[] readDurableBatch(final PageReference[] references, final boolean hotFragments) {
    final Page[] batch = hotFragments
        ? pageReader.readHOTLeafFragments(references, resourceConfig)
        : pageReader.read(references, resourceConfig);
    final Page[] loaded = batch == null
        ? readOneByOne(references)
        : batch;
    if (loaded.length != references.length) {
      final SirixIOException misaligned =
          new SirixIOException("Backend returned " + loaded.length + " pages for " + references.length + " references");
      retireUnadoptedPages(loaded, 0, misaligned);
      throw misaligned;
    }
    openRows(loaded, references);
    return loaded;
  }

  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The failure
  // is rethrown.
  @SuppressWarnings("java:S1181")
  private Page[] readOneByOne(final PageReference[] references) {
    final Page[] pages = new Page[references.length];
    try {
      for (int i = 0; i < references.length; i++) {
        pages[i] = readPage(references[i]);
      }
    } catch (final RuntimeException | Error failure) {
      retireUnadoptedPages(pages, 0, failure);
      throw failure;
    }
    return pages;
  }

  /** Open the pages of rows among pages that nobody else knows yet. If one is damaged, all are retired. */
  // Sonar S1181: an Error must not leak what is released here, which no collector frees. The failure
  // is rethrown.
  @SuppressWarnings("java:S1181")
  private void openRows(final Page[] loaded, final PageReference[] references) {
    try {
      for (int i = 0; i < loaded.length; i++) {
        if (loaded[i] instanceof KeyValueLeafPage recordPage) {
          opened(recordPage, references[i]);
        }
      }
    } catch (final RuntimeException | Error failure) {
      retireUnadoptedPages(loaded, 0, failure);
      throw failure;
    }
  }

  /**
   * Advisory read-ahead for the fragments of a chain that are not resident in the fragment cache,
   * issued before the chain's first fragment is read so the device works on all of them at once.
   * Gated on the backend's batch (zero probes, zero syscalls on a backend without the primitive); not
   * on the intent log — fragment keys are committed offsets, valid for a writer's reader too. A
   * declined hint changes nothing: the pages read normally afterwards.
   */
  private void hintUncachedFragments(final List<PageFragmentKey> fragments) {
    if (recordPagePrefetchBatch == 0) {
      return;
    }
    final Cache<PageReference, KeyValueLeafPage> fragmentCache = resourceBufferManager.getRecordPageFragmentCache();
    final PageReference lookup = LOOKUP_REF.get();
    final int count = fragments.size();
    PageReference[] refs = fragmentHintScratch;
    if (refs == null || refs.length < count) {
      refs = new PageReference[count];
      fragmentHintScratch = refs;
    }
    int n = 0;
    for (int i = 0; i < count; i++) {
      final long key = fragments.get(i).key();
      lookup.setKey(key).setDatabaseId(databaseId).setResourceId(resourceId);
      if (fragmentCache.get(lookup) != null) {
        continue; // resident — nothing for the device to do
      }
      PageReference ref = refs[n];
      if (ref == null) {
        ref = refs[n] = new PageReference();
      }
      ref.setKey(key);
      n++;
    }
    if (n > 0) {
      try {
        pageReader.prefetch(refs, n);
      } catch (final SirixIOException e) {
        LOGGER.debug("Fragment prefetch declined: {}", e.getMessage());
      }
    }
  }

  /**
   * Advisory read-ahead for durable references this transaction is about to read one by one (owned
   * fragments, regions-only fragments). Same gate and failure contract as
   * {@link #hintUncachedFragments}.
   */
  private void hintDurableReferences(final PageReference[] references, final int count) {
    if (recordPagePrefetchBatch == 0 || count <= 0) {
      return;
    }
    try {
      pageReader.prefetch(references, count);
    } catch (final SirixIOException e) {
      LOGGER.debug("Page prefetch declined: {}", e.getMessage());
    }
  }

  /**
   * Thread-local scratch PageReference used as a cache-lookup key on the fast path.
   * ConcurrentHashMap.get only needs an object with matching hashCode/ equals — it never stores the
   * passed-in key. Allocating a fresh PageReference per cache hit was 21% of all allocations
   * (async-profiler alloc mode). On cache miss we still allocate a fresh PageReference for insertion
   * so each cache entry owns a stable key.
   */
  private static final ThreadLocal<PageReference> LOOKUP_REF = ThreadLocal.withInitial(PageReference::new);

  /**
   * Get the page reference which points to the right subtree (nodes, path summary nodes, CAS index
   * nodes, Path index nodes or Name index nodes).
   *
   * @param revisionRoot {@link RevisionRootPage} instance
   * @param indexType the index type
   * @param index the index to use
   */
  @Nullable
  PageReference getPageReference(final RevisionRootPage revisionRoot, final IndexType indexType, final int index) {
    assert revisionRoot != null;
    validateKeyedTrieRoute(this, indexType, index);
    // $CASES-OMITTED$
    return switch (indexType) {
      case DOCUMENT -> revisionRoot.getIndirectDocumentIndexPageReference();
      case RECORD_TO_REVISIONS -> revisionRoot.getIndirectRecordToRevisionsIndexPageReference();
      case DEWEYID_TO_RECORDID -> getDeweyIDPage(revisionRoot).getIndirectPageReference();
      case CAS, PATH -> throw new IllegalArgumentException(indexType + " secondary indexes use HOT storage");
      case NAME -> getNamePage(revisionRoot).getNameDictionaryReference(databaseType(), index);
      case PATH_SUMMARY -> getPathSummaryPage(revisionRoot).getIndirectPageReference(index);
      case VECTOR -> hasVectorPage(revisionRoot)
          ? getVectorPage(revisionRoot).getIndirectPageReference(index)
          : null;
      case VALUE -> {
        final ValuePage valuePage = getValuePage(revisionRoot);
        yield valuePage == null
            ? null
            : valuePage.getSubTrieReference(index);
      }
      case PROJECTION, VALIDTIME, TEMPORAL_AGGREGATE, CHANGE_LOG ->
        throw new IllegalArgumentException(indexType + " indexes use HOT storage");
      default ->
        throw new IllegalStateException("Only defined for node, path summary, text value and attribute value pages!");
    };
  }

  /** The page with the roots of the vector indexes is written with the first index of a resource. */
  private static boolean hasVectorPage(final RevisionRootPage revisionRoot) {
    final PageReference reference = requireNonNull(revisionRoot.getVectorPageReference());
    return reference.getKey() != Constants.NULL_ID_LONG || reference.getLogKey() != Constants.NULL_ID_INT;
  }

  /**
   * Dereference indirect page reference.
   *
   * @param reference reference to dereference
   * @return dereferenced page
   * @throws SirixIOException if something odd happens within the creation process
   * @throws NullPointerException if {@code reference} is {@code null}
   */
  @Override
  public IndirectPage dereferenceIndirectPageReference(final PageReference reference) {
    try {
      return (IndirectPage) loadPage(reference);
    } catch (final ClassCastException foreignKind) {
      throw UnreadablePage.named(resourceConfig, reference.getKey(), foreignKind);
    }
  }

  /**
   * Find reference pointing to leaf page of an indirect tree.
   *
   * @param startReference start reference pointing to the indirect tree
   * @param pageKey key to look up in the indirect tree
   * @return reference denoted by key pointing to the leaf page
   * @throws SirixIOException if an I/O error occurs
   */
  @Nullable
  @Override
  public PageReference getReferenceToLeafOfSubtree(final PageReference startReference, final long pageKey,
      final int indexNumber, final IndexType indexType, final RevisionRootPage revisionRootPage) {
    assertNotClosed();
    validateKeyedTrieRoute(this, indexType, indexNumber);
    return keyedTrieReader.getReferenceToLeafOfSubtree(this, uberPage, startReference, pageKey, indexNumber, indexType,
        revisionRootPage);
  }

  @Override
  public long pageKey(final long recordKey, final IndexType indexType) {
    assertNotClosed();

    return switch (indexType) {
      case PATH_SUMMARY -> recordKey >> Constants.PATHINP_REFERENCE_COUNT_EXPONENT;
      case REVISIONS -> recordKey >> Constants.UBPINP_REFERENCE_COUNT_EXPONENT;
      case DOCUMENT, NAME, VECTOR, VALUE -> recordKey >> Constants.INP_REFERENCE_COUNT_EXPONENT;
      case PATH, CAS, PROJECTION, VALIDTIME, TEMPORAL_AGGREGATE, CHANGE_LOG ->
        throw new IllegalArgumentException(indexType + " indexes use HOT storage");
      default -> recordKey >> Constants.NDP_NODE_COUNT_EXPONENT;
    };
  }

  /**
   * Fast-path page key computation for DOCUMENT index type. Skips assertNotClosed() and the IndexType
   * switch — inlines the DOCUMENT case directly.
   *
   * @param recordKey the record key
   * @return the page key
   */
  public long pageKeyDocument(final long recordKey) {
    return recordKey >> Constants.INP_REFERENCE_COUNT_EXPONENT;
  }

  @Override
  public int getCurrentMaxIndirectPageTreeLevel(final IndexType indexType, final int index,
      final RevisionRootPage revisionRootPage) {
    validateKeyedTrieRoute(this, indexType, index);
    final int maxLevel;
    final RevisionRootPage currentRevisionRootPage = revisionRootPage == null
        ? rootPage
        : revisionRootPage;

    // $CASES-OMITTED$
    maxLevel = switch (indexType) {
      case REVISIONS -> throw new IllegalStateException();
      case DOCUMENT -> currentRevisionRootPage.getCurrentMaxLevelOfDocumentIndexIndirectPages();
      case RECORD_TO_REVISIONS -> currentRevisionRootPage.getCurrentMaxLevelOfRecordToRevisionsIndexIndirectPages();
      case CAS, PATH -> throw new IllegalArgumentException(indexType + " secondary indexes use HOT storage");
      case NAME -> getNamePage(currentRevisionRootPage).getCurrentMaxLevelOfIndirectPages(index);
      case PATH_SUMMARY -> getPathSummaryPage(currentRevisionRootPage).getCurrentMaxLevelOfIndirectPages(index);
      case DEWEYID_TO_RECORDID -> getDeweyIDPage(currentRevisionRootPage).getCurrentMaxLevelOfIndirectPages();
      case VECTOR -> getVectorPage(currentRevisionRootPage).getCurrentMaxLevelOfIndirectPages(index);
      case VALUE -> {
        final ValuePage valuePage = getValuePage(currentRevisionRootPage);
        yield valuePage == null
            ? 0
            : valuePage.getHeight(index);
      }
      case PROJECTION, VALIDTIME, TEMPORAL_AGGREGATE, CHANGE_LOG ->
        throw new IllegalArgumentException(indexType + " indexes use HOT storage");
    };

    return maxLevel;
  }

  @Override
  public RevisionRootPage getActualRevisionRootPage() {
    assertNotClosed();
    return rootPage;
  }

  @Override
  public String toString() {
    return ToStringHelper.of(this)
                         .add("Session", resourceSession)
                         .add("PageReader", pageReader)
                         .add("UberPage", uberPage)
                         .add("RevRootPage", rootPage)
                         .toString();
  }

  /**
   * Close the current page guard if one is active. Should be called before fetching a different page
   * or when transaction closes.
   * <p>
   * Package-private to allow NodeStorageEngineWriter to release guards before TIL operations.
   */
  void closeCurrentPageGuard() {
    // One exchange decides whether this thread or a session close on another one gives the guard back.
    final KeyValueLeafPage page = guardedPage == null
        ? null
        : (KeyValueLeafPage) GUARDED_PAGE_VH.getAndSet(this, (KeyValueLeafPage) null);
    if (page != null) {
      guardedRows = null;
      PageGuard.release(page);
    }
  }

  /**
   * Hold the guard that the caller has on the page that is read next, and give the previous one back. A session may call
   * {@link #close()} on another thread; it sets its latch before it takes the guard, and this method
   * stores the guard before it looks at the latch. So at least one of them gives it back. The
   * exchange is the fence between the two.
   */
  private void holdPageGuard(final KeyValueLeafPage page) {
    final KeyValueLeafPage previous = (KeyValueLeafPage) GUARDED_PAGE_VH.getAndSet(this, page);
    guardedRows = null;
    if (previous != null) {
      PageGuard.release(previous);
    }
    if (closeInitiated) {
      closeCurrentPageGuard();
      throw new IllegalStateException("Transaction is already closed.");
    }
  }

  /**
   * Get the page that the current page guard is protecting. Used by NodeStorageEngineWriter for
   * acquiring additional guards on the current page.
   *
   * @return the current page, or null if no page is currently guarded
   */
  public KeyValueLeafPage getCurrentPage() {
    return guardedPage;
  }

  /**
   * Leave the place in a page of rows at which this reader read its last record to the caller. This reader makes itself
   * another one when it reads a record from rows again; most readers of one cursor never do.
   */
  public RowRecord handOverRowRecord() {
    final RowRecord given = rowRecord;
    rowRecord = null;
    guardedRows = null; // whoever finds rows there expects a place in them
    return given == null
        ? new RowRecord()
        : given;
  }

  /**
   * Leave the guard on {@link #getCurrentPage()} to the caller, who keeps the record read from it and
   * MUST release the guard with {@link PageGuard#release}. This reader holds no page afterwards.
   *
   * @return {@code false} if there is no guard to take over, because a session was closed on another thread
   */
  public boolean handOverCurrentPageGuard() {
    guardedRows = null;
    return GUARDED_PAGE_VH.getAndSet(this, (KeyValueLeafPage) null) != null;
  }

  @Override
  public RecordPageGuard preserveRecordPageGuard() {
    assertNotClosed();
    final KeyValueLeafPage saved = (KeyValueLeafPage) GUARDED_PAGE_VH.getAndSet(this, (KeyValueLeafPage) null);
    guardedRows = null;
    return () -> {
      try {
        closeCurrentPageGuard();
      } finally {
        GUARDED_PAGE_VH.setVolatile(this, saved);
        if (closeInitiated) { // as holdPageGuard, but nothing is read next, so nothing is refused
          closeCurrentPageGuard();
        }
      }
    };
  }

  @Override
  public void close() {
    if (!CLOSE_INITIATED_VH.compareAndSet(this, false, true)) {
      return;
    }
    if (!isClosed) {
      // Unconditional, because a plain look at the field could come before the latch is set.
      final KeyValueLeafPage guarded = (KeyValueLeafPage) GUARDED_PAGE_VH.getAndSet(this, (KeyValueLeafPage) null);
      guardedRows = null;
      if (guarded != null) {
        PageGuard.release(guarded);
      }
      dropRowsInHand();

      // Deregister from epoch tracker (allow eviction of pages from this revision)
      if (resourceSession != null) {
        resourceSession.getRevisionEpochTracker().deregister(epochTicket);
      }

      if (trxIntentLog == null) {
        pageReader.close();
      }

      // Drop this reader from the session's bookkeeping, unconditionally and by identity.
      //
      // This used to be gated on "no node transaction carries my id" — a check across two
      // then-independent id spaces: trxId is a storage engine id, while getNodeReadTrxByTrxId
      // consults the node transaction map. The two counters advanced in lockstep for a
      // read-only workload, so the gate was a false positive on EVERY beginNodeReadOnlyTrx
      // close and the entry was never removed; conversely a writer-bound reader (whose node
      // transaction had just been unregistered) passed the gate and removed an unrelated live
      // reader that happened to hold the same number. Ids are now drawn from one session-wide
      // counter and the removal below is identity-scoped, so neither is expressible: a reader
      // that is closing is not running, and only its own entry can go.
      if (resourceSession != null) {
        resourceSession.closePageReadTransaction(trxId, this);
      }

      // Drop most-recent slot references. They are UNGUARDED references to SHARED cache
      // instances — this transaction holds no pin on them (the only guard it owns is
      // guardedPage, released above), so there is nothing to release and closing them
      // here would free pages other transactions are still using (see setMostRecentPage).
      mostRecentDocumentPage = null;
      mostRecentRecordToRevisionsPage = null;
      mostRecentDeweyIdPage = null;
      mostRecentNamePages = null;
      mostRecentValuePages = null;
      // PATH_SUMMARY handled separately below (has special bypass logic)

      // Handle PATH_SUMMARY bypassed pages for write transactions (they're not in cache)
      if (pathSummaryRecordPage != null && trxIntentLog != null) {
        if (!pathSummaryRecordPage.page.isClosed()) {
          // closeCurrentPageGuard() above normally released this page's guard, but it only ever held
          // ONE guard — anything else that guarded this bypassed page is still holding. retire() so
          // the frame is freed here when unguarded and at the last release otherwise, instead of
          // close() silently declining and leaking it.
          pathSummaryRecordPage.page.retire();
        }
      }

      // Every bypass-loaded PATH_SUMMARY page, including ones whose slot was invalidated or
      // overwritten earlier — nothing else ever owned them, so this is their only teardown. retire()
      // is idempotent, so the one still in the slot above is unaffected.
      if (bypassLoadedPathSummaryPages != null) {
        for (final KeyValueLeafPage bypassed : bypassLoadedPathSummaryPages) {
          if (!bypassed.isClosed()) {
            bypassed.retire();
          }
        }
        bypassLoadedPathSummaryPages = null;
        bypassLoadedPathSummaryPagesSweepAt = MIN_BYPASS_PAGE_SWEEP_SIZE;
      }

      // CRITICAL FIX: Clear all mostRecent*Page fields to drop hard references
      // This allows GC to collect the pages if they are closed and not referenced elsewhere
      mostRecentDocumentPage = null;
      mostRecentRecordToRevisionsPage = null;
      mostRecentDeweyIdPage = null;
      pathSummaryRecordPage = null;
      mostRecentNamePages = null;
      mostRecentValuePages = null;
      namesByOffset = null;
      namePage = null;

      isClosed = true;
      final StorageEngineReader derived = derivedIndexReader;
      derivedIndexReader = null;
      if (derived != null) {
        derived.close();
      }
    }
  }

  @Override
  public long getNameCount(final int key, final NodeKind kind) {
    assertNotClosed();
    final Names names = alreadyBuiltNames(kind);
    return names != null
        ? names.getCount(key)
        : namePage().getCount(key, kind, this);
  }

  @Override
  public boolean isClosed() {
    return isClosed;
  }

  @Override
  public int getRevisionNumber() {
    assertNotClosed();
    return rootPage.getRevision();
  }

  /**
   * The revision this reader was opened for. Unlike {@link #getRevisionNumber()} it can be asked of a
   * reader that another thread is closing.
   */
  public int getOpenedRevision() {
    return revisionNumber;
  }

  @Override
  public Reader getReader() {
    assertNotClosed();
    return pageReader;
  }

  @Override
  public CommitCredentials getCommitCredentials() {
    assertNotClosed();
    return rootPage.getCommitCredentials();
  }

  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  @Override
  public @Nullable HOTLeafPage getHOTLeafPage(IndexType indexType, int indexNumber) {
    assertNotClosed();

    // CRITICAL: Use getActualRevisionRootPage() to get the current revision root,
    // which for write transactions is the NEW revision root page where HOT pages are stored.
    // Using the old 'rootPage' field would fail for write transactions because the HOT
    // pages are stored against the new revision's PathPage/CASPage/NamePage references.
    final RevisionRootPage actualRootPage = getActualRevisionRootPage();

    // Get the root reference for the index
    final PageReference rootRef = switch (indexType) {
      case PATH -> {
        final PathPage pathPage = getPathPage(actualRootPage);
        yield pathPage == null
            ? null
            : pathPage.getIndexReference(indexNumber);
      }
      case CAS -> {
        final CASPage casPage = getCASPage(actualRootPage);
        yield casPage == null
            ? null
            : casPage.getIndexReference(indexNumber);
      }
      case NAME -> {
        final NamePage namePage = getNamePage(actualRootPage);
        yield namePage == null
            ? null
            : namePage.getIndexReference(databaseType(), indexNumber);
      }
      case PROJECTION -> {
        final ProjectionIndexPage projPage = getProjectionIndexPage(actualRootPage);
        yield projPage == null
            ? null
            : projPage.getIndexReference(indexNumber);
      }
      case VALIDTIME -> {
        final ValidTimeIndexPage vtPage = getValidTimeIndexPage(actualRootPage);
        yield vtPage == null
            ? null
            : vtPage.getIndexReference(indexNumber);
      }
      case TEMPORAL_AGGREGATE -> {
        final TemporalAggregateIndexPage vtPage = getTemporalAggregateIndexPage(actualRootPage);
        yield vtPage == null
            ? null
            : vtPage.getIndexReference(indexNumber);
      }
      case CHANGE_LOG -> {
        final ChangeLogIndexPage vtPage = getChangeLogIndexPage(actualRootPage);
        yield vtPage == null
            ? null
            : vtPage.getIndexReference(indexNumber);
      }
      default -> null;
    };

    if (rootRef == null) {
      return null;
    }

    // FIRST: Check transaction log for uncommitted pages (write transactions)
    // This must be checked before anything else since uncommitted pages won't
    // be on the reference or in the buffer cache
    if (trxIntentLog != null) {
      final PageContainer container = trxIntentLog.get(rootRef);
      if (container != null) {
        // Try modified first (the one being written to), then complete
        Page modified = container.getModified();
        if (modified instanceof HOTLeafPage hotLeaf) {
          return hotLeaf;
        }
        Page complete = container.getComplete();
        if (complete instanceof HOTLeafPage hotLeaf) {
          return hotLeaf;
        }
      }
    }

    // For uncommitted pages with no disk key, we're done
    if (rootRef.getKey() < 0) {
      return null;
    }

    // Build canonical cache key (logKey=-1) so writes and reads use the same key
    final PageReference cacheKey =
        new PageReference().setKey(rootRef.getKey()).setDatabaseId(getDatabaseId()).setResourceId(getResourceId());

    final HOTLeafPage cached = handoffCachedHOTLeaf(resourceBufferManager.getHOTLeafPageCache(), cacheKey, rootRef);
    if (cached != null) {
      return cached;
    }

    final Page loadedPage = readPage(rootRef);
    if (loadedPage instanceof HOTLeafPage hotLeaf) {
      return loadHOTLeafPageWithVersioning(rootRef, cacheKey, rootRef, hotLeaf);
    }
    if (loadedPage instanceof HOTIndirectPage) {
      return null; // the root is not a leaf
    }
    throw wrongKind(rootRef, loadedPage, "a HOT page");
  }

  /**
   * Load a HOTLeafPage from storage with proper versioning fragment combining.
   *
   * <p>
   * For FULL versioning, the already-loaded page is complete — no additional I/O needed. For
   * INCREMENTAL/DIFFERENTIAL/SLIDING_SNAPSHOT, loads additional fragments and combines.
   * </p>
   *
   * <p>
   * The fragment chain ({@link PageReference#getPageFragments()}) is read from {@code chainRef} — the
   * real index-root reference — NOT from {@code cacheKey}. The canonical {@code cacheKey} carries no
   * chain, so passing it for fragment lookup would silently drop every older revision's delta
   * fragment and lose all historical entries.
   * </p>
   *
   * @param chainRef the index-root reference carrying the prior-fragment chain
   * @param cacheKey the canonical key (logKey=-1) used to store the combined page in the cache
   * @param handoffReference caller-visible reference swizzled while the canonical page is guarded
   * @param firstPage the already-loaded newest fragment (avoids a redundant SSD read)
   * @return the combined HOTLeafPage, or null if not found
   */
  private @Nullable HOTLeafPage loadHOTLeafPageWithVersioning(PageReference chainRef, PageReference cacheKey,
      PageReference handoffReference, HOTLeafPage firstPage) {
    return loadHOTLeafPageWithVersioning(chainRef, cacheKey, handoffReference, firstPage, false);
  }

  private @Nullable HOTLeafPage loadHOTLeafPageWithVersioning(final PageReference chainRef,
      final PageReference cacheKey, final PageReference handoffReference, final HOTLeafPage firstPage,
      final boolean retainLeafGuard) {
    final VersioningType versioningType = resourceConfig.versioningType;
    final int revsToRestore = resourceConfig.maxNumberOfRevisionsToRestore;

    if (versioningType == VersioningType.FULL) {
      try {
        requireChecksumList(chainRef, firstPage.getOlderFragmentChecksums());
      } catch (final RuntimeException refused) {
        retireUnadoptedPage(firstPage, refused);
        throw refused;
      }
      return adoptCompleteHOTLeaf(cacheKey, handoffReference, firstPage, retainLeafGuard);
    }

    final List<HOTLeafPage> fragments = loadHOTPageFragments(chainRef, firstPage);
    if (fragments.isEmpty()) {
      firstPage.retire();
      return null;
    }

    // The chain fragments are guarded cache entries — release, never close (see
    // releaseHOTLeafFragments). combinedPage may BE the first fragment (single-fragment /
    // complete-dump fast paths), in which case it stays open for the caller and the cache below.
    // The release must happen even if combining throws, or the guards pin their cache entries
    // permanently; a null combinedPage then simply means nothing is kept open.
    final HOTLeafPage combinedPage;
    try {
      combinedPage = versioningType.combineHOTLeafPages(fragments, revsToRestore, this);
    } catch (final Throwable combinationFailure) {
      try {
        releaseHOTLeafFragments(fragments, null);
      } catch (final Throwable releaseFailure) {
        addSuppressedSafely(combinationFailure, releaseFailure);
      }
      throw combinationFailure;
    }

    try {
      releaseHOTLeafFragments(fragments, combinedPage);
    } catch (final Throwable releaseFailure) {
      if (combinedPage != null) {
        try {
          combinedPage.retire();
        } catch (final Throwable retirementFailure) {
          addSuppressedSafely(releaseFailure, retirementFailure);
        }
      }
      throw releaseFailure;
    }

    return adoptCompleteHOTLeaf(cacheKey, handoffReference, combinedPage, retainLeafGuard);
  }

  private @Nullable HOTLeafPage adoptCompleteHOTLeaf(final PageReference cacheKey, final PageReference handoffReference,
      final @Nullable HOTLeafPage incoming, final boolean retainLeafGuard) {
    final HOTLeafPage complete = adoptCanonicalHOTLeaf(resourceBufferManager.getHOTLeafPageCache(), cacheKey,
        handoffReference, incoming, retainLeafGuard);
    try {
      if (complete != null && trxIntentLog == null && resourceConfig.versioningType != VersioningType.FULL
          && !handoffReference.getPageFragments().isEmpty()) {
        resourceBufferManager.getHOTMiniPageCache().discard(cacheKey);
      }
      return complete;
    } catch (final RuntimeException | Error failure) {
      if (complete != null && retainLeafGuard) {
        try {
          complete.releaseGuard();
        } catch (final RuntimeException | Error releaseFailure) {
          addSuppressedSafely(failure, releaseFailure);
        }
      }
      throw failure;
    }
  }

  /**
   * Atomically adopt a freshly decoded/combined HOT leaf or return the live canonical instance that
   * another loader already published for the same durable key.
   *
   * <p>
   * The guarded cache primitive keeps the winner live through identity selection, loser cleanup, and
   * swizzle handoff. The guard is always released before returning to the existing optimistic HOT
   * API. A different winner means the incoming page was never published and must be retired here.
   * EmptyCache is explicit caller ownership: nothing is published and no guard is needed.
   * </p>
   *
   * <p>
   * If cache admission fails after partial publication, exact instance removal precedes retirement so
   * no mapping can expose a retired frame.
   * </p>
   */
  static @Nullable HOTLeafPage adoptCanonicalHOTLeaf(final Cache<PageReference, HOTLeafPage> cache,
      final PageReference cacheKey, final PageReference handoffReference, final @Nullable HOTLeafPage incoming) {
    return adoptCanonicalHOTLeaf(cache, cacheKey, handoffReference, incoming, false);
  }

  /** Transfer the cache's guard without opening a publication-to-reader eviction window. */
  static @Nullable HOTLeafPage adoptCanonicalHOTLeaf(final Cache<PageReference, HOTLeafPage> cache,
      final PageReference cacheKey, final PageReference handoffReference, final @Nullable HOTLeafPage incoming,
      final boolean retainLeafGuard) {
    requireNonNull(cache);
    requireNonNull(cacheKey);
    requireNonNull(handoffReference);
    if (incoming == null) {
      return null;
    }

    if (cache instanceof EmptyCache<?, ?>) {
      if (incoming.isClosed() || (retainLeafGuard && !incoming.acquireGuard())) {
        incoming.retire();
        return null;
      }
      boolean handedOff = false;
      try {
        handoffReference.setPage(incoming);
        handedOff = true;
        return incoming;
      } finally {
        if (retainLeafGuard && !handedOff) {
          incoming.releaseGuard();
        }
      }
    }

    final HOTLeafPage canonical;
    try {
      canonical = cache.getOrLoadAndGuard(cacheKey, _ -> incoming);
    } catch (final Throwable adoptionFailure) {
      detachAndRetireHOTLeaf(cache, incoming, adoptionFailure);
      throw adoptionFailure;
    }

    if (canonical == null) {
      // The cache did not admit this instance: it was closed already, or the cache retired it when
      // its guard could not be acquired. The teardown below is a second, idempotent one kept as a
      // safeguard.
      detachAndRetireHOTLeaf(cache, incoming, null);
      return null;
    }

    boolean handedOff = false;
    try {
      if (canonical != incoming) {
        // Another instance won the key. When the cache answered from its up-front probe the loader
        // never ran, so the cache never saw ours and this retire is the only release of its frame.
        // Only when the loader ran and a mapping was published before the insert has the cache
        // retired ours already, in the "published meanwhile wins" block of
        // ShardedPageCache.getOrLoadAndGuard, and this retire is then a second, idempotent
        // teardown.
        incoming.retire();
      }
      handoffReference.setPage(canonical);
      handedOff = true;
      return canonical;
    } finally {
      if (!retainLeafGuard || !handedOff) {
        canonical.releaseGuard();
      }
    }
  }

  /** Guard a cache hit through its swizzle handoff, then return to the optimistic HOT API. */
  private static @Nullable HOTLeafPage handoffCachedHOTLeaf(final Cache<PageReference, HOTLeafPage> cache,
      final PageReference cacheKey, final PageReference handoffReference) {
    return handoffCachedHOTLeaf(cache, cacheKey, handoffReference, false);
  }

  private static @Nullable HOTLeafPage handoffCachedHOTLeaf(final Cache<PageReference, HOTLeafPage> cache,
      final PageReference cacheKey, final PageReference handoffReference, final boolean retainLeafGuard) {
    if (cache instanceof EmptyCache<?, ?>) {
      return null;
    }
    final HOTLeafPage cached = cache.getAndGuard(cacheKey);
    if (cached == null) {
      return null;
    }
    boolean handedOff = false;
    try {
      handoffReference.setPage(cached);
      handedOff = true;
      return cached;
    } finally {
      if (!retainLeafGuard || !handedOff) {
        cached.releaseGuard();
      }
    }
  }

  /** Best-effort exact detachment followed by mandatory candidate retirement. */
  private static void detachAndRetireHOTLeaf(final Cache<PageReference, HOTLeafPage> cache, final HOTLeafPage candidate,
      final @Nullable Throwable primaryFailure) {
    Throwable cleanupFailure = null;
    try {
      cache.removePage(candidate);
    } catch (final Throwable detachmentFailure) {
      cleanupFailure = detachmentFailure;
    }
    try {
      candidate.retire();
    } catch (final Throwable retirementFailure) {
      if (cleanupFailure == null) {
        cleanupFailure = retirementFailure;
      } else {
        addSuppressedSafely(cleanupFailure, retirementFailure);
      }
    }

    if (primaryFailure != null) {
      if (cleanupFailure != null) {
        addSuppressedSafely(primaryFailure, cleanupFailure);
      }
      return;
    }
    if (cleanupFailure instanceof RuntimeException runtimeFailure) {
      throw runtimeFailure;
    }
    if (cleanupFailure instanceof Error error) {
      throw error;
    }
    if (cleanupFailure != null) {
      throw new IllegalStateException("Failed to detach and retire an unadopted HOT leaf", cleanupFailure);
    }
  }

  /**
   * Load all HOTLeafPage fragments for versioning reconstruction.
   *
   * <p>
   * Accepts the already-loaded first page to eliminate a redundant SSD read. Additional fragments are
   * loaded sequentially from the versioning chain.
   * </p>
   *
   * <p>
   * <b>An empty result means "there is no prior fragment", never "the window could not be read".</b>
   * This window is the WRITE path's input: {@code combineHOTLeafPagesForModification} carries the
   * aging fragment's still-live entries (SLIDING_SNAPSHOT) or re-emits the prior cumulative delta
   * (DIFFERENTIAL) from it, and then rotates the chain REGARDLESS. Both carry-forwards no-op on an
   * empty window, so degrading a read failure to {@code List.of()} committed a sparse fragment
   * without the entries it was required to carry, and dropped the fragment that still held them —
   * silent, permanent data loss with no exception and no log. A failure therefore propagates; the
   * commit aborts instead.
   *
   * @param chainRef the index-root reference carrying the prior-fragment chain
   * @return the window, newest first, of exactly {@code 1 + chainRef.getPageFragments().size()}
   *         fragments; empty only when {@code chainRef} has no durable key yet
   * @throws SirixIOException naming the page (FMT-248) if a fragment cannot be read, is not a
   *         {@link HOTLeafPage}, or carries another revision
   */
  @Override
  public List<HOTLeafPage> loadHOTLeafFragments(final PageReference chainRef) {
    if (chainRef.getKey() < 0) {
      return List.of(); // nothing written yet — genuinely no prior fragment to carry forward
    }
    final Page first = readPage(chainRef);
    if (!(first instanceof HOTLeafPage firstPage)) {
      // A corrupt or mis-swizzled offset: refuse to carry forward from an unreadable window.
      throw wrongKind(chainRef, first, "a HOT leaf page");
    }
    return loadHOTPageFragments(chainRef, firstPage);
  }

  private List<HOTLeafPage> loadHOTPageFragments(PageReference chainRef, HOTLeafPage firstPage) {
    // Check if there are additional fragments to load
    final List<PageFragmentKey> pageFragments = chainRef.getPageFragments();
    final List<HOTLeafPage> fragments = new ArrayList<>(1 + pageFragments.size());
    fragments.add(firstPage);

    try {
      final long[] checksums = firstPage.getOlderFragmentChecksums();
      requireChecksumList(chainRef, checksums);
      if (pageFragments.isEmpty()) {
        return fragments;
      }
      // Load additional fragments from the versioning chain
      loadChainFragmentsGuarded(pageFragments, checksums, fragments);
    } catch (final Throwable loadFailed) {
      // A read failing part way through leaves the window unreachable by the caller, so nothing
      // would ever release the guards taken for the fragments already loaded — and a permanently
      // guarded entry can never be evicted, pinning its off-heap slot for the JVM's lifetime.
      // Release exactly what this call acquired (elements >= 1) and let the failure propagate.
      // Throwable, not RuntimeException: the read this guards against allocates, and allocator
      // exhaustion surfaces as OutOfMemoryError — an Error — so a RuntimeException-only catch would
      // miss the very case it exists for.
      try {
        releaseHOTLeafFragments(fragments, null);
      } catch (final Throwable releaseFailure) {
        addSuppressedSafely(loadFailed, releaseFailure);
      }
      throw loadFailed;
    }

    // The window's completeness is the contract every caller indexes against (element 0 = newest,
    // last = the fragment about to age out), so state it here rather than trusting the loop.
    assert fragments.size() == 1 + pageFragments.size()
        : "HOT fragment window is " + fragments.size() + " long, expected " + (1 + pageFragments.size());
    return fragments;
  }

  /**
   * Load the chain fragments of a HOT leaf window through
   * {@link BufferManager#getHOTLeafFragmentCache()}, GUARDED, appending them to {@code fragments} in
   * chain order.
   *
   * <p>
   * Every key of the chain is known before the first read, so the window is loaded in TWO passes
   * rather than one synchronous read per fragment: a guarded probe of the fragment cache for every
   * key, then ONE {@link Reader#read(PageReference[], ResourceConfiguration)} for every miss — the
   * backend coalesces adjacent fragments and hints the whole batch before its first pread, so the
   * misses' device round trips overlap instead of queueing behind each other. Each loaded page is
   * then adopted exactly as the scalar load adopted it (below).
   * </p>
   *
   * <p>
   * Chain fragments are re-read by every commit that copy-on-writes the same leaf while the
   * versioning window still spans them — under the default SLIDING_SNAPSHOT with
   * {@code revsToRestore=3} that is essentially every commit of a hot leaf. Reading them straight off
   * {@code pageReader} made the write path pay a synchronous, uncached page read per fragment per
   * commit where it previously did no I/O at all.
   * </p>
   *
   * <p>
   * Scope, precisely: this caches the CHAIN fragments only. Element 0 of a window is the page at
   * {@code reference.getKey()}, which its caller reads fresh and owns, so at the default chain cap
   * the steady-state cost goes from three reads per commit to two rather than to one. Caching element
   * 0 as well would need it to stop being caller-owned — it can become the combined page and is then
   * handed to {@code getHOTLeafPageCache()}, so one instance would sit in two caches.
   * </p>
   *
   * <p>
   * Fragments are treated as immutable at a given offset, which holds only while the data file is
   * append-only. Truncation (rollback / crash recovery) REUSES offsets, so both
   * {@code BufferManagerImpl.clearCachesForDatabase} and {@code clearCachesForResource} must drop
   * this cache — otherwise a reused offset serves pre-truncation bytes into a live merge.
   * </p>
   *
   * <p>
   * Every published page is guarded, whether or not it was adopted by the cache, so callers have ONE
   * lifetime rule (release exactly once — see {@link #releaseHOTLeafFragments}). When the cache
   * cannot adopt a page (a guard-less {@code EmptyCache}, or a lost adoption race) the page is
   * guarded and immediately orphaned, so the caller's release drops the last guard and frees its
   * off-heap slot right there. Every guarded page reaches {@code fragments} BEFORE any header is
   * validated: a corrupt metadata/header pair must fail closed, and the caller's catch can release
   * only pages reachable from that list. If loading itself fails, this method releases exactly the
   * guards it took and retires every page the batch read but nobody adopted.
   * </p>
   *
   * @param pageFragments the chain keys, newest first
   * @param checksums the list of the newest fragment: one checksum for each of {@code pageFragments}
   * @param fragments the cleanup-owned window; element 0 is the caller's first page
   * @throws SirixIOException naming the page (FMT-248) when a fragment is absent, not a HOT leaf, or
   *         carries another revision
   */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private void loadChainFragmentsGuarded(final List<PageFragmentKey> pageFragments, final long @Nullable [] checksums,
      final List<HOTLeafPage> fragments) {
    final int count = pageFragments.size();
    final Cache<PageReference, HOTLeafPage> fragmentCache = resourceBufferManager.getHOTLeafFragmentCache();
    final HOTLeafPage[] window = new HOTLeafPage[count];
    PageReference[] misses = null;
    int[] missIndex = null;
    int missCount = 0;
    try {
      for (int i = 0; i < count; i++) {
        final long fragmentKey = pageFragments.get(i).key();
        // The probe cannot be retained by the cache; only a miss allocates the owned key that the
        // batch read and the adoption keep.
        final HOTLeafPage cached = probeGuardedFragment(fragmentCache,
            LOOKUP_REF.get().setKey(fragmentKey).setDatabaseId(databaseId).setResourceId(resourceId));
        if (cached != null) {
          window[i] = cached;
          continue;
        }
        if (misses == null) {
          misses = new PageReference[count - i];
          missIndex = new int[count - i];
        }
        missIndex[missCount] = i;
        misses[missCount++] = new PageReference().setToFragment(pageFragments.get(i), checksums[i])
                                                 .setDatabaseId(databaseId)
                                                 .setResourceId(resourceId);
      }
      if (missCount > 0) {
        final PageReference[] batch = missCount == misses.length
            ? misses
            : Arrays.copyOf(misses, missCount);
        final Page[] loaded = readNamedBatch(batch, true);
        for (int m = 0; m < missCount; m++) {
          final Page page = loaded[m];
          loaded[m] = null; // ownership moves to the adoption below
          try {
            window[missIndex[m]] = adoptChainFragment(fragmentCache, misses[m], page);
          } catch (final Throwable adoptionFailure) {
            retireUnadoptedPages(loaded, m + 1, adoptionFailure);
            throw adoptionFailure;
          }
        }
      }
    } catch (final Throwable failure) {
      // Nothing of the window has reached the caller's list yet: release exactly what this call
      // guarded. Throwable, not RuntimeException: the reads above allocate, and allocator exhaustion
      // surfaces as OutOfMemoryError.
      for (final HOTLeafPage guarded : window) {
        if (guarded != null) {
          try {
            guarded.releaseGuard();
          } catch (final Throwable releaseFailure) {
            addSuppressedSafely(failure, releaseFailure);
          }
        }
      }
      throw failure;
    }
    // Publish every guarded page into the cleanup-owned list first, then validate in chain order.
    for (final HOTLeafPage hotFragment : window) {
      if (hotFragment != null) {
        fragments.add(hotFragment);
      }
    }
    for (int i = 0; i < count; i++) {
      final PageFragmentKey fragmentKey = pageFragments.get(i);
      final HOTLeafPage hotFragment = window[i];
      if (hotFragment == null) {
        // A SHORT window is worse than none: carryForwardAgingHOTEntries takes the LAST element as
        // the fragment about to age out, so a skipped fragment silently re-points that at the
        // wrong one — carrying entries that are not aging and losing the ones that are.
        throw UnreadablePage.failure(resourceConfig, fragmentKey.key(),
            "expected a HOT leaf page; without it the versioning window is incomplete", null);
      }
      final int physicalRevision = hotFragment.getRevision();
      if (fragmentKey.revision() != physicalRevision) {
        throw UnreadablePage.failure(resourceConfig, fragmentKey.key(),
            "HOT fragment revision mismatch: metadata revision=" + fragmentKey.revision()
                + ", physical header revision=" + physicalRevision,
            null);
      }
    }
  }

  /**
   * Adopt one freshly read chain fragment into the fragment cache, guarded for the caller; the scalar
   * tail of the load described on {@link #loadChainFragmentsGuarded}.
   *
   * @return the guarded fragment, or {@code null} if the page is absent or not a HOT leaf
   */
  private static @Nullable HOTLeafPage adoptChainFragment(final Cache<PageReference, HOTLeafPage> fragmentCache,
      final PageReference fragmentRef, final @Nullable Page loaded) {
    if (!(loaded instanceof HOTLeafPage fragment)) {
      if (loaded != null) {
        loaded.close();
      }
      return null;
    }
    HOTLeafPage adopted = null;
    try {
      adopted = fragmentCache.getOrLoadAndGuard(fragmentRef, _ -> fragment);
    } catch (final UnsupportedOperationException guardUnsupported) {
      // Same fall-through as the probe: keep the page, just uncached.
    } catch (final Throwable adoptionFailure) {
      detachAndRetireHOTLeaf(fragmentCache, fragment, adoptionFailure);
      throw adoptionFailure;
    }
    if (adopted == fragment) {
      return adopted; // adopted by the cache AND guarded for us
    }
    if (adopted != null) {
      // Another thread's instance won the race. When the cache answered from its up-front probe the
      // loader never ran, so the cache never saw ours and the retire below is the only release of its
      // frame; only when the loader ran and a mapping was published before the insert has the cache
      // retired ours already, in the "published meanwhile wins" block of
      // ShardedPageCache.getOrLoadAndGuard, and the retire is then a second, idempotent teardown.
      // The winner is already guarded for the caller. If loser teardown fails, release that guard
      // before propagating or the cache entry would remain permanently pinned with no caller to
      // release it.
      try {
        fragment.retire();
      } catch (final Throwable loserRetirementFailure) {
        try {
          adopted.releaseGuard();
        } catch (final Throwable guardReleaseFailure) {
          addSuppressedSafely(loserRetirementFailure, guardReleaseFailure);
        }
        throw loserRetirementFailure;
      }
      return adopted;
    }
    // Not cached: guard it so the caller's release is uniform, then orphan it so that same release
    // drops the last guard and frees the slot instead of leaking it.
    if (!fragment.acquireGuard()) {
      fragment.retire(); // unreachable for a just-read private page, but never leak its slot
      return null;
    }
    fragment.markOrphaned();
    return fragment;
  }

  /**
   * Free the pages a batch read that no adoption ever reached (a failure part way), best effort.
   * Pages of a backend that {@linkplain Reader#returnsSharedPages() returns shared pages} stay with
   * it.
   */
  private void retireUnadoptedPages(final Page[] loaded, final int from, final Throwable primary) {
    if (pageReader.returnsSharedPages()) {
      return;
    }
    for (int k = from; k < loaded.length; k++) {
      retireOwnedPage(loaded[k], primary);
    }
  }

  /**
   * The failure of a batch read, naming its first unreadable page. A batch fails as a whole, so each
   * page is read again on its own; that happens only after a failure.
   */
  private RuntimeException nameUnreadable(final PageReference[] references, final RuntimeException failure) {
    if (UnreadablePage.isNamed(failure)) {
      return failure;
    }
    for (final PageReference reference : references) {
      if (reference == null || reference.getKey() == Constants.NULL_ID_LONG) {
        continue;
      }
      try {
        retireUnadoptedPage(readPage(reference), failure);
      } catch (final RuntimeException unreadable) {
        return unreadable;
      }
    }
    return failure;
  }

  /**
   * Free one page the backend returned for a read that failed before any caller received it, best
   * effort, unless the backend {@linkplain Reader#returnsSharedPages() still owns it}.
   */
  private void retireUnadoptedPage(final @Nullable Page page, final Throwable primary) {
    if (!pageReader.returnsSharedPages()) {
      retireOwnedPage(page, primary);
    }
  }

  /**
   * Close {@code loaded[from, to)}, the pages a batch read that no caller received (a failure part
   * way), best effort, unless the backend {@linkplain Reader#returnsSharedPages() still owns them}.
   */
  private void closeUnhandedPages(final Page[] loaded, final int from, final int to, final Throwable primary) {
    if (pageReader.returnsSharedPages()) {
      return;
    }
    for (int i = from; i < to; i++) {
      final Page unhanded = loaded[i];
      if (unhanded != null && !unhanded.isClosed()) {
        try {
          unhanded.close();
        } catch (final Throwable closeFailure) {
          addSuppressedSafely(primary, closeFailure);
        }
      }
    }
  }

  private static void retireOwnedPage(final @Nullable Page page, final Throwable primary) {
    if (page == null) {
      return;
    }
    try {
      if (page instanceof HOTLeafPage leaf) {
        leaf.retire();
      } else {
        page.close();
      }
    } catch (final Throwable retirementFailure) {
      addSuppressedSafely(primary, retirementFailure);
    }
  }

  /**
   * Counterpart of {@link #loadHOTLeafFragments}: end the caller's use of a fragment window.
   *
   * <p>
   * The list's first element is the caller-supplied newest page and stays caller-owned (it is closed
   * here unless it is {@code keepOpen}, typically because it became the combined page). Every later
   * element is a GUARDED chain fragment and must be RELEASED, never closed — closing would orphan the
   * shared cache entry, so the next commit would miss and re-read it, defeating the cache while still
   * appearing to work.
   * </p>
   *
   * @param fragments the window as returned by {@link #loadHOTLeafFragments}
   * @param keepOpen a page the caller still owns and that must not be closed, or {@code null}
   */
  @Override
  public void releaseHOTLeafFragments(final List<HOTLeafPage> fragments, final @Nullable HOTLeafPage keepOpen) {
    releaseHOTLeafFragmentsCompletely(fragments, keepOpen);
  }

  /** Package-private deterministic cleanup core used by the reader and lifecycle regression tests. */
  static void releaseHOTLeafFragmentsCompletely(final List<HOTLeafPage> fragments,
      final @Nullable HOTLeafPage keepOpen) {
    Throwable releaseFailure = null;
    for (int i = 0; i < fragments.size(); i++) {
      final HOTLeafPage fragment = fragments.get(i);
      try {
        if (i == 0) {
          if (fragment != keepOpen && !fragment.isClosed()) {
            fragment.retire();
          }
        } else {
          fragment.releaseGuard();
        }
      } catch (final Throwable fragmentReleaseFailure) {
        if (releaseFailure == null) {
          releaseFailure = fragmentReleaseFailure;
        } else {
          addSuppressedSafely(releaseFailure, fragmentReleaseFailure);
        }
      }
    }
    rethrowUnchecked(releaseFailure);
  }

  private static void rethrowUnchecked(final @Nullable Throwable failure) {
    if (failure instanceof RuntimeException runtimeFailure) {
      throw runtimeFailure;
    }
    if (failure instanceof Error error) {
      throw error;
    }
    if (failure != null) {
      throw new IllegalStateException("Unexpected checked HOT leaf cleanup failure", failure);
    }
  }

  /** Suppress a secondary cleanup failure without letting self-suppression abort later cleanup. */
  private static void addSuppressedSafely(final Throwable primary, final Throwable secondary) {
    if (primary == secondary) {
      return;
    }
    try {
      primary.addSuppressed(secondary);
    } catch (RuntimeException | Error ignored) {
      // Cleanup remains best-effort. In particular, never stop releasing later guarded fragments.
    }
  }

  public @Nullable Page loadHOTPage(PageReference reference) {
    return loadHOTPage(reference, false);
  }

  @Override
  public @Nullable Page loadHOTPageAndGuard(final PageReference reference) {
    return loadHOTPage(reference, true);
  }

  /** Written by the thread of this reader alone. */
  private int hotPagesReadAlone;

  @Override
  public long hotPagesReadAlone() {
    return hotPagesReadAlone;
  }

  @Override
  public int loadHOTPagesTogether(final PageReference[] references, final int count) {
    assertNotClosed();
    Objects.checkFromIndexSize(0, count, references.length);
    if (trxIntentLog != null || pageReader.returnsSharedPages()) {
      return 0; // pages of a transaction come from its log, and a backend in memory reads nothing
    }
    final PageReference[] candidates = new PageReference[count];
    int missing = 0;
    for (int i = 0; i < count; i++) {
      final PageReference reference = references[i];
      if (reference != null && reference.getKey() != Constants.NULL_ID_LONG && isHOTPageMissing(reference)) {
        candidates[missing++] = reference;
      }
    }
    Arrays.sort(candidates, 0, missing, Comparator.comparingLong(PageReference::getKey));
    int distinct = 0;
    for (int i = 0; i < missing; i++) {
      if (distinct == 0 || candidates[distinct - 1].getKey() != candidates[i].getKey()) {
        candidates[distinct++] = candidates[i];
      }
    }
    if (distinct < 2) {
      return 0;
    }
    final Page[] loaded = readNamedBatch(Arrays.copyOf(candidates, distinct), false);
    int owned = 0; // the pages before this one have another owner
    try {
      readOlderHOTFragmentsTogether(candidates, loaded);
      while (owned < distinct) {
        final int next = owned++;
        adoptHOTPage(candidates[next], loaded[next]);
      }
    } catch (final RuntimeException | Error failure) {
      retireUnadoptedPages(loaded, owned, failure);
      throw failure;
    }
    return distinct;
  }

  /**
   * Put the older fragments of freshly read leaves into the fragment cache, all with one request, so
   * that the combination of each leaf finds them there.
   */
  private void readOlderHOTFragmentsTogether(final PageReference[] references, final Page[] newest) {
    final Cache<PageReference, HOTLeafPage> cache = resourceBufferManager.getHOTLeafFragmentCache();
    if (resourceConfig.versioningType == VersioningType.FULL || cache instanceof EmptyCache<?, ?>) {
      return;
    }
    final List<PageReference> missing = new ArrayList<>();
    for (int i = 0; i < newest.length; i++) {
      final List<PageFragmentKey> older = references[i].getPageFragments();
      if (older.isEmpty() || !(newest[i] instanceof final HOTLeafPage leaf)) {
        continue;
      }
      final long[] checksums = leaf.getOlderFragmentChecksums();
      requireChecksumList(references[i], checksums);
      for (int at = 0; at < older.size(); at++) {
        final HOTLeafPage cached = probeGuardedFragment(cache,
            LOOKUP_REF.get().setKey(older.get(at).key()).setDatabaseId(databaseId).setResourceId(resourceId));
        if (cached != null) {
          cached.releaseGuard();
        } else {
          missing.add(new PageReference().setToFragment(older.get(at), checksums[at])
                                         .setDatabaseId(databaseId)
                                         .setResourceId(resourceId));
        }
      }
    }
    if (missing.size() < 2) {
      return; // the combination reads a single one as cheaply
    }
    final PageReference[] batch = missing.toArray(new PageReference[0]);
    final Page[] fragments = readNamedBatch(batch, true);
    int owned = 0;
    try {
      while (owned < batch.length) {
        final int next = owned++;
        final HOTLeafPage fragment = adoptChainFragment(cache, batch[next], fragments[next]);
        if (fragment != null) {
          fragment.releaseGuard();
        }
      }
    } catch (final RuntimeException | Error failure) {
      retireUnadoptedPages(fragments, owned, failure);
      throw failure;
    }
  }

  /** Whether the page of a reference is neither on it nor in a cache; a complete leaf is put on it. */
  private boolean isHOTPageMissing(final PageReference reference) {
    final Page swizzled = reference.getPage();
    if (swizzled != null && !swizzled.isClosed()) {
      return false;
    }
    final PageReference lookup =
        LOOKUP_REF.get().setKey(reference.getKey()).setDatabaseId(databaseId).setResourceId(resourceId);
    if (handoffCachedHOTLeaf(resourceBufferManager.getHOTLeafPageCache(), lookup, reference) != null) {
      return false;
    }
    final HOTLeafPage raw = probeGuardedFragment(resourceBufferManager.getHOTLeafFragmentCache(), lookup);
    if (raw == null) {
      return true;
    }
    raw.releaseGuard();
    return false;
  }

  /** What {@link #loadHOTPage} does with a page that it has read. */
  private void adoptHOTPage(final PageReference reference, final @Nullable Page page) {
    if (page instanceof HOTIndirectPage) {
      reference.setPage(page);
    } else if (page instanceof final HOTLeafPage leaf) {
      final PageReference canonicalKey =
          new PageReference().setKey(reference.getKey()).setDatabaseId(databaseId).setResourceId(resourceId);
      loadHOTLeafPageWithVersioning(reference, canonicalKey, reference, leaf);
    } else {
      throw wrongKind(reference, page, "a HOT page");
    }
  }

  @Override
  public @Nullable HOTLeafEntry readHOTProjectionEntry(final PageReference reference, final byte[] key,
      final long sideReferenceKey) {
    return readHOTProjectionEntry(reference, key, sideReferenceKey, HOTReadIntent.POINT);
  }

  @Override
  public @Nullable HOTLeafEntry readHOTProjectionEntry(final PageReference reference, final byte[] key,
      final long sideReferenceKey, final HOTReadIntent intent) {
    return readHOTProjectionEntry(reference, key, sideReferenceKey, intent, null);
  }

  @Override
  public @Nullable HOTLeafEntry readHOTProjectionEntry(final PageReference reference, final byte[] key,
      final long sideReferenceKey, final HOTReadIntent intent, final @Nullable ReadScope scope) {
    assertNotClosed();
    requireNonNull(reference);
    requireNonNull(key);
    requireNonNull(intent);
    if (intent == HOTReadIntent.SCAN || trxIntentLog != null || pageReader.returnsSharedPages()
        || reference.getKey() < 0) {
      return StorageEngineReader.super.readHOTProjectionEntry(reference, key, sideReferenceKey, intent);
    }
    // Match loadHOTPage's direct-reference handoff before consulting either cache. A complete
    // leaf may be swizzled here even when the cache cannot retain it. Its guard must cover the
    // value and side-reference copy; a retired or closed swizzle must fall through to reloading.
    final Page swizzled = reference.getPage();
    if (swizzled instanceof HOTIndirectPage) {
      return null;
    }
    if (swizzled instanceof HOTLeafPage hotSwizzled) {
      if (!hotSwizzled.isClosed() && hotSwizzled.acquireGuard()) {
        try {
          return HOTLeafEntry.copyOf(hotSwizzled, key, sideReferenceKey);
        } finally {
          hotSwizzled.releaseGuard();
        }
      }
      reference.clearPageIfSame(hotSwizzled);
    }
    final PageReference canonicalKey =
        new PageReference().setKey(reference.getKey()).setDatabaseId(databaseId).setResourceId(resourceId);
    final HOTLeafPage complete =
        handoffCachedHOTLeaf(resourceBufferManager.getHOTLeafPageCache(), canonicalKey, reference, true);
    if (complete != null) {
      try {
        return HOTLeafEntry.copyOf(complete, key, sideReferenceKey);
      } finally {
        complete.releaseGuard();
      }
    }
    if (reference.getPageFragments().isEmpty() || resourceConfig.versioningType == VersioningType.FULL) {
      if (intent == HOTReadIntent.SELECTIVE) {
        // The verified physical frame is borrowed only inside the backend call. No native leaf,
        // side-reference map or raw page is admitted; a later SCAN still uses the guarded loader.
        final ProjectionBlobCache lifecycle = resourceBufferManager.getProjectionBlobCache();
        final long imageGeneration = lifecycle.generation();
        final boolean retainImage = scope != null && lifecycle.isEnabled();
        final HOTProjectionImage image = scope != null && retainImage
            ? scope.image(this, reference, imageGeneration)
            : null;
        if (image != null) {
          final HOTLeafEntry selected = image.select(key, sideReferenceKey);
          if (selected != null && selected.sideReference() != null) {
            selected.sideReference().setDatabaseId(databaseId).setResourceId(resourceId);
          }
          return selected;
        }
        if (scope != null) {
          scope.discardImage();
        }
        final HOTProjectionRead selected;
        try {
          selected = pageReader.readHOTProjectionEntry(reference, resourceConfig, key, sideReferenceKey, retainImage);
        } catch (final RuntimeException failure) {
          throw UnreadablePage.named(resourceConfig, reference.getKey(), failure);
        }
        if (selected != null) {
          if (selected.indirect() != null) {
            reference.setPage(selected.indirect());
          } else if (scope != null && selected.image() != null) {
            scope.rememberImage(this, reference, selected.image(), imageGeneration);
          }
          return selected.entry();
        }
      }
      // A self-contained image is already a complete view. Retain it in the complete cache through
      // the ordinary loader, so the published leaf keeps its routing index, off-heap accounting and
      // stamp binding. This does not spend a mini admission or make the other entries miss later.
      final Page loaded = loadHOTPage(reference, true);
      if (loaded instanceof HOTLeafPage leaf) {
        try {
          return HOTLeafEntry.copyOf(leaf, key, sideReferenceKey);
        } finally {
          leaf.releaseGuard();
        }
      }
      if (loaded instanceof HOTIndirectPage) {
        return null;
      }
      throw wrongKind(reference, loaded, "a HOT page");
    }
    return readVersionedHOTProjectionEntry(reference, canonicalKey, key, sideReferenceKey, intent, scope);
  }

  private @Nullable HOTLeafEntry readVersionedHOTProjectionEntry(final PageReference reference,
      final PageReference canonicalKey, final byte[] key, final long sideReferenceKey, final HOTReadIntent intent,
      final @Nullable ReadScope scope) {
    final HOTMiniPageCache miniPages = resourceBufferManager.getHOTMiniPageCache();
    final long generation = miniPages.generation(canonicalKey);
    final HOTMiniPage mini = miniPages.getAndGuard(canonicalKey);
    boolean promotionCandidate = false;
    if (mini != null) {
      try {
        final int slot = mini.find(key, sideReferenceKey);
        if (slot >= 0) {
          return mini.copyEntry(slot);
        }
        promotionCandidate = mini.getDistinctKeyCount() >= HOTMiniPageCache.POINT_PROMOTION_DISTINCT_KEYS - 1
            && !mini.isPointPromotionRequested();
      } finally {
        mini.releaseGuard();
      }
    }
    if (intent == HOTReadIntent.POINT && promotionCandidate
        && miniPages.claimPointPromotion(canonicalKey, generation, key, scope)) {
      return StorageEngineReader.super.readHOTProjectionEntry(reference, key, sideReferenceKey, intent);
    }
    final HOTLeafEntry result = readHOTProjectionFragmentEntry(reference, canonicalKey, key, sideReferenceKey);
    if (reference.getPage() instanceof HOTIndirectPage) {
      return null; // Let the trie continue descent; never admit an indirect route as a leaf subset.
    }
    if (intent == HOTReadIntent.POINT
        && miniPages.admit(canonicalKey, generation, revisionNumber, key, sideReferenceKey, result, scope)) {
      return StorageEngineReader.super.readHOTProjectionEntry(reference, key, sideReferenceKey, intent);
    }
    if (intent == HOTReadIntent.SELECTIVE && scope != null) {
      scope.rememberMetadata(miniPages, canonicalKey, generation, revisionNumber, key, sideReferenceKey, result, this,
          reference);
    }
    return result;
  }

  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private @Nullable HOTLeafEntry readHOTProjectionFragmentEntry(final PageReference reference,
      final PageReference canonicalKey, final byte[] key, final long sideReferenceKey) {
    // Raw images have their own cache ownership. Never swizzle one onto the complete leaf's
    // reference, even when it contains the requested key. A later range read still reconstructs
    // the whole leaf using the ordinary loader and its independently owned newest image.
    final Cache<PageReference, HOTLeafPage> cache = resourceBufferManager.getHOTLeafFragmentCache();
    // One committed data-file extent bounds every uncached image of THIS chain walk. It is taken at
    // the first miss and never retained past this call: every chain member was committed before the
    // revision being read was published, so one bound covers them all, while the next query may
    // observe a later committed append. A fully cached chain never consults the file size.
    long chainExtent = UNCAPTURED_EXTENT;
    HOTLeafPage fragment = probeGuardedFragment(cache, canonicalKey);
    if (fragment == null) {
      chainExtent = pageReader.committedDataExtent();
      fragment = loadPointFragment(cache, canonicalKey, reference, true, chainExtent);
      if (fragment == null) {
        return null; // An indirect page was swizzled while resolving the supposed leaf head.
      }
    }
    int visited = 1;
    try {
      final long[] checksums = fragment.getOlderFragmentChecksums();
      requireChecksumList(reference, checksums);
      final IndexType indexType = fragment.getIndexType();
      if (!indexType.hasOpaqueValues()) {
        throw new IllegalArgumentException("Slot read requires a leaf of opaque values, not " + indexType);
      }
      // Side maps are complete in EVERY emitted image. Taking this reference from the fragment
      // supplying the value could resurrect an old segment after its owner changed elsewhere.
      final PageReference sideReference = fragment.getPageReference(sideReferenceKey);
      final List<PageFragmentKey> older = reference.getPageFragments();
      for (int index = 0;; index++) {
        final int entry = fragment.findEntry(key);
        if (entry >= 0) {
          return new HOTLeafEntry(fragment.copyStoredValue(entry), sideReference);
        }
        if (fragment.isCompleteDump() || index == older.size()) {
          return null;
        }
        final HOTLeafPage previous = fragment;
        fragment = null;
        previous.releaseGuard();
        final PageFragmentKey next = older.get(index);
        // The cache probe cannot retain its key. Only a miss allocates the owned key that
        // loadPointFragment passes to disk/adoption; every cached older image reuses this probe.
        final PageReference nextReference =
            LOOKUP_REF.get().setToFragment(next, checksums[index]).setDatabaseId(databaseId).setResourceId(resourceId);
        fragment = probeGuardedFragment(cache, nextReference);
        if (fragment == null) {
          if (chainExtent == UNCAPTURED_EXTENT) {
            chainExtent = pageReader.committedDataExtent();
          }
          fragment = loadPointFragment(cache, nextReference, nextReference, false, chainExtent);
        }
        visited++;
        if (fragment.getRevision() != next.revision() || fragment.getIndexType() != indexType) {
          throw UnreadablePage.failure(resourceConfig, next.key(), "invalid header of a " + indexType + " fragment",
              null);
        }
      }
    } finally {
      VersioningType.recordHOTPointRead(visited);
      if (fragment != null) {
        fragment.releaseGuard();
      }
    }
  }

  /** Sentinel for a chain walk that has not needed the committed data-file extent yet. */
  private static final long UNCAPTURED_EXTENT = Long.MIN_VALUE;

  /** A guarded cached raw image, or {@code null} on a miss or on a cache without guarded entries. */
  private static @Nullable HOTLeafPage probeGuardedFragment(final Cache<PageReference, HOTLeafPage> cache,
      final PageReference cacheKey) {
    try {
      return cache.getAndGuard(cacheKey);
    } catch (final UnsupportedOperationException guardUnsupported) {
      // EmptyCache has no guarded entries; adoption returns an orphan owned by the caller's guard.
      return null;
    }
  }

  /**
   * Read and adopt one immutable raw image after a cache miss, guarded through the caller's
   * value/header copy. {@code committedExtent} is the chain's shared file bound, or negative when the
   * backend offers none.
   */
  private @Nullable HOTLeafPage loadPointFragment(final Cache<PageReference, HOTLeafPage> cache,
      final PageReference cacheKey, final PageReference readReference, final boolean allowIndirectHead,
      final long committedExtent) {
    final PageReference ownedKey = allowIndirectHead
        ? cacheKey
        : new PageReference().setKey(cacheKey.getKey()).setDatabaseId(databaseId).setResourceId(resourceId);
    if (!allowIndirectHead) {
      ownedKey.copyHashFrom(readReference);
    }
    final Page loaded;
    try {
      loaded = pageReader.readHOTLeafFragment(allowIndirectHead
          ? readReference
          : ownedKey, resourceConfig, committedExtent);
    } catch (final RuntimeException failure) {
      throw UnreadablePage.named(resourceConfig, readReference.getKey(), failure);
    }
    if (allowIndirectHead && loaded instanceof HOTIndirectPage) {
      readReference.setPage(loaded);
      return null;
    }
    final HOTLeafPage fragment = adoptChainFragment(cache, ownedKey, loaded);
    if (fragment == null) {
      throw foreignKind(readReference, loaded, "a HOT leaf page");
    }
    return fragment;
  }

  private @Nullable Page loadHOTPage(final PageReference reference, final boolean retainLeafGuard) {
    assertNotClosed();

    if (reference == null) {
      return null;
    }

    // FIRST: Check transaction log for uncommitted pages (write transactions)
    if (trxIntentLog != null) {
      final PageContainer container = trxIntentLog.get(reference);
      if (container != null) {
        Page modified = container.getModified();
        if (modified instanceof HOTLeafPage || modified instanceof HOTIndirectPage) {
          if (retainLeafGuard && modified instanceof HOTLeafPage leaf && !leaf.acquireGuard()) {
            throw new IllegalStateException("Transaction HOT leaf was retired before read handoff");
          }
          return modified;
        }
        Page complete = container.getComplete();
        if (complete instanceof HOTLeafPage || complete instanceof HOTIndirectPage) {
          if (retainLeafGuard && complete instanceof HOTLeafPage leaf && !leaf.acquireGuard()) {
            throw new IllegalStateException("Transaction HOT leaf was retired before read handoff");
          }
          return complete;
        }
      }
    }

    // Check if page is swizzled (directly on reference)
    Page swizzled = reference.getPage();
    if (swizzled instanceof HOTLeafPage hotSwizzled) {
      if (!hotSwizzled.isClosed() && (!retainLeafGuard || hotSwizzled.acquireGuard())) {
        return hotSwizzled;
      }
      reference.clearPageIfSame(hotSwizzled);
    } else if (swizzled instanceof HOTIndirectPage) {
      return swizzled;
    }

    // For uncommitted pages with no log key, we're done
    if (reference.getKey() < 0 && reference.getLogKey() < 0) {
      return null;
    }

    // Load from storage (only if key >= 0)
    if (reference.getKey() >= 0) {
      final PageReference canonicalKey =
          new PageReference().setKey(reference.getKey()).setDatabaseId(getDatabaseId()).setResourceId(getResourceId());

      final HOTLeafPage cachedHot =
          handoffCachedHOTLeaf(resourceBufferManager.getHOTLeafPageCache(), canonicalKey, reference, retainLeafGuard);
      if (cachedHot != null) {
        return cachedHot;
      }

      Page loadedPage = null;
      if (trxIntentLog == null && !pageReader.returnsSharedPages()) {
        final Cache<PageReference, HOTLeafPage> rawCache = resourceBufferManager.getHOTLeafFragmentCache();
        HOTLeafPage rawHead = null;
        try {
          rawHead = rawCache.getAndGuard(canonicalKey);
        } catch (final UnsupportedOperationException guardUnsupported) {
          // EmptyCache never retains a raw image.
        }
        if (rawHead != null) {
          try {
            loadedPage = rawHead.copyForRead();
          } finally {
            rawHead.releaseGuard();
          }
        }
      }
      if (loadedPage == null) {
        loadedPage = readPage(reference);
        hotPagesReadAlone++;
      }

      if (loadedPage instanceof HOTIndirectPage) {
        reference.setPage(loadedPage);
        return loadedPage;
      }

      if (loadedPage instanceof HOTLeafPage hotLeaf) {
        return loadHOTLeafPageWithVersioning(reference, canonicalKey, reference, hotLeaf, retainLeafGuard);
      }
      throw wrongKind(reference, loadedPage, "a HOT page");
    }

    return null;
  }
}
