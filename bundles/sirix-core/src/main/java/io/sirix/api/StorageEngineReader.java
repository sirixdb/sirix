package io.sirix.api;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.hot.reader.HOTReadIntent;
import io.sirix.index.hot.cache.HOTMiniPageCache.ReadScope;
import io.sirix.access.trx.node.CommitCredentials;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.page.CASPage;
import io.sirix.page.ProjectionIndexPage;
import io.sirix.page.OverflowPage;
import io.sirix.page.ValidTimeIndexPage;
import io.sirix.page.TemporalAggregateIndexPage;
import io.sirix.page.ChangeLogIndexPage;
import io.sirix.page.DeweyIDPage;
import io.sirix.page.ValuePage;
import io.sirix.page.VectorPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafEntry;
import io.sirix.page.IndirectPage;
import io.sirix.page.NamePage;
import io.sirix.page.PageReference;
import io.sirix.page.PathPage;
import io.sirix.page.PathSummaryPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.row.ShapeTable;
import io.sirix.page.UberPage;
import io.sirix.cache.BufferManager;
import io.sirix.cache.IndexLogKey;
import io.sirix.exception.SirixIOException;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.interfaces.KeyValuePage;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.Constants;
import io.sirix.io.Reader;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.RegionsOnlyPage;

/**
 * Storage engine reader interface for reading pages from persistent storage.
 * 
 * <p>
 * This is the read-only component of the storage engine, responsible for:
 * </p>
 * <ul>
 * <li>Loading pages from disk</li>
 * <li>Navigating the trie of IndirectPages</li>
 * <li>Reading records (nodes) from KeyValueLeafPages</li>
 * <li>Managing the buffer cache for read operations</li>
 * </ul>
 *
 * @author Sebastian Graf, University of Konstanz
 * @author Johannes Lichtenberger, University of Konstanz
 */
public interface StorageEngineReader extends AutoCloseable {

  /**
   * Writer-side memo hooks for the projection value dictionary's record reads.
   *
   * <p>
   * The dictionary radix resolves every node it touches through {@code ValuePage#projectionValue},
   * and in a WRITER whose intent log no longer holds the page (async flush released it) each such
   * read decodes a whole durable page — IO, checksum verify, LZ77 decode, version combine — to detach
   * one record. The radix walks revisit the same few upper-level nodes constantly (a generation
   * append re-reads the shared path per new entry), which measured as ~16% of a bulk load's CPU.
   * These hooks let the writer memoize the DETACHED records by node key, which is sound because the
   * dictionary sub-trie is copy-on-write with freshly minted keys — the ONE record rewritten under a
   * stable key (the generation header) is evicted by the put hook. Default no-ops keep read-only
   * transactions — which may share pages and threads — entirely out of it. A memo is a CACHE, not a
   * side table: every read here must remain correct when it misses, because the writer override
   * bounds its retention and evicts.
   *
   * @param key the dictionary record's node key
   * @return the memoized record, or {@code null} when absent or unsupported
   */
  default @Nullable DataRecord cachedProjectionDictionaryRecord(final long key) {
    return null;
  }

  /**
   * Memoize a projection-dictionary record just read for {@code key}. No-op by default; the writer
   * override skips records that are still bound to a page segment.
   *
   * @param key the dictionary record's node key
   * @param record the record read for that key
   */
  default void cacheProjectionDictionaryRecord(final long key, final DataRecord record) {}

  /**
   * Drop the memo entry for {@code key}, called by the dictionary put path BEFORE persisting so a
   * record rewritten under a stable key (the generation header) can never be served stale.
   *
   * @param key the node key being (re)written
   */
  default void evictProjectionDictionaryRecord(final long key) {}

  /**
   * Get the buffer manager.
   *
   * @return the buffer manager
   */
  BufferManager getBufferManager();

  /**
   * Get {@link UberPage}.
   *
   * @return the {@link UberPage} reference
   */
  UberPage getUberPage();

  /**
   * Get the resource session this transaction is bound to.
   *
   * @return resource session instance
   */
  ResourceSession<? extends NodeReadOnlyTrx, ? extends NodeTrx> getResourceSession();

  boolean hasTrxIntentLog();

  /**
   * The view that includes this reader's uncommitted records when it belongs to a writer. A
   * standalone read-only transaction returns itself. The returned view shares this transaction's
   * lifetime; callers must not close it independently.
   *
   * @return the associated writer view, or this read-only reader
   */
  StorageEngineReader getTransactionView();

  /**
   * Borrow the exact derived snapshot for this immutable source view, or {@code null} while it is
   * unavailable. The source reader owns and closes the returned reader; callers must not close it.
   * Missing snapshots are retried so a reader opened during maintainer lag can use later catch-up.
   */
  default @Nullable StorageEngineReader getDerivedIndexReader() {
    return null;
  }

  /** A scope whose close restores the caller's previously pinned record page. */
  interface RecordPageGuard extends AutoCloseable {
    @Override
    void close();
  }

  /**
   * Preserve the current record-page pin while temporary record reads use this transaction. Closing
   * the scope releases the temporary pin and restores the saved one, keeping a caller's node cursor
   * valid across candidate-value checks. Scopes must close in reverse acquisition order.
   *
   * @return the scope to close after the temporary reads
   */
  RecordPageGuard preserveRecordPageGuard();

  /**
   * Get the transaction-ID.
   *
   * @return the transaction-ID.
   */
  int getTrxId();

  /**
   * Get the database ID for this transaction.
   *
   * @return the database ID
   */
  long getDatabaseId();

  /**
   * What stands for the resource in the keys of the process-wide caches: the
   * {@linkplain ResourceConfiguration#getCacheIdentity() cache identity} the resource had when this
   * transaction opened. Every cache entry this transaction reads or writes is keyed by it, never by
   * the persistent {@link ResourceConfiguration#getID()} (TXN-404).
   *
   * @return the cache identity of the resource
   */
  long getResourceId();

  /**
   * Get the commit message.
   *
   * @return The commit message.
   */
  CommitCredentials getCommitCredentials();

  /**
   * Get a record from persistent storage.
   *
   * @param key the unique record-ID
   * @param indexType the index type
   * @param index the index number
   * @return an {@link Optional} reference usually containing the node reference
   * @throws SirixIOException if an I/O error occurred
   */
  <V extends DataRecord> V getRecord(long key, IndexType indexType, int index);

  /**
   * Ensure the page's FSST symbol table is resolved from its dictionary id, so callers that read the
   * page's string bytes directly — vectorized scans above all — can decode without going through a
   * record.
   *
   * <p>
   * A no-op when the page carries no reference, when the table is already resolved, or on
   * implementations without dictionary access. Must be called from plain transaction context, not
   * from inside a page-cache load.
   *
   * @param page the page whose symbol table should be resolved
   */
  default void ensureFsstSymbolTable(KeyValueLeafPage page) {}

  /**
   * The shape table of the revision (FMT-267), with the shapes added so far in a writing transaction.
   * It is read when it is first asked for.
   */
  ShapeTable shapes();

  /**
   * Current reference to actual revision-root page.
   *
   * @return the current revision root page
   */
  RevisionRootPage getActualRevisionRootPage();

  /**
   * Getting the name corresponding to the given key.
   *
   * @param nameKey name key for the term to search
   * @param recordKind kind of record
   * @return the name
   * @throws NullPointerException if {@code kind} is {@code null}
   */
  String getName(int nameKey, NodeKind recordKind);

  /**
   * Get the number of references for a name.
   *
   * @param nameKey name key for the term to search
   * @param recordKind kind of record
   * @return the number of references for a given keyy.
   */
  long getNameCount(int nameKey, NodeKind recordKind);

  /**
   * The key the name owns in the dictionary of the kind, without counting an occurrence. Names with
   * one hash have keys of their own, so a stored key is compared with this one and never with a hash.
   * A name that no node carries gets the key {@link StorageEngineWriter#createNameKey} would give it
   * next, which no node carries either.
   *
   * @param name the name to resolve
   * @param kind kind of node, selecting the dictionary
   * @return the key for the name
   */
  default int keyForName(final String name, final NodeKind kind) {
    return getNamePage(getActualRevisionRootPage()).keyForName(name, kind, this);
  }

  /**
   * Getting the raw name related to the name key and the record kind.
   *
   * @param nameKey name key for the term to search
   * @param recordKind kind of record
   * @return a byte array containing the raw name
   * @throws NullPointerException if {@code kind} is {@code null}
   */
  byte[] getRawName(int nameKey, NodeKind recordKind);

  /**
   * The hash of the text of a name, which the hash of a record with this name covers (TXN-909 clause
   * 7). Once the dictionary is loaded this is one probe of a map, without an allocation.
   *
   * @param nameKey the key of the name in this revision
   * @param recordKind the kind of the record, which selects the dictionary
   * @return the XXH3-64 of the name's UTF-8 bytes
   * @throws IllegalStateException if the revision has no name with this key
   */
  long getNameHash(int nameKey, NodeKind recordKind);

  /**
   * Close transaction.
   *
   * @throws SirixIOException if something weird happened in the storage
   */
  @Override
  void close();

  /**
   * Get a the record page with the full pages from the page layer, given the unique page key and the
   * page kind.
   *
   * @param indexLogKey it has the key {@code key} of key/value page to get the record from, the index
   *        number or {@code -1}, if it's a regular record page to lookup and the kind of page to
   *        lookup
   * @return {@code the node} or {@code null} if it's not available
   * @throws SirixIOException if can't read recordPage
   * @throws NullPointerException if {@code key} is {@code null}
   * @throws NullPointerException if {@code pageKind} is {@code null}
   * @throws IllegalArgumentException if {@code key} is negative
   */
  NodeStorageEngineReader.PageReferenceToPage getRecordPage(IndexLogKey indexLogKey);

  /**
   * Read a record page's PAX regions without materializing its records — the column-only read path
   * for analytical scans.
   *
   * <p>
   * Returns {@code null} whenever the columns cannot be served that way: a backend without the fast
   * path, a page reconstructed from several versioning fragments (whose regions would have to be
   * merged, which is the full read's job), or a page held by a write transaction's intent log. A
   * {@code null} is not a failure — the caller runs its normal {@link #getRecordPage} path for that
   * page and gets the same answer, only slower.
   *
   * <p>
   * A non-null result owns native region storage and must be closed by the caller. Closing is
   * idempotent; retaining a result beyond the read transaction is unsupported.
   *
   * @param indexLogKey identifies the record page to read
   * @param regionKindMask bitmask of region kinds to read; see
   *        {@link io.sirix.page.pax.RegionTable#maskOf(byte)}
   * @param regionDeferMask subset whose decompression waits until the caller reads it
   * @return the page's requested regions, or {@code null} when unavailable
   */
  default @Nullable RegionsOnlyPage getRecordPageRegionsOnly(IndexLogKey indexLogKey, int regionKindMask,
      int regionDeferMask) {
    return null;
  }


  /**
   * The per-fragment columns of a versioned record page, newest fragment first, or {@code null} when
   * the page is not multi-fragment (use {@link #getRecordPageRegionsOnly}) or cannot be served this
   * way.
   *
   * <p>
   * Reconstructing such a page through the record path materializes every fragment into a row heap —
   * measured at ~18 ms of thread time per page against 1 ms to merge them. A caller that only wants a
   * column can merge the fragments' columns instead, on the rule the record path uses: the newest
   * fragment that DEFINES a slot owns it, which is why each returned page carries its slot bitmap.
   * Every non-null element owns native region storage; the caller must close all elements.
   *
   * @param indexLogKey identifies the record page
   * @param regionKindMask bitmask of region kinds to read from each fragment
   * @return the fragments' columns, newest first, or {@code null}
   */
  default RegionsOnlyPage @Nullable [] getRecordPageFragmentRegions(IndexLogKey indexLogKey, int regionKindMask) {
    return getRecordPageFragmentRegions(indexLogKey, regionKindMask, false);
  }

  /**
   * As {@link #getRecordPageFragmentRegions(IndexLogKey, int)}, for a caller that can also read fragments of rows. Those of its elements that are rows have {@link RegionsOnlyPage#rows()} and no
   * columns. The answer is {@code null} when a scan has got the page this way before and its oldest fragment was one of
   * rows: it is worth to be put together then.
   *
   * @param rowsToo whether the caller can read fragments of rows
   */
  default RegionsOnlyPage @Nullable [] getRecordPageFragmentRegions(IndexLogKey indexLogKey, int regionKindMask,
      boolean rowsToo) {
    return null;
  }

  /**
   * The revision's FSST symbol table with the given id, or {@code null} when the resource does not
   * use FSST, the id is unknown, or this implementation has no dictionary access.
   *
   * <p>
   * Exposed for the column-scan path: a string equality encodes its literal against the page's table
   * and then compares the dictionary's stored bytes, so a predicate over FSST-compressed strings is
   * answered without decompressing any of them.
   *
   * @param id the symbol-table id carried by a page
   * @return the table bytes, or {@code null}
   */
  default byte @Nullable [] fsstSymbolTable(long id) {
    return null;
  }

  /**
   * Determines if transaction is closed or not.
   *
   * @return status whether closed or not
   */
  boolean isClosed();

  /**
   * Get the revision number associated with the transaction.
   *
   * @return the revision number
   */
  int getRevisionNumber();

  /**
   * Calculate record page offset for a given node key.
   *
   * @param key record key to find offset for
   * @return offset into record page
   */
  static int recordPageOffset(long key) {
    return (int) (key - ((key >> Constants.NDP_NODE_COUNT_EXPONENT) << Constants.NDP_NODE_COUNT_EXPONENT));
  }

  /**
   * Calculate record page key from a given record key.
   *
   * @param recordKey record key to find record page key for
   * @param indexType the index type
   * @return record page key
   * @throws IllegalArgumentException if {code recordKey} &lt; 0
   */
  long pageKey(long recordKey, IndexType indexType);

  /**
   * Get the {@link NamePage} associated with the current revision root.
   *
   * @param revisionRoot {@link RevisionRootPage} for which to get the {@link NamePage}
   * @return NamePage The associated NamePage
   * @throws SirixIOException if an I/O error occurs
   */
  NamePage getNamePage(RevisionRootPage revisionRoot);

  /**
   * Get the {@link PathPage} associated with the current revision root.
   *
   * @param revisionRoot {@link RevisionRootPage} for which to get the {@link PathPage}
   * @return PathPage The associated PathPage
   * @throws SirixIOException if an I/O error occurRevisionRootPage revisionRoots
   */
  PathPage getPathPage(RevisionRootPage revisionRoot);

  /**
   * Get the {@link CASPage} associated with the current revision root.
   *
   * @param revisionRoot {@link RevisionRootPage} for which to get the {@link CASPage}
   * @return CASPage the associated CASPAGE
   * @throws SirixIOException if an I/O error occurs
   */
  CASPage getCASPage(RevisionRootPage revisionRoot);

  /**
   * Get the {@link PathSummaryPage} associated with the current revision root.
   *
   * @param revisionRoot {@link RevisionRootPage} for which to get the {@link PathSummaryPage}
   * @return PathSummaryPage The associated PathSummaryPage
   * @throws SirixIOException if an I/O error occurs
   */
  PathSummaryPage getPathSummaryPage(RevisionRootPage revisionRoot);

  /**
   * Get the {@link DeweyIDPage} associated with the supplied current or historical revision root.
   * Readers and writers expose this container even when Dewey-ID storage is disabled.
   *
   * @param revisionRoot {@link RevisionRootPage} for which to get the {@link DeweyIDPage}
   * @return the associated Dewey-ID container
   * @throws SirixIOException if an I/O error occurs
   */
  DeweyIDPage getDeweyIDPage(RevisionRootPage revisionRoot);

  /**
   * Get the {@link VectorPage} associated with the current revision root.
   *
   * @param revisionRoot {@link RevisionRootPage} for which to get the {@link VectorPage}
   * @return VectorPage the associated VectorPage
   * @throws SirixIOException if an I/O error occurs
   */
  VectorPage getVectorPage(RevisionRootPage revisionRoot);

  /**
   * Get the {@link ValuePage} of a revision (FMT-274).
   *
   * <p>
   * A writer returns the page that this transaction changed, or else the one of the revision it is
   * made from, which must not be changed: asking for the page does not make the commit write it. See
   * {@link StorageEngineWriter#prepareValuePage()}.
   *
   * @param revisionRoot the root of the revision
   * @return the page, or {@code null} if the revision has no symbol table and no whole text value of
   *         a projection
   * @throws SirixIOException if an I/O error occurs
   */
  @Nullable
  ValuePage getValuePage(RevisionRootPage revisionRoot);

  /**
   * Get the {@link ProjectionIndexPage} associated with the current revision root.
   *
   * @param revisionRoot {@link RevisionRootPage} for which to get the {@link ProjectionIndexPage}
   * @return ProjectionIndexPage the associated container page
   * @throws SirixIOException if an I/O error occurs
   */
  ProjectionIndexPage getProjectionIndexPage(RevisionRootPage revisionRoot);

  /**
   * Get the {@link ValidTimeIndexPage} associated with the current revision root.
   *
   * @param revisionRoot {@link RevisionRootPage} for which to get the {@link ValidTimeIndexPage}
   * @return ValidTimeIndexPage the associated container page
   * @throws SirixIOException if an I/O error occurs
   */
  ValidTimeIndexPage getValidTimeIndexPage(RevisionRootPage revisionRoot);

  TemporalAggregateIndexPage getTemporalAggregateIndexPage(RevisionRootPage revisionRoot);

  ChangeLogIndexPage getChangeLogIndexPage(RevisionRootPage revisionRoot);

  /**
   * Get the page reference pointing to the page denoted by {@code pageKey}.
   *
   * @param startReference the start reference (for instance to the indirect tree or the root-node of
   *        a BPlusTree)
   * @param pageKey the unique key of the page to search for
   * @param indexNumber the index number or {@code -1}
   * @param indexType the index type
   * @param revisionRootPage the revision root page (may be {@code null})
   * @return {@link PageReference} instance pointing to the page denoted by {@code key}
   * @throws SirixIOException if an I/O error occurs
   * @throws IllegalArgumentException if {code pageKey} &lt; 0
   */
  @Nullable
  PageReference getReferenceToLeafOfSubtree(PageReference startReference, long pageKey, int indexNumber,
      IndexType indexType, RevisionRootPage revisionRootPage);

  /**
   * Get the {@link Reader} to read a page from persistent storage if needed.
   *
   * @return the {@link Reader}
   */
  Reader getReader();

  /**
   * Dereference the indirect page reference.
   *
   * @param indirectPageReference The indirect page reference.
   * @return The indirect page.
   */
  IndirectPage dereferenceIndirectPageReference(PageReference indirectPageReference);

  /**
   * Load the revision root.
   *
   * @param lastCommitedRev The revision to load.
   * @return The revision root.
   */
  RevisionRootPage loadRevRoot(int lastCommitedRev);

  /**
   * Get the maximum level of the current indirect page tree.
   *
   * @param indexType the index type
   * @param index the index or {@code -1}
   * @param revisionRootPage the revision root page
   * @return The maximum level of the current indirect page tree.
   */
  int getCurrentMaxIndirectPageTreeLevel(IndexType indexType, int index, RevisionRootPage revisionRootPage);

  /**
   * Get the record from the given page.
   * 
   * @param page the page to read the record from
   * @param nodeKey the node key of the record to read
   * @return the record or {@code null}
   */
  DataRecord getValue(KeyValuePage<? extends DataRecord> page, long nodeKey);

  /**
   * Get the HOT leaf page for a given index.
   *
   * <p>
   * This method properly loads HOT pages from storage and combines page fragments according to the
   * versioning strategy. It handles both committed (persisted) and uncommitted (in-transaction-log)
   * pages.
   * </p>
   *
   * @param indexType the index type (PATH, CAS, NAME)
   * @param indexNumber the index number
   * @return the HOT leaf page, or null if not found
   */
  HOTLeafPage getHOTLeafPage(IndexType indexType, int indexNumber);

  /**
   * Load a HOT page (HOTLeafPage or HOTIndirectPage) from storage.
   *
   * <p>
   * This method loads HOT pages for tree navigation. It handles both committed (persisted) and
   * uncommitted (in-transaction-log) pages.
   * </p>
   *
   * @param reference the page reference
   * @return the page (HOTLeafPage or HOTIndirectPage), or null if not found
   */
  @Nullable
  Page loadHOTPage(PageReference reference);

  /**
   * Load a HOT page, transferring one lifetime guard to the caller when the result is a leaf. The
   * guard must be acquired before a newly loaded leaf becomes evictable, and retained across cache
   * handoff. The caller must release it with {@link HOTLeafPage#releaseGuard()}. Indirect pages
   * require no guard. A lost eviction race must reload, never report absence.
   *
   * @param reference the page reference
   * @return the guarded leaf, an indirect page, or {@code null} if the reference has no page
   */
  @Nullable
  Page loadHOTPageAndGuard(PageReference reference);

  /**
   * Load the HOT pages of several references ahead of the {@link #loadHOTPage} calls that need them,
   * with one request to the storage backend, which joins pages that lie near each other into one read.
   * A reference whose page is in memory costs no access to the file. Nothing is guarded: a page can be
   * evicted again before it is used, and is then loaded as any other.
   *
   * @param references the references, each at most once if possible; {@code null} elements are left out
   * @param count the number of leading elements to look at
   * @return the number of pages that were read; 0 if this reader has no such request, or if fewer than
   *         two pages are missing
   */
  default int loadHOTPagesTogether(final PageReference[] references, final int count) {
    return 0;
  }

  /**
   * How many HOT pages {@link #loadHOTPage} and {@link #loadHOTPageAndGuard} have read from the storage
   * backend so far. A caller that compares two values sees whether its pages were in memory.
   */
  default long hotPagesReadAlone() {
    return 0;
  }

  /**
   * Bring the first pages of the path summary and of the names that a commit wrote next to them into
   * memory together (FMT-277), for a caller that is about to read both. Without such a request, or if a
   * page cannot be read, nothing happens: the read that needs a page loads it and reports its error.
   */
  default void readPathSummaryWithNames() {
  }

  /**
   * Copy one projection slot from a leaf reference, preserving a zero-length tombstone. The side
   * reference belongs to the newest leaf image, even when an older fragment supplies the value.
   * Implementations may resolve just this slot instead of reconstructing the complete leaf. They must
   * never publish a partial image as a canonical leaf or change the fragment chain.
   *
   * <p>
   * A structural split can leave fragment metadata on a reference that now names an indirect page. In
   * that case swizzle the indirect page and return null; the trie reader must continue descent from
   * that reference. A fragment list alone is not proof that a reference names a leaf.
   *
   * @return the detached slot, or null for absence or an indirect page swizzled on the reference
   */
  default @Nullable HOTLeafEntry readHOTProjectionEntry(final PageReference reference, final byte[] key,
      final long sideReferenceKey) {
    return readHOTProjectionEntry(reference, key, sideReferenceKey, HOTReadIntent.POINT);
  }

  /**
   * Read a projection slot with explicit cache intent. A scan always uses a complete leaf.
   * Implementations without requested-slot reads conservatively use the complete loader for every
   * intent.
   */
  default @Nullable HOTLeafEntry readHOTProjectionEntry(final PageReference reference, final byte[] key,
      final long sideReferenceKey, final HOTReadIntent intent) {
    Objects.requireNonNull(reference);
    Objects.requireNonNull(key);
    Objects.requireNonNull(intent);
    final Page page = loadHOTPageAndGuard(reference);
    if (page instanceof HOTIndirectPage) {
      reference.setPage(page);
      return null;
    }
    if (!(page instanceof HOTLeafPage leaf)) {
      throw new IllegalStateException("Projection slot reference does not resolve to a HOT leaf");
    }
    try {
      return HOTLeafEntry.copyOf(leaf, key, sideReferenceKey);
    } finally {
      leaf.releaseGuard();
    }
  }

  /** Optional reader-confined metadata scope; complete loaders need no admission. */
  default @Nullable HOTLeafEntry readHOTProjectionEntry(final PageReference reference, final byte[] key,
      final long sideReferenceKey, final HOTReadIntent intent, final @Nullable ReadScope scope) {
    return readHOTProjectionEntry(reference, key, sideReferenceKey, intent);
  }

  /**
   * Load the raw HOT leaf fragments of {@code chainRef}'s versioning window, newest first and
   * <em>uncombined</em> — the newest on-disk fragment ({@code chainRef.getKey()}) followed by each
   * older fragment named in {@code chainRef.getPageFragments()}. Unlike {@link #loadHOTPage}, the
   * fragments are returned as written (sparse or full), not merged, so callers can inspect which
   * entries a given revision contributed. Used by the SLIDING_SNAPSHOT carry-forward on the write
   * path (see {@code VersioningType#carryForwardAgingHOTEntries}).
   *
   * <p>
   * The returned pages are freshly read and owned by the caller, which must {@code close()} them.
   * Returns an empty list when {@code chainRef} does not resolve to a {@link HOTLeafPage}.
   * </p>
   *
   * @param chainRef the index-leaf reference carrying the prior-fragment chain
   * @return the window's fragments, newest first; empty if none
   */
  List<HOTLeafPage> loadHOTLeafFragments(PageReference chainRef);

  /**
   * End the caller's use of a window returned by {@link #loadHOTLeafFragments}.
   *
   * <p>
   * The window's first element is caller-owned; every later element is a guarded cache entry that
   * must be RELEASED rather than closed. Callers must route through this instead of closing the pages
   * themselves — closing a cached fragment orphans the shared entry, which still behaves correctly
   * but silently defeats the cache.
   * </p>
   *
   * @param fragments the window as returned by {@link #loadHOTLeafFragments}
   * @param keepOpen a page the caller still owns and that must not be closed, or {@code null}
   */
  void releaseHOTLeafFragments(List<HOTLeafPage> fragments, @Nullable HOTLeafPage keepOpen);

  /**
   * Read a side-map-referenced {@link OverflowPage} (a leaf slot's out-of-line payload) through its
   * (resolved) reference, swizzling the deserialized page onto the reference so subsequent lookups
   * reuse it (the same contract as overflow-record reads, #1076). The page wraps an immutable byte[],
   * so racy swizzles by concurrent readers are benign. (The projection index is this facility's
   * current user.)
   *
   * @param reference reference carrying the overflow page's durable offset key
   * @return the overflow page, or {@code null} when the reference is unresolved (no disk key and no
   *         in-memory page)
   */
  default @Nullable OverflowPage readSideOverflowPage(PageReference reference) {
    throw new UnsupportedOperationException("Side-map overflow pages are not supported by this reader");
  }

  /**
   * Batched {@link #readSideOverflowPage(PageReference)} over durable offset keys — the column
   * fetch's read primitive. Implementations backed by a coalescing {@link io.sirix.io.Reader}
   * override this so runs of near-adjacent offsets become single ranged reads; the default preserves
   * exact per-offset semantics.
   *
   * @param offsets durable offset keys (a negative/{@code NULL_ID_LONG} entry yields {@code null} at
   *        that index)
   * @return one overflow page per offset, input-aligned; {@code null} = unresolved
   */
  default OverflowPage @Nullable [] readSideOverflowPageBatch(long[] offsets) {
    final OverflowPage[] pages = new OverflowPage[offsets.length];
    final PageReference reference = new PageReference();
    for (int i = 0; i < offsets.length; i++) {
      if (offsets[i] < 0) {
        continue;
      }
      reference.setKey(offsets[i]);
      reference.setPage(null);
      pages[i] = readSideOverflowPage(reference);
    }
    return pages;
  }

  /**
   * Get the page reference pointing to a leaf page in the indirect page tree.
   *
   * <p>
   * This method traverses the trie of IndirectPages to find the leaf page reference for a given
   * record page key. This is used by prefetchers to resolve page references without loading the
   * actual pages.
   * </p>
   *
   * @param recordPageKey the record page key to find
   * @param indexNumber the index number or 0 for main indices
   * @param indexType the index type
   * @return the page reference to the leaf page, or null if not found
   * @throws SirixIOException if an I/O error occurs
   */
  @Nullable
  PageReference getLeafPageReference(long recordPageKey, int indexNumber, IndexType indexType);

  /**
   * Best-effort warm-up for a window of record pages a scan is about to visit: resolve each key's
   * leaf reference through the (cached) indirect trie, skip pages already resident in memory or the
   * buffer pool, and hand the remainder to the storage backend's batched
   * {@link io.sirix.io.Reader#prefetch} in one call. Purely an I/O hint — subsequent
   * {@link #getRecordPage} calls behave identically with or without it, including versioned fragment
   * combination; only their first device read may be served from prefetched bytes.
   *
   * <p>
   * The default is a no-op.
   *
   * @param recordPageKeys record page keys about to be scanned, in visit order
   * @param count number of leading entries of {@code recordPageKeys} to consider; must not exceed
   *        {@code recordPageKeys.length}
   * @param indexType the index the keys belong to (index number 0)
   */
  default void prefetchRecordPages(final long[] recordPageKeys, final int count, final IndexType indexType) {}

  /**
   * The storage backend's preferred {@link #prefetchRecordPages} window, or {@code 0} when the
   * backend does not prefetch. Scan loops must resolve this once per scan and skip the prefetch calls
   * entirely on {@code 0} — see {@link Reader#preferredPrefetchBatch}.
   */
  default int recordPagePrefetchBatch() {
    return 0;
  }

  /**
   * Advisory span readahead for arbitrary page references whose leaf resolution the caller already
   * holds (the HOT trie walk's sibling window, a descent's child batch). Purely a hint — the default
   * is a no-op; backends without a prefetch primitive lose nothing. Callers gate on
   * {@link #recordPagePrefetchBatch()} {@code > 0} so a non-prefetching backend pays zero work.
   */
  default void prefetchPageSpans(final PageReference[] references, final int count) {}
}
