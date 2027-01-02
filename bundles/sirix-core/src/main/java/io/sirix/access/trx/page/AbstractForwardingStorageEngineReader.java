package io.sirix.access.trx.page;

import io.sirix.page.TemporalAggregateIndexPage;
import io.sirix.page.ChangeLogIndexPage;

import io.sirix.utils.ForwardingObject;
import io.sirix.access.trx.node.CommitCredentials;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineReader.RecordPageGuard;
import io.sirix.index.hot.reader.HOTReadIntent;
import io.sirix.index.hot.cache.HOTMiniPageCache.ReadScope;
import io.sirix.api.ResourceSession;
import io.sirix.cache.BufferManager;
import io.sirix.cache.IndexLogKey;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.io.Reader;
import io.sirix.node.NodeKind;
import io.sirix.page.OverflowPage;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.CASPage;
import io.sirix.page.DeweyIDPage;
import io.sirix.page.ProjectionIndexPage;
import io.sirix.page.ValidTimeIndexPage;
import io.sirix.page.ValuePage;
import io.sirix.page.VectorPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.page.HOTLeafEntry;
import io.sirix.page.IndirectPage;
import io.sirix.page.NamePage;
import io.sirix.page.PageReference;
import io.sirix.page.PathPage;
import io.sirix.page.PathSummaryPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.row.ShapeTable;
import io.sirix.page.UberPage;
import io.sirix.page.interfaces.KeyValuePage;
import io.sirix.page.interfaces.Page;
import org.jspecify.annotations.Nullable;

import java.util.List;
import io.sirix.page.RegionsOnlyPage;

/**
 * Forwards all methods to the delegate.
 *
 * @author Johannes Lichtenberger, University of Konstanz
 */
public abstract class AbstractForwardingStorageEngineReader extends ForwardingObject implements StorageEngineReader {

  /**
   * Constructor for use by subclasses.
   */
  protected AbstractForwardingStorageEngineReader() {}

  @Override
  public DataRecord getValue(KeyValuePage<? extends DataRecord> page, long nodeKey) {
    return delegate().getValue(page, nodeKey);
  }

  @Override
  public boolean hasTrxIntentLog() {
    return delegate().hasTrxIntentLog();
  }

  @Override
  public StorageEngineReader getTransactionView() {
    return delegate().getTransactionView();
  }

  @Override
  public @Nullable StorageEngineReader getDerivedIndexReader() {
    return delegate().getDerivedIndexReader();
  }

  @Override
  public RecordPageGuard preserveRecordPageGuard() {
    return delegate().preserveRecordPageGuard();
  }

  @Override
  public BufferManager getBufferManager() {
    return delegate().getBufferManager();
  }

  @Override
  public IndirectPage dereferenceIndirectPageReference(PageReference indirectPageReference) {
    return delegate().dereferenceIndirectPageReference(indirectPageReference);
  }

  @Override
  public RevisionRootPage loadRevRoot(int lastCommittedRevision) {
    return delegate().loadRevRoot(lastCommittedRevision);
  }

  @Override
  public @Nullable PageReference getReferenceToLeafOfSubtree(PageReference startReference, long pageKey,
      int indexNumber, IndexType indexType, RevisionRootPage revisionRootPage) {
    return delegate().getReferenceToLeafOfSubtree(startReference, pageKey, indexNumber, indexType, revisionRootPage);
  }

  @Override
  public int getCurrentMaxIndirectPageTreeLevel(IndexType indexType, int index, RevisionRootPage revisionRootPage) {
    return delegate().getCurrentMaxIndirectPageTreeLevel(indexType, index, revisionRootPage);
  }

  @Override
  public <V extends DataRecord> V getRecord(long key, IndexType indexType, int index) {
    return delegate().getRecord(key, indexType, index);
  }

  @Override
  public CommitCredentials getCommitCredentials() {
    return delegate().getCommitCredentials();
  }

  @Override
  public int getTrxId() {
    return delegate().getTrxId();
  }

  @Override
  public long getDatabaseId() {
    return delegate().getDatabaseId();
  }

  @Override
  public long getResourceId() {
    return delegate().getResourceId();
  }

  @Override
  public ResourceSession<?, ?> getResourceSession() {
    return delegate().getResourceSession();
  }

  @Override
  public CASPage getCASPage(RevisionRootPage revisionRoot) throws SirixIOException {
    return delegate().getCASPage(revisionRoot);
  }

  @Override
  public NamePage getNamePage(RevisionRootPage revisionRoot) throws SirixIOException {
    return delegate().getNamePage(revisionRoot);
  }

  @Override
  public PathSummaryPage getPathSummaryPage(RevisionRootPage revisionRoot) throws SirixIOException {
    return delegate().getPathSummaryPage(revisionRoot);
  }

  @Override
  public PathPage getPathPage(RevisionRootPage revisionRoot) throws SirixIOException {
    return delegate().getPathPage(revisionRoot);
  }

  @Override
  public long pageKey(long recordKey, IndexType indexType) {
    return delegate().pageKey(recordKey, indexType);
  }

  @Override
  public ShapeTable shapes() {
    return delegate().shapes();
  }

  @Override
  public RevisionRootPage getActualRevisionRootPage() {
    return delegate().getActualRevisionRootPage();
  }

  @Override
  public String getName(int nameKey, NodeKind kind) {
    return delegate().getName(nameKey, kind);
  }

  @Override
  public long getNameCount(int nameKey, NodeKind kind) {
    return delegate().getNameCount(nameKey, kind);
  }

  @Override
  public byte[] getRawName(int nameKey, NodeKind kind) {
    return delegate().getRawName(nameKey, kind);
  }

  @Override
  public long getNameHash(final int nameKey, final NodeKind kind) {
    return delegate().getNameHash(nameKey, kind);
  }

  @Override
  public void close() {
    delegate().close();
  }

  @Override
  public NodeStorageEngineReader.PageReferenceToPage getRecordPage(IndexLogKey indexLogKey) {
    return delegate().getRecordPage(indexLogKey);
  }

  @Override
  public RegionsOnlyPage getRecordPageRegionsOnly(IndexLogKey indexLogKey, int regionKindMask, int regionDeferMask) {
    return delegate().getRecordPageRegionsOnly(indexLogKey, regionKindMask, regionDeferMask);
  }

  @Override
  public RegionsOnlyPage[] getRecordPageFragmentRegions(IndexLogKey indexLogKey, int regionKindMask,
      boolean rowsToo) {
    return delegate().getRecordPageFragmentRegions(indexLogKey, regionKindMask, rowsToo);
  }

  @Override
  public byte @Nullable [] fsstSymbolTable(long id) {
    return delegate().fsstSymbolTable(id);
  }

  @Override
  public UberPage getUberPage() {
    return delegate().getUberPage();
  }

  @Override
  public boolean isClosed() {
    return delegate().isClosed();
  }

  @Override
  public int getRevisionNumber() {
    return delegate().getRevisionNumber();
  }

  @Override
  public Reader getReader() {
    return delegate().getReader();
  }

  @Override
  public DeweyIDPage getDeweyIDPage(RevisionRootPage revisionRoot) {
    return delegate().getDeweyIDPage(revisionRoot);
  }

  @Override
  public VectorPage getVectorPage(final RevisionRootPage revisionRoot) {
    return delegate().getVectorPage(revisionRoot);
  }

  @Override
  public @Nullable ValuePage getValuePage(final RevisionRootPage revisionRoot) {
    return delegate().getValuePage(revisionRoot);
  }

  @Override
  public ProjectionIndexPage getProjectionIndexPage(final RevisionRootPage revisionRoot) {
    return delegate().getProjectionIndexPage(revisionRoot);
  }

  @Override
  public ValidTimeIndexPage getValidTimeIndexPage(final RevisionRootPage revisionRoot) {
    return delegate().getValidTimeIndexPage(revisionRoot);
  }

  @Override
  public TemporalAggregateIndexPage getTemporalAggregateIndexPage(final RevisionRootPage revisionRoot) {
    return delegate().getTemporalAggregateIndexPage(revisionRoot);
  }

  @Override
  public ChangeLogIndexPage getChangeLogIndexPage(final RevisionRootPage revisionRoot) {
    return delegate().getChangeLogIndexPage(revisionRoot);
  }

  @Override
  public HOTLeafPage getHOTLeafPage(IndexType indexType, int indexNumber) {
    return delegate().getHOTLeafPage(indexType, indexNumber);
  }

  @Override
  public @Nullable Page loadHOTPage(PageReference reference) {
    return delegate().loadHOTPage(reference);
  }

  @Override
  public @Nullable Page loadHOTPageAndGuard(final PageReference reference) {
    return delegate().loadHOTPageAndGuard(reference);
  }

  @Override
  public int loadHOTPagesTogether(final PageReference[] references, final int count) {
    return delegate().loadHOTPagesTogether(references, count);
  }

  @Override
  public void readPathSummaryWithNames() {
    delegate().readPathSummaryWithNames();
  }

  @Override
  public long hotPagesReadAlone() {
    return delegate().hotPagesReadAlone();
  }

  @Override
  public @Nullable HOTLeafEntry readHOTProjectionEntry(final PageReference reference, final byte[] key,
      final long sideReferenceKey) {
    return delegate().readHOTProjectionEntry(reference, key, sideReferenceKey);
  }

  @Override
  public @Nullable HOTLeafEntry readHOTProjectionEntry(final PageReference reference, final byte[] key,
      final long sideReferenceKey, final HOTReadIntent intent) {
    return delegate().readHOTProjectionEntry(reference, key, sideReferenceKey, intent);
  }

  @Override
  public @Nullable HOTLeafEntry readHOTProjectionEntry(final PageReference reference, final byte[] key,
      final long sideReferenceKey, final HOTReadIntent intent, final @Nullable ReadScope scope) {
    return delegate().readHOTProjectionEntry(reference, key, sideReferenceKey, intent, scope);
  }

  @Override
  public List<HOTLeafPage> loadHOTLeafFragments(PageReference chainRef) {
    return delegate().loadHOTLeafFragments(chainRef);
  }

  @Override
  public void releaseHOTLeafFragments(List<HOTLeafPage> fragments, @Nullable HOTLeafPage keepOpen) {
    delegate().releaseHOTLeafFragments(fragments, keepOpen);
  }

  @Override
  public OverflowPage readSideOverflowPage(PageReference reference) {
    // Must forward explicitly: the interface default throws UnsupportedOperationException, so
    // any subclass relying on inherited behavior would fail at the first committed-segment read.
    return delegate().readSideOverflowPage(reference);
  }

  @Override
  public void prefetchPageSpans(final PageReference[] references, final int count) {
    delegate().prefetchPageSpans(references, count);
  }

  @Override
  public OverflowPage[] readSideOverflowPageBatch(long[] offsets) {
    // Forward so the delegate's coalescing override (not the interface's per-offset default
    // over THIS forwarder) serves the batch.
    return delegate().readSideOverflowPageBatch(offsets);
  }

  @Override
  public @Nullable PageReference getLeafPageReference(long recordPageKey, int indexNumber, IndexType indexType) {
    return delegate().getLeafPageReference(recordPageKey, indexNumber, indexType);
  }

  @Override
  public void prefetchRecordPages(long[] recordPageKeys, int count, IndexType indexType) {
    // Forward explicitly — the interface default is a no-op, which would silently drop the
    // delegate's batched warm-up.
    delegate().prefetchRecordPages(recordPageKeys, count, indexType);
  }

  @Override
  public int recordPagePrefetchBatch() {
    return delegate().recordPagePrefetchBatch();
  }

  @Override
  protected abstract StorageEngineReader delegate();
}
